#!/bin/sh
# Rendered by PGForge. Patroni runs this to create a replica
# (create_replica_methods). It does what Patroni's own methods do, and keeps
# pg_wal on the WAL disk: without that, pg_basebackup and pgbackrest both make
# pg_wal a plain directory on the data disk.
#
#   clone_replica.sh restore [--keep-trying] <pgbackrest options> [options Patroni adds]
#   clone_replica.sh basebackup --connstring=<source> [options Patroni adds]
set -eu
umask 077
DATA="${PGFORGE_DATA:-/var/lib/postgresql/data/pgdata}"
WAL="${PGFORGE_WAL:-/var/lib/postgresql/wal}"
MAJOR={{ .C.PGMajor }}

# The WAL has a directory of its own on that disk, which PostgreSQL's tools can
# empty and replace; they cannot do that with the mount point itself.
link=$(readlink "$DATA/pg_wal" || true)
case "$link" in
"$WAL"/*) target=$link ;;
*)
  # A directory in use belongs to data that an upgrade has set aside.
  target=$WAL/pg$MAJOR n=2
  while [ -n "$(ls -A "$target" 2>/dev/null)" ]; do
    target=$WAL/pg$MAJOR-$n n=$((n + 1))
  done
  ;;
esac

# When Patroni cancels, the program this script waits for has to stop too: a
# second clone must not find it still writing.
pid=
trap 'kill $pid 2>/dev/null; wait $pid; exit 143' TERM INT
run() {
  "$@" &
  pid=$!
  wait $pid
}

# What the panel shows about a copy (internal/agent/clone.go).
NOTE="${PGFORGE_CLONE:-/tmp/pgforge-clone}" out=$NOTE.out stops=0
since=$(date +%s)
note() {
  printf '%s %s %s\n' "$mode" "$since" "$stops" >"$NOTE"
}
trap 'rm -f "$NOTE" "$out" "$NOTE.err"' EXIT

# source_answers reports whether a server answers that could give a base backup.
source_answers() {
  for s in {{ range $i, $h := .CloneSources }}{{ if $i }} {{ end }}{{ $h }}{{ end }}; do
    ! /usr/lib/postgresql/$MAJOR/bin/pg_isready -q -t 10 -h "${s%:*}" -p "${s##*:}" || return 0
  done
  return 1
}

empty() {
  find "$DATA" -mindepth 1 -delete
  rm -rf "$target"
}

# choose finds the backup to restore. The WAL after it has to lead to the data
# that the source has now. An archive can hold two timelines with one number:
# that of this database, and that of a site which went on alone after its DR site
# had taken its place. So the backup has to begin on the timeline of the source
# (STRICT, clusters with a DR site), or on one before it in the source's history,
# and the archive has to have the same history for it.
# It returns 0 with $pick, 49 when something does not answer, or 3 when the
# archive is of no use.
STRICT={{ if .StrictArchive }}1{{ end }}
source= where= pick=
query() {
  PGCONNECT_TIMEOUT=15 timeout 60 /usr/lib/postgresql/$MAJOR/bin/psql "$source replication=true" -XAtq -c "$1" 2>>"$out"
}
history() { # without comments and reasons
  sed -E 's/^[0-9A-F]{8}\.history\|//' | awk '$1 ~ /^[0-9]+$/ && NF > 1 { print $1, $2 }'
}
choose() {
  pick= tl= now= best= best_repo= best_tl= start= repo=
  : >"$out"
  if [ -n "$source" ]; then
    tl=$(query IDENTIFY_SYSTEM | cut -d'|' -f2)
    [ -n "$tl" ] || { echo "the server to copy from does not answer" >>"$out"; return 49; }
    if [ "$tl" -gt 1 ]; then
      now=$(query "TIMELINE_HISTORY $tl" | history)
      [ -n "$now" ] || { echo "the server to copy from does not answer" >>"$out"; return 49; }
    fi
  fi
  info=$(timeout 300 pgbackrest $where --output=json info 2>>"$out") || return 49
  # The fields of a backup come in this order; the archive ids before them.
  for f in $(printf '%s\n' "$info" | grep -oE '"start":"[0-9A-F]{24}"|"repo-key":[0-9]+|"id":"[0-9.]+-[0-9]+"|"label":"[0-9]{8}-[0-9A-Z_-]+"' | tr -d '"'); do
    v=${f#*:}
    case "$f" in
    start:*) start=$((0x$(printf %s "$v" | cut -c1-8))) ;;
    repo-key:*) repo=$v ;;
    id:*) eval "archive_$repo=$v" ;;
    label:*)
      [ -n "$start" ] || continue
      if [ -n "$tl" ]; then
        [ "$start" -le "$tl" ] || continue
        [ -z "$STRICT" ] || [ "$start" -eq "$tl" ] || continue
      fi
      # The newest one of the first repository.
      if [ -z "$best" ] || [ "$repo" -le "$best_repo" ]; then
        best=$v best_repo=$repo best_tl=$start
      fi
      start=
      ;;
    esac
  done
  if [ -z "$best" ]; then
    # 99: a repository did not answer.
    ! printf %s "$info" | grep -q '"code":99' || { echo "a backup repository does not answer" >>"$out"; return 49; }
    echo "the repository has no backup to restore that began on the present timeline${tl:+ ($tl)}" >>"$out"
    return 3
  fi
  eval "dir=archive/${where##*--stanza=}/\$archive_$best_repo"
  if [ -z "$tl" ]; then
    # Nobody to ask: it must be the last timeline of the archive.
    last=$(timeout 120 pgbackrest $where --repo=$best_repo --filter='^[0-9A-F]{8}\.history$' repo-ls "$dir" 2>>"$out") || return 49
    last=$(printf '%s\n' "$last" | tail -n 1)
    if [ -n "$last" ] && [ $((0x${last%.history})) -gt "$best_tl" ]; then
      echo "the newest backup began before the last change of the primary" >>"$out"
      return 3
    fi
  elif [ "$best_tl" -gt 1 ]; then
    rc=0
    old=$(timeout 120 pgbackrest $where --repo=$best_repo repo-get "$dir/$(printf %08X "$best_tl").history" 2>>"$out") || rc=$?
    case $rc in
    0) ;;
    39 | 42 | 49 | 50 | 66 | 101) return 49 ;;
    *) old=x ;;
    esac
    if [ "$(printf '%s\n' "$old" | history)" != "$(printf '%s\n' "$now" | awk -v t="$best_tl" '$1 < t')" ]; then
      echo "the archive has another timeline $best_tl than the server to copy from" >>"$out"
      return 3
    fi
  fi
  pick="--set=$best --repo=$best_repo"
}

mode=$1
shift
rm -f "$NOTE.err"
note
case "$mode" in
restore)
  # pgbackrest ends when the link is down for a minute or two. Patroni would
  # then empty the data directory, or start the base backup, which does, and
  # terabytes begin again from nothing. So the restore is repeated here and goes
  # on with the files that are complete. This script fails, and leaves the rest
  # to the base backup, when
  #   - the repository has no backup,
  #   - the error is not about the link, for the third time without 10 GB of
  #     new files in between,
  #   - nothing arrived for 15 minutes, or 24 hours with a part of the database
  #     here already.
  # With --keep-trying (a server behind a weak link, a DR site) errors do not
  # count, and the limits are 24 hours and 7 days: a base backup cannot go on
  # after a cut at all.
  # A part of the database stays as long as no server answers that could give a
  # base backup: giving up removes it.
  forever= fresh= again= tries=0 bad=0 size=0 good=$since
  n=$#
  while [ $n -gt 0 ]; do
    a=$1 n=$((n - 1))
    shift
    case "$a" in
    --keep-trying) forever=1 ;;
    --connstring=*) source=${a#--connstring=} ;;
    --scope=* | --role=* | --datadir=* | --keep_data=* | --no_leader=*) ;;
    *) set -- "$@" "$a" ;;
    esac
    case "$a" in --config=*) where="$a $where" ;; --stanza=*) where="$where $a" ;; esac
  done
  [ -n "$(ls -A "$DATA" 2>/dev/null)" ] || fresh=1
  while :; do
    rc=0 start=$(date +%s)
    [ -n "$again" ] || choose || rc=$?
    if [ $rc -eq 0 ]; then
      run pgbackrest "$@" ${again:-$pick} --link-map=pg_wal="$target" restore >"$out" 2>&1 || rc=$?
    fi
    cat "$out"
    if [ $rc -eq 3 ]; then
      echo "clone_replica.sh: no backup to restore can be used" >&2
      exit 75
    fi
    [ $rc -ne 0 ] || break
    # 75 is "no backup", also when no repository answered: then a warning
    # before it has another reason.
    if [ $rc -eq 75 ] && ! grep -E 'repo[0-9]+: \[' "$out" | grep -qvE '\[(FileMissing|BackupSetInvalid)Error\]'; then
      if [ -n "$again" ]; then # that backup has expired; take the newest
        again= fresh=
        continue
      fi
      echo "clone_replica.sh: the repository has no backup to restore" >&2
      exit $rc
    fi
    # Directories without a file of a database: the first seconds of a restore.
    if [ $rc -eq 40 ] && [ ! -f "$DATA/PG_VERSION" ] && [ ! -f "$DATA/backup.manifest" ]; then
      empty
    fi
    now=$(date +%s) tries=$((tries + 1)) why=
    # 49 and 75: it did not get as far as the files.
    if [ $((now - start)) -ge 300 ] && [ -f "$DATA/backup.manifest" ] && [ $rc -ne 49 ] && [ $rc -ne 75 ]; then
      good=$now tries=1
    fi
    case $rc in
    39 | 42 | 49 | 50 | 66 | 75 | 101) cut=1 ;;
    *) cut= ;;
    esac
    # A base backup would not fit either.
    ! grep -q 'No space left on device' "$out" || cut=1
    if [ -z "$cut" ]; then
      had=$size size=$(du -sk "$DATA" | cut -f1)
      [ $((size - had)) -lt 10485760 ] || bad=0
      bad=$((bad + 1))
    fi
    limit=900 text="15 minutes"
    [ -z "$forever" ] || limit=86400 text="24 hours"
    if [ -f "$DATA/backup.manifest" ]; then
      limit=86400 text="24 hours"
      [ -z "$forever" ] || limit=604800 text="7 days"
    fi
    if [ -z "$cut" ] && [ -z "$forever" ]; then
      [ $bad -lt 3 ] || why="it failed $bad times"
    elif [ $((now - good)) -ge $limit ]; then
      why="nothing arrived for $text"
    fi
    if [ -n "$why" ] && { [ ! -f "$DATA/backup.manifest" ] && [ -z "$forever" ] || source_answers; }; then
      echo "clone_replica.sh: gave up the restore: $why (pgBackRest error $rc)" >&2
      exit $rc
    fi
    # The files of this run are known to be good, so size and time are enough
    # to skip them in the same backup. Files of older data are read in full.
    if [ -n "$fresh" ] && [ -f "$DATA/backup.manifest" ]; then
      label=$(sed -n 's/^backup-label="\([0-9A-Z_-]*\)"$/\1/p' "$DATA/backup.manifest")
      [ -z "$label" ] || again="--set=$label --force"
    fi
    stops=$((stops + 1))
    grep -E '^ERROR: |P00 +ERROR: ' "$out" | tail -n 1 >"$NOTE.err" || true
    note
    pause=$((tries * 15))
    [ $pause -le 300 ] || pause=300
    echo "clone_replica.sh: the restore stopped (pgBackRest error $rc). What is complete stays; it goes on in $pause s" >&2
    run sleep $pause
  done
  ;;
basebackup)
  source=
  for a; do
    case "$a" in --connstring=*) source=${a#--connstring=} ;; esac
  done
  [ -n "$source" ] || { echo "clone_replica.sh: no --connstring" >&2; exit 2; }
  empty
  rc=0
  run /usr/lib/postgresql/$MAJOR/bin/pg_basebackup --pgdata="$DATA" --waldir="$target" --wal-method=stream \
    --checkpoint=fast --max-rate=200M --progress --dbname="$source" >"$out" 2>&1 || rc=$?
  grep -v '^ *[0-9]*/[0-9]* kB (' "$out" || true
  if [ $rc -ne 0 ]; then
    empty
    exit $rc
  fi
  ;;
*)
  echo "clone_replica.sh: unknown mode $mode" >&2
  exit 2
  ;;
esac

# WAL of the old data, when it was on the mount point itself.
if [ "$link" = "$WAL" ]; then
  find "$WAL" -mindepth 1 -maxdepth 1 \( -name archive_status -o -name summaries \
    -o -type f -name '[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]*' \) -exec rm -rf {} +
fi
echo "clone_replica.sh: pg_wal is on $target"
