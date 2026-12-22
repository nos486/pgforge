#!/bin/sh
# Rendered by PGForge. Patroni runs this to create a replica
# (create_replica_methods). It does what Patroni's own methods do, and keeps
# pg_wal on the WAL disk: without that, pg_basebackup and pgbackrest both make
# pg_wal a plain directory on the data disk.
#
#   clone_replica.sh restore <pgbackrest options>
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

mode=$1
shift
case "$mode" in
restore)
  pgbackrest "$@" --link-map=pg_wal="$target" restore
  ;;
basebackup)
  source=
  for a; do
    case "$a" in --connstring=*) source=${a#--connstring=} ;; esac
  done
  [ -n "$source" ] || { echo "clone_replica.sh: no --connstring" >&2; exit 2; }
  empty() {
    find "$DATA" -mindepth 1 -delete
    rm -rf "$target"
  }
  empty
  /usr/lib/postgresql/$MAJOR/bin/pg_basebackup --pgdata="$DATA" --waldir="$target" --wal-method=stream \
    --checkpoint=fast --max-rate=200M --dbname="$source" || { rc=$?; empty; exit $rc; }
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
