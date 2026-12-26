#!/bin/sh
# Builds everything a site without internet needs (docs/offline.md). Runs on
# Linux or a Mac with internet and needs only Docker, git and make; Go runs in
# a container. Two folders with the same contents, for two ways to install:
#   offline/pgfort-VERSION-docker  one image file and docker-compose.yml, for
#                                   a server that has Docker
#   offline/pgfort-VERSION         the signed bundle and install.sh, which
#                                   also installs Docker
#
#   KIT=docker|bundle  only one of the two
#   VERSION=...    default 0.1.0-<date>.<commit>
#   SPLIT_MB=3900  files larger than this are split (FAT32 drives take 4 GB)
#   OUT=offline
set -eu
cd "$(dirname "$0")/.."
OUT=${OUT:-offline}
SPLIT_MB=${SPLIT_MB:-3900}
COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
VERSION=${VERSION:-0.1.0-$(date +%Y%m%d).$COMMIT}
ONLY=${KIT:-all}
KEY=pgfort-signing
PG_MAJOR=${PG_MAJOR:-18}
PG_IMAGE=${PG_IMAGE:-pgfort/postgres:$PG_MAJOR}
KIT=$OUT/pgfort-$VERSION
DKIT=$OUT/pgfort-$VERSION-docker
STAGE=$OUT/.stage
TOOLS=$OUT/tools
say() { printf '\n==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }
sum() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }
mk() { make --no-print-directory "$@" VERSION="$VERSION" COMMIT="$COMMIT" PG_MAJOR="$PG_MAJOR" PG_IMAGE="$PG_IMAGE"; }

case "$ONLY" in all|docker|bundle) ;; *) die "KIT is docker, bundle or all" ;; esac
docker info >/dev/null 2>&1 || die "Docker is not running"
# The servers are amd64, whatever this machine is.
export DOCKER_DEFAULT_PLATFORM=linux/amd64
export DOCKER_BUILDKIT=1
mkdir -p "$OUT"

say "1/7 the PgFort programs"
case "$(uname -s)" in Darwin) HOST_OS=darwin ;; *) HOST_OS=linux ;; esac
case "$(uname -m)" in arm64|aarch64) HOST_ARCH=arm64 ;; *) HOST_ARCH=amd64 ;; esac
programs() { # platform, folder
  rm -rf "$2"
  docker build -q --target bin --platform "$1" --build-arg VERSION="$VERSION" --build-arg COMMIT="$COMMIT" --output "type=local,dest=$2" . >/dev/null
}
programs linux/amd64 "$TOOLS/server"
programs "$HOST_OS/$HOST_ARCH" "$TOOLS/host"
PGFORT=$TOOLS/host/pgfort
"$PGFORT" version

say "2/7 the PostgreSQL image and its parameter catalog"
mk image-postgres
"$PGFORT" catalog gen -image "$PG_IMAGE" -o "catalog/pg$PG_MAJOR.json"

say "3/7 the other images"
mk images-controller images-services images-app

say "4/7 Docker, chrony and tools for blank servers"
for t in el8 el9 ubuntu22.04 ubuntu24.04; do
  # Run again after a failure, only what is missing is fetched.
  [ -z "$(find "$OUT" -maxdepth 1 -name ".packages-$t" -mtime -1)" ] || { echo "$t: fetched today"; continue; }
  scripts/fetch-packages.sh packages "$t"
  touch "$OUT/.packages-$t"
done

say "5/7 the signed bundle"
[ -f "$KEY.key" ] || "$PGFORT" bundle keygen -out "$KEY"
# The public key is the second half of the private one.
[ -f "$KEY.pub" ] || base64 -d < "$KEY.key" | tail -c 32 | base64 > "$KEY.pub"
rm -rf "$KIT" "$DKIT" "$STAGE"
mkdir -p "$KIT" "$STAGE/bundle"
FILE=pgfort-bundle-$VERSION-amd64.tar.zst
"$PGFORT" bundle build -key "$KEY.key" -pg "$PG_MAJOR" -o "$KIT/$FILE" -stage "$STAGE/bundle" \
  -bin "$TOOLS/server/pgfort,$TOOLS/server/pgfort-agent,$TOOLS/server/pgfort-check" \
  -include deploy,docs,examples,packages -images "$(mk -s print-bundle-images)"

say "6/7 the folder with the signed bundle"
if [ "$ONLY" = docker ]; then
  rm -rf "$KIT"
else
  if [ "$(($(wc -c < "$KIT/$FILE") / 1048576))" -ge "$SPLIT_MB" ]; then
    (cd "$KIT" && split -b "${SPLIT_MB}m" "$FILE" "$FILE.part-" && rm "$FILE")
  fi
  install -m 0755 "$TOOLS/server/pgfort" "$KIT/pgfort"
  install -m 0644 "$KEY.pub" "$KIT/pgfort-signing.pub"
  install -m 0755 deploy/offline-install.sh "$KIT/install.sh"
  install -m 0644 docs/offline.md "$KIT/README.md"
  (cd "$KIT" && sum pgfort pgfort-bundle-* pgfort-signing.pub install.sh README.md > SHA256SUMS)
  du -sh "$KIT"
fi

say "7/7 the folder with one image file"
if [ "$ONLY" != bundle ]; then
  scripts/docker-kit.sh "$VERSION" "$STAGE" "$KEY.pub" "$DKIT"
  if [ "$(($(wc -c < "$DKIT/pgfort-$VERSION.tar.gz") / 1048576))" -ge "$SPLIT_MB" ]; then
    echo "note: the image file is larger than $SPLIT_MB MB; a FAT32 drive cannot hold it (use exFAT, or KIT=bundle)"
  fi
fi
rm -rf "$STAGE"

printf '\nReady:\n'
[ "$ONLY" = bundle ] || cat <<END
  $DKIT
      for a server with Docker:   docker load -i pgfort-$VERSION.tar.gz && docker compose up -d
END
[ "$ONLY" = docker ] || cat <<END
  $KIT
      also installs Docker:       sudo sh install.sh
END
cat <<END
Copy one of them to the controller server.
Keep $KEY.key safe and private: updates must be signed with the same key.
END
