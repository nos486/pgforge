#!/bin/sh
# Installs PGForge on a server without internet, or updates the controller
# there. It lies in the folder that `make offline` writes; copy the whole folder
# to the controller server and run, as root:
#
#   sh install.sh          check the files, then install or update
#   sh install.sh check    only check the files after the copy
#
# MGMT_IP=10.0.0.5   the server's address in the cluster network (default: its first)
# WORK=/app/bundle   where the bundle is unpacked (removed afterwards)
# NEW_KEY=1          accept an update that was signed with another key
# STANDBY=1          prepare a standby controller (docs/controller-standby.md)
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-/app/bundle}
KEYS=/app/pgforge/data/bundle-keys
say() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

say "checking the files"
cd "$HERE"
sha256sum -c --quiet SHA256SUMS || die "files are missing or damaged; copy them again"
say "the files are complete"
[ "${1:-}" != check ] || exit 0
[ $# -eq 0 ] || die "unknown argument $1"

[ "$(id -u)" -eq 0 ] || die "run as root (sudo sh install.sh)"
[ "$(uname -m)" = x86_64 ] || die "only x86_64 servers are supported"
DISK=$(dirname "$WORK"); [ -d "$DISK" ] || DISK=/
FREE=$(df -Pk "$DISK" | awk 'NR==2 {print int($4/1048576)}')
[ "$FREE" -ge "${MIN_FREE_GB:-12}" ] || die "$DISK has $FREE GB free, 12 GB are needed (or set WORK to a folder on another disk and MIN_FREE_GB)"

# The program runs from the server's own disk: USB drives are often mounted noexec.
rm -rf "$WORK/files" "$WORK/tool"
install -d -m 0700 "$WORK" "$WORK/tool" "$WORK/files"
trap 'rm -rf "$WORK/files" "$WORK/tool"; rmdir "$WORK" 2>/dev/null || true' EXIT
install -m 0755 pgforge "$WORK/tool/pgforge"

# An update must be signed with the key of the first installation.
PUB="$HERE/pgforge-signing.pub"
TRUST=$PUB
if [ -z "${NEW_KEY:-}" ]; then
  OLD=$(ls "$KEYS"/*.pub 2>/dev/null | paste -sd, - || true)
  [ -z "$OLD" ] || TRUST=$OLD
fi
say "checking the signature and unpacking"
# One file, or its parts in the order of their names.
"$WORK/tool/pgforge" bundle verify -pub "$TRUST" -extract "$WORK/files" pgforge-bundle-*.tar.zst* ||
  die "the bundle was not accepted. If you built it with a new signing key, run again with NEW_KEY=1"
[ "$TRUST" = "$PUB" ] && export BUNDLE_PUB="$PUB"
sh "$WORK/files/deploy/install.sh"
