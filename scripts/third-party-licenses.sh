#!/bin/sh
# Writes THIRD_PARTY_LICENSES.txt: the licenses of everything that is compiled
# into the pgfort programs. Run it after a change to go.mod (make licenses).
set -eu
export LC_ALL=C
cd "$(dirname "$0")/.."
out=THIRD_PARTY_LICENSES.txt
{
  echo "The pgfort programs contain the software below. Each part keeps its own license."
  echo
  echo "================ The Go standard library and runtime"
  echo
  cat "$(go env GOROOT)/LICENSE"
  {
    for sys in linux darwin; do
      CGO_ENABLED=0 GOOS=$sys go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/...
    done
  } | sort -u | while read -r mod version dir; do
    [ -n "$mod" ] || continue
    found=
    for f in "$dir"/LICENSE* "$dir"/COPYING* "$dir"/NOTICE* "$dir"/PATENTS*; do
      [ -f "$f" ] || continue
      found=1
      printf '\n================ %s %s: %s\n\n' "$mod" "$version" "$(basename "$f")"
      cat "$f"
    done
    [ -n "$found" ] || { echo "$mod has no license file" >&2; exit 1; }
  done
  printf '\n================ Vazirmatn, the Persian font of the panel\n\n'
  cat internal/controller/ui/fonts/OFL.txt
} > "$out.new"
mv "$out.new" "$out"
