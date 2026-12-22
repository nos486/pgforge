#!/bin/sh
# One image file for "docker load" and "docker compose up" (docs/offline.md).
#   scripts/docker-kit.sh VERSION STAGE SIGNING_PUB OUT_DIR
# STAGE/bundle is the unpacked bundle; the other images must be built already
# (make images-controller images-app).
set -eu
VERSION=$1 STAGE=$2 PUB=$3 KIT=$4
sum() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }

cp deploy/docker/setup.sh "$STAGE/setup.sh"
cp "$PUB" "$STAGE/pgforge-signing.pub"
sed "s/@VERSION@/$VERSION/g" deploy/docker/docker-compose.yml > "$STAGE/docker-compose.yml"
# The setup and images services read it as other users.
chmod -R a+rX "$STAGE"
docker build -q -t "pgforge/bundle:$VERSION" --build-arg VERSION="$VERSION" -f deploy/docker/Dockerfile "$STAGE" >/dev/null

# Every image carries the version: the images of the previous version stay
# beside the new ones, so the way back needs no file.
IMAGES="pgforge/bundle:$VERSION pgforge/pgforge:$VERSION"
for i in registry:2 victoria-metrics:stable vmalert:stable alertmanager:latest; do
  docker tag "pgforge/$i" "pgforge/${i%%:*}:$VERSION"
  IMAGES="$IMAGES pgforge/${i%%:*}:$VERSION"
done
# See saveArgs in cmd/pgforge/bundle.go.
API=$(docker version -f '{{.Server.APIVersion}}')
PLATFORM=
if [ "${API%%.*}" -gt 1 ] || [ "${API#*.}" -ge 48 ]; then PLATFORM="--platform linux/amd64"; fi
rm -rf "$KIT"
mkdir -p "$KIT"
# Not a pipe from docker save: its failure would go unnoticed.
# shellcheck disable=SC2086
docker save $PLATFORM -o "$KIT/images.tar" $IMAGES
gzip -1 < "$KIT/images.tar" > "$KIT/pgforge-$VERSION.tar.gz"
rm "$KIT/images.tar"
cp "$STAGE/docker-compose.yml" "$KIT/docker-compose.yml"
cp docs/offline.md "$KIT/README.md"
(cd "$KIT" && sum "pgforge-$VERSION.tar.gz" docker-compose.yml README.md > SHA256SUMS)
du -sh "$KIT"
