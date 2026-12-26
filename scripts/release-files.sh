#!/bin/sh
# Prepares the folder of the docker kit for a GitHub release and prints the
# release notes. A release file may have 2 GiB at most, so a larger image file
# is split.
#   scripts/release-files.sh VERSION DIR
set -eu
VERSION=$1 DIR=$2
MAX_MB=${MAX_MB:-1900}
FILE=pgfort-$VERSION.tar.gz
URL=https://github.com/nos486/pgfort/releases/download/v$VERSION

cd "$DIR"
if [ "$(($(wc -c < "$FILE") / 1048576))" -ge "$MAX_MB" ]; then
  split -b "${MAX_MB}m" "$FILE" "$FILE.part-"
  rm "$FILE"
fi

cat <<END
PgFort with everything it installs, for x86_64 servers. The server that runs the panel needs Docker with the
compose plugin and 20 GB of free disk; no server needs internet.

Download the files, on the server or on any computer and copy them there:

\`\`\`sh
mkdir pgfort-$VERSION && cd pgfort-$VERSION
END
for f in *; do echo "curl -fLO $URL/$f"; done
[ -f "$FILE" ] || echo "cat $FILE.part-* > $FILE && rm $FILE.part-*"
cat <<END
sha256sum -c SHA256SUMS
\`\`\`

Start the panel:

\`\`\`sh
sudo docker load -i $FILE
sudo docker compose up -d
sudo cat /app/pgfort/data/admin.token
\`\`\`

Open \`https://SERVER/\` and sign in with the token. [The installation guide](https://github.com/nos486/pgfort/blob/v$VERSION/docs/offline.md) has the next steps and the update of an older version.

PgFort is under the Apache License 2.0. The file also holds separate programs that keep their own licenses, among
them PostgreSQL, TimescaleDB, HAProxy, keepalived and MinIO. How each is built, with the address and version of its
source, is in [images](https://github.com/nos486/pgfort/tree/v$VERSION/images) and the [Makefile](https://github.com/nos486/pgfort/blob/v$VERSION/Makefile).
END
