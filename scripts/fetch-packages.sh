#!/bin/sh
# Download the offline host packages of the bundle (plan §5c, §13) into
#   DIR/rpm/el8, DIR/rpm/el9          (with repodata, used by dnf)
#   DIR/deb/ubuntu22.04, .../ubuntu24.04  (with a Packages index, used by apt)
# Runs on the internet-connected build machine and needs only Docker: every
# distribution is resolved inside its own container, so the dependencies match.
# Usage: scripts/fetch-packages.sh [DIR] [el8 el9 ubuntu22.04 ubuntu24.04]
set -eu
OUT=${1:-packages}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- el8 el9 ubuntu22.04 ubuntu24.04
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)

DOCKER="docker-ce docker-ce-cli containerd.io docker-compose-plugin"
RPMS="$DOCKER chrony tar zstd iproute xfsprogs lvm2 tuned nftables container-selinux policycoreutils-python-utils audit irqbalance"
DEBS="$DOCKER chrony tar zstd iproute2 xfsprogs lvm2 nftables irqbalance"

rpm() { # el8|el9
  major=${1#el}
  mkdir -p "$OUT/rpm/$1"
  docker run --rm -e "RPMS=$RPMS" -v "$OUT/rpm/$1:/out" "rockylinux/rockylinux:$major" sh -euc '
    dnf -q -y install dnf-plugins-core createrepo_c
    dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
    rm -rf /out/*
    dnf -q -y download --resolve --alldeps --arch x86_64 --arch noarch --destdir /out $RPMS
    # The base system of the host stays as it is: glibc and friends are always there.
    rm -f /out/glibc-*.rpm /out/filesystem-*.rpm /out/rocky-*.rpm /out/setup-*.rpm /out/basesystem-*.rpm
    createrepo_c -q /out
    chown -R '"$(id -u):$(id -g)"' /out'
}

deb() { # ubuntu22.04|ubuntu24.04
  mkdir -p "$OUT/deb/$1"
  docker run --rm -e "DEBS=$DEBS" -e DEBIAN_FRONTEND=noninteractive -v "$OUT/deb/$1:/out" "ubuntu:${1#ubuntu}" sh -euc '
    apt-get -qq update
    apt-get -qq install -y ca-certificates curl dpkg-dev >/dev/null
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/docker.asc
    . /etc/os-release
    echo "deb [signed-by=/etc/apt/docker.asc] https://download.docker.com/linux/ubuntu $VERSION_CODENAME stable" > /etc/apt/sources.list.d/docker.list
    apt-get -qq update
    rm -rf /out/* /var/cache/apt/archives/*.deb
    apt-get -qq install -y --no-install-recommends --download-only $DEBS >/dev/null
    cp /var/cache/apt/archives/*.deb /out/
    cd /out && dpkg-scanpackages -m . /dev/null > Packages 2>/dev/null
    chown -R '"$(id -u):$(id -g)"' /out'
}

for t in "$@"; do
  case $t in
    el8|el9) rpm "$t" ;;
    ubuntu22.04|ubuntu24.04) deb "$t" ;;
    *) echo "unknown target $t" >&2; exit 2 ;;
  esac
  echo "$t: $(find "$OUT" -path "*$t*" \( -name '*.rpm' -o -name '*.deb' \) | wc -l) packages"
done
