#!/bin/sh
# PgFort controller installer, shipped inside the signed bundle (plan §1b.3):
#   OS check -> Docker from the bundle's offline RPM/DEB -> docker load ->
#   /app/pgfort -> docker compose up -d -> panel URL and one-time admin token.
# Run from the extracted bundle directory as root:  sh deploy/install.sh
# STANDBY=1 prepares a warm standby controller: only the local registry starts
# (docs/controller-standby.md).
set -eu

BUNDLE_DIR=$(cd "$(dirname "$0")/.." && pwd)
APP=/app
say() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || die "run as root"
[ "$(uname -m)" = "x86_64" ] || die "only x86_64 is supported in v1"

# ---- 1. operating system (plan §1b.2) ----
. /etc/os-release
case "$ID:$VERSION_ID" in
  rhel:9.*|rocky:9.*|almalinux:9.*) FAMILY=rpm; EL=el9 ;;
  rhel:8.10|rocky:8.10|almalinux:8.10) FAMILY=rpm; EL=el8 ;;
  rhel:8.*|rocky:8.*|almalinux:8.*) die "$PRETTY_NAME is out of Red Hat/Docker support; upgrade to 8.10 or 9.x" ;;
  ubuntu:22.04|ubuntu:24.04) FAMILY=deb ;;
  *) die "$PRETTY_NAME is not supported (RHEL/Rocky/Alma 9.x or 8.10, Ubuntu 22.04/24.04)" ;;
esac
say "host: $PRETTY_NAME"

# ---- 2. Docker Engine and zstd from the bundle (offline) ----
# packages/ in the bundle is a dnf or apt repository (scripts/fetch-packages.sh):
# only what is missing is installed, with the dependencies this host needs.
# A Docker that was here before keeps its settings when it holds anything: with
# another data-root its containers would be gone after the restart below.
IN_USE=
if command -v docker >/dev/null 2>&1; then
  [ -z "$(docker ps -aq 2>/dev/null; docker images -q 2>/dev/null)" ] || IN_USE=1
fi
PKGS=
command -v docker >/dev/null 2>&1 || PKGS="docker-ce docker-ce-cli containerd.io docker-compose-plugin"
command -v zstd >/dev/null 2>&1 || PKGS="$PKGS zstd"
if [ -n "$PKGS" ]; then
  say "installing from the bundle: $PKGS"
  if [ "$FAMILY" = rpm ]; then
    REPO="$BUNDLE_DIR/packages/rpm/$EL"
    [ -d "$REPO/repodata" ] || die "the bundle has no packages for $EL; install $PKGS and run this again"
    # shellcheck disable=SC2086
    dnf install -y --disablerepo='*' --repofrompath="pgfort-bundle,file://$REPO" \
      --setopt="pgfort-bundle.gpgcheck=0" --setopt="pgfort-bundle.module_hotfixes=1" $PKGS
  else
    REPO="$BUNDLE_DIR/packages/deb/$ID$VERSION_ID"
    [ -f "$REPO/Packages" ] || die "the bundle has no packages for $ID$VERSION_ID; install $PKGS and run this again"
    echo "deb [trusted=yes] file://$REPO ./" > /run/pgfort-bundle.list
    APT="-o Dir::Etc::sourcelist=/run/pgfort-bundle.list -o Dir::Etc::sourceparts=- -o APT::Sandbox::User=root"
    # shellcheck disable=SC2086
    apt-get update $APT -o APT::Get::List-Cleanup=0
    # shellcheck disable=SC2086
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends $APT $PKGS
  fi
fi
install -d -m 0711 "$APP/docker/data"
install -d /etc/docker
if [ -n "$IN_USE" ]; then
  say "Docker is in use on this server: its settings and containers stay as they are"
elif [ ! -f /etc/docker/daemon.json ]; then
  # The storage driver and address pools are those of the Standards step
  # (internal/standards): with another storage driver, bootstrapping this host
  # would hide every image and container started here.
  cat > /etc/docker/daemon.json <<JSON
{
  "data-root": "$APP/docker/data",
  "storage-driver": "overlay2",
  "bip": "172.31.255.1/24",
  "default-address-pools": [{"base": "172.30.0.0/16", "size": 24}],
  "live-restore": true,
  "log-driver": "json-file",
  "log-opts": {"max-size": "50m", "max-file": "5"},
  "userland-proxy": false
}
JSON
  systemctl restart docker # the deb starts it with the default data-root
fi
systemctl enable --now docker
docker compose version >/dev/null 2>&1 || die "docker compose plugin is missing"

# ---- 3. images ----
say "loading images"
for img in "$BUNDLE_DIR"/images/*.tar.zst; do
  [ -e "$img" ] || continue
  zstd -dc "$img" | docker load
done

# ---- 4. /app layout (plan §4.2) ----
say "creating $APP layout"
install -d -m 0755 "$APP"
install -d -o 1010 -g 1010 -m 0750 "$APP/pgfort" "$APP/pgfort/data" "$APP/pgfort/logs" "$APP/pgfort/backups"
install -d -m 0755 "$APP/pgfort/config" "$APP/pgfort/config/catalog"
install -d -o 1003 -g 1003 -m 0750 "$APP/registry/data" "$APP/registry/config/certs"
install -d -o 1004 -g 1004 -m 0750 "$APP/victoriametrics/data" "$APP/vmalert/config/rules"
install -d -o 1005 -g 1005 -m 0750 "$APP/alertmanager/data" "$APP/alertmanager/config"
install -d -o 1004 -g 1004 -m 0750 "$APP/victoriametrics/config"
# VictoriaMetrics does not start without a scrape file; the first Apply replaces it.
[ -f "$APP/victoriametrics/config/scrape.yml" ] || printf 'scrape_configs: []\n' > "$APP/victoriametrics/config/scrape.yml"
# The CLI (bootstrap, apply, admin, controller, restore) and the doctor.
install -m 0755 "$BUNDLE_DIR/bin/pgfort" "$BUNDLE_DIR/bin/pgfort-check" /usr/bin/ # sudo on RHEL does not look in /usr/local/bin
install -m 0644 "$BUNDLE_DIR/compat.yaml" "$APP/pgfort/config/compat.yaml"
# The first setup from the panel installs Docker and the base tools on new
# servers from here.
if [ -d "$BUNDLE_DIR/packages" ]; then
  # Inside the folder: the running controller has it mounted.
  install -d -m 0755 "$APP/pgfort/packages"
  find "$APP/pgfort/packages" -mindepth 1 -delete
  cp -r "$BUNDLE_DIR/packages/." "$APP/pgfort/packages/"
  chmod -R a+rX "$APP/pgfort/packages"
fi
cp "$BUNDLE_DIR"/catalog/*.json "$APP/pgfort/config/catalog/" 2>/dev/null || true
install -m 0640 "$BUNDLE_DIR/deploy/controller/docker-compose.yml" "$APP/pgfort/docker-compose.yml"
[ -f "$APP/alertmanager/config/alertmanager.yml" ] || printf 'route:\n  receiver: default\nreceivers:\n  - name: default\n' > "$APP/alertmanager/config/alertmanager.yml"
VERSION=$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' "$BUNDLE_DIR/manifest.json" | head -n1)
# The registry gateway listens on this address: the nodes pull their images from it.
# An update keeps the address and every other setting of the first installation.
ENV_FILE="$APP/pgfort/.env"
UPDATE=
OLD_VERSION=$(sed -n 's/^PGFORT_VERSION=//p' "$ENV_FILE" 2>/dev/null || true)
if [ -s "$APP/pgfort/data/pgfort.db" ] && [ "$OLD_VERSION" != "$VERSION" ]; then UPDATE=1; fi
OLD_IP=$(sed -n 's/^MGMT_IP=//p' "$ENV_FILE" 2>/dev/null || true)
# An installation from one file (deploy/docker) keeps it here.
[ -n "$OLD_IP" ] || OLD_IP=$(cut -d, -f1 "$APP/pgfort/host/address" 2>/dev/null || true)
MGMT_IP=${MGMT_IP:-${OLD_IP:-$(hostname -I 2>/dev/null | awk '{print $1}')}}
[ -n "$MGMT_IP" ] || die "cannot find this server's address; run again with MGMT_IP=<cluster network address>"
OTHER=$(grep -v -e '^PGFORT_VERSION=' -e '^MGMT_IP=' "$ENV_FILE" 2>/dev/null || true)
printf 'PGFORT_VERSION=%s\nMGMT_IP=%s\n%s\n' "$VERSION" "$MGMT_IP" "$OTHER" > "$ENV_FILE"
chmod 0600 "$APP/pgfort/.env"

# Keys whose bundles the panel accepts: BUNDLE_PUB=/path/key.pub sh deploy/install.sh
# (take the key from a trusted channel, not from the bundle it verifies).
if [ -n "${BUNDLE_PUB:-}" ]; then
  install -d -o 1010 -g 1010 -m 0750 "$APP/pgfort/data/bundle-keys"
  install -o 1010 -g 1010 -m 0644 "$BUNDLE_PUB" "$APP/pgfort/data/bundle-keys/"
fi

# ---- 5. start ----
# The controller runs as uid 1010 on the host network and serves the panel on 443.
echo 'net.ipv4.ip_unprivileged_port_start = 443' > /etc/sysctl.d/91-pgfort-controller.conf
sysctl -q -p /etc/sysctl.d/91-pgfort-controller.conf
if [ -n "${STANDBY:-}" ]; then
  (cd "$APP/pgfort" && docker compose up -d registry)
  say "standby host is ready; next: pgfort controller standby init (docs/controller-standby.md)"
  exit 0
fi
say "starting the controller"
(cd "$APP/pgfort" && docker compose up -d)

# ---- 6. the bundle's images in the internal registry: new servers pull them ----
# Tags that clusters use are never moved, and the bundle is listed in the panel
# under Updates, ready for the clusters (docs/offline.md).
say "filling the internal registry"
/usr/bin/pgfort bundle install-images -data "$APP/pgfort/data" "$BUNDLE_DIR"

if [ -n "$UPDATE" ]; then
  say "the controller runs version $VERSION: https://$MGMT_IP/"
  say "next, for every cluster: Updates in the panel, bundle $VERSION, Update agents only; then Plan update for PostgreSQL and the rest"
  exit 0
fi

# ---- 7. one-time admin token ----
i=0
while [ ! -s "$APP/pgfort/data/admin.token" ] && [ $i -lt 30 ]; do sleep 1; i=$((i+1)); done
say "PgFort is running: https://$MGMT_IP/"
if [ -s "$APP/pgfort/data/admin.token" ]; then
  say "one-time admin token: $(cat "$APP/pgfort/data/admin.token")"
fi
if [ "$(systemctl is-active firewalld 2>/dev/null || true)" = active ]; then
  say "firewalld is running and may block the panel. Until this server is bootstrapped, open it for your admin network:"
  echo "    firewall-cmd --add-rich-rule='rule family=ipv4 source address=ADMIN_NETWORK/CIDR port port=443 protocol=tcp accept'"
fi
