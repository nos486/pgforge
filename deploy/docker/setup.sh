#!/bin/sh
# The "setup" service of deploy/docker/docker-compose.yml: prepares the server
# for the controller, the way deploy/install.sh does it without a container.
# Runs before every start of the compose project and changes nothing that is
# already right.
set -eu
APP=/app
HOST=$APP/pgforge/host
VERSION=${PGFORGE_VERSION:?}
say() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

FIRST=
[ -s "$APP/pgforge/data/pgforge.db" ] || FIRST=1
if [ -n "$FIRST" ]; then
  # 0A: a listening socket; 01BB: port 443.
  if cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | awk '$4 == "0A" && $2 ~ /:01BB$/ {f=1} END {exit !f}' &&
    ! grep -qsx pgforge /proc/[0-9]*/comm; then
    die "port 443 is in use on this server; the panel needs it. Stop that program and run docker compose up -d again"
  fi
fi
if [ "$(cat "$HOST/version" 2>/dev/null || true)" != "$VERSION" ]; then
  FREE=$(df -Pm "$APP" | awk 'NR==2 {print $4}')
  [ "$FREE" -ge "${MIN_FREE_MB:-6000}" ] || die "$APP has $FREE MB free, ${MIN_FREE_MB:-6000} MB are needed"
fi

# ---- folders (plan §4.2) ----
install -d -m 0755 "$APP"
install -d -o 1010 -g 1010 -m 0750 "$APP/pgforge" "$APP/pgforge/data" "$APP/pgforge/logs" "$APP/pgforge/backups"
install -d -m 0755 "$HOST" "$APP/pgforge/compose" "$APP/pgforge/packages" "$APP/pgforge/config" "$APP/pgforge/config/catalog"
install -d -m 0755 "$APP/registry" "$APP/victoriametrics" "$APP/vmalert" "$APP/vmalert/config" "$APP/alertmanager"
install -d -o 1003 -g 1003 -m 0750 "$APP/registry/data" "$APP/registry/config" "$APP/registry/config/certs"
install -d -o 1004 -g 1004 -m 0750 "$APP/victoriametrics/data" "$APP/victoriametrics/config" "$APP/vmalert/config/rules"
install -d -o 1005 -g 1005 -m 0750 "$APP/alertmanager/data" "$APP/alertmanager/config"
# Neither program starts without its file; the first Apply replaces them.
[ -f "$APP/victoriametrics/config/scrape.yml" ] || printf 'scrape_configs: []\n' > "$APP/victoriametrics/config/scrape.yml"
[ -f "$APP/alertmanager/config/alertmanager.yml" ] || printf 'route:\n  receiver: default\nreceivers:\n  - name: default\n' > "$APP/alertmanager/config/alertmanager.yml"

# ---- this server's address in the cluster network ----
# Kept outside data/: a backup restored on another server must not bring the
# address of the old one. First the address, then other names of the panel.
MINE=$(hostname -I 2>/dev/null || true)
OLD=$(cat "$HOST/address" 2>/dev/null || true)
OLD_IP=${OLD%%,*}
[ -n "$OLD_IP" ] || OLD_IP=$(sed -n 's/^MGMT_IP=//p' "$APP/pgforge/.env" 2>/dev/null || true)
case " $MINE " in *" $OLD_IP "*) ;; *)
  [ -z "$OLD_IP" ] || say "this server no longer has the address $OLD_IP"
  OLD_IP= ;;
esac
IP=${MGMT_IP:-${OLD_IP:-$(echo "$MINE" | awk '{print $1}')}}
[ -n "$IP" ] || die "cannot find this server's address; run MGMT_IP=<cluster network address> docker compose up -d"
case " $MINE " in *" $IP "*) ;; *) die "$IP is not an address of this server (it has: $MINE)" ;; esac
NAMES=${PANEL_HOSTS:-}
if [ -z "$NAMES" ]; then case "$OLD" in *,*) NAMES=${OLD#*,} ;; esac; fi
printf '%s\n' "$IP${NAMES:+,$NAMES}" > "$HOST/address"

# ---- the panel runs without root and listens on 443 ----
echo 'net.ipv4.ip_unprivileged_port_start = 443' > /host/sysctl.d/91-pgforge-controller.conf
echo 443 > /proc/sys/net/ipv4/ip_unprivileged_port_start

# ---- programs and packages ----
# The files are replaced inside their folders: a running container has these
# folders mounted and would keep a deleted one.
if [ "$(cat "$HOST/version" 2>/dev/null || true)" != "$VERSION" ]; then
  install -m 0644 /bundle/compat.yaml "$APP/pgforge/config/compat.yaml"
  cp /bundle/catalog/*.json "$APP/pgforge/config/catalog/" 2>/dev/null || true
  if [ -d /bundle/packages ]; then
    find "$APP/pgforge/packages" -mindepth 1 -delete
    cp -r /bundle/packages/. "$APP/pgforge/packages/"
    chmod -R a+rX "$APP/pgforge/packages"
  fi
  for p in pgforge pgforge-check; do
    # A new file and a rename: the old program may be running.
    { cp "/bundle/bin/$p" "/host/bin/.$p.new" && chmod 0755 "/host/bin/.$p.new" && mv "/host/bin/.$p.new" "/host/bin/$p"; } ||
      say "could not install $p in /usr/bin; use: docker exec pgforge pgforge"
  done
fi
# The panel accepts later bundles and extensions signed with this key.
install -d -o 1010 -g 1010 -m 0750 "$APP/pgforge/data/bundle-keys"
KEY=$(sha256sum /setup/pgforge-signing.pub | cut -c1-12)
install -o 1010 -g 1010 -m 0644 /setup/pgforge-signing.pub "$APP/pgforge/data/bundle-keys/$KEY.pub"
# One compose file per version, for the way back (pgforge undo-update).
install -m 0644 /setup/docker-compose.yml "$APP/pgforge/compose/$VERSION.yml"
install -m 0644 /setup/docker-compose.yml "$APP/pgforge/docker-compose.yml"
echo "$VERSION" > "$HOST/version"

say "PGForge $VERSION on this server: https://$IP/"
if [ -n "$FIRST" ]; then
  say "admin token, after the start: sudo cat $APP/pgforge/data/admin.token"
  if grep -qsx firewalld /proc/[0-9]*/comm; then
    say "firewalld is running and may block the panel. Open it for your admin network:"
    echo "    firewall-cmd --add-rich-rule='rule family=ipv4 source address=ADMIN_NETWORK/CIDR port port=443 protocol=tcp accept'"
  fi
fi
