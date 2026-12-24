#!/bin/sh
# Heavy local checks of rendered configs with the real tools (run before pushing):
#   nft -c, docker compose config, patroni --validate-config, haproxy -c.
# Each check is skipped with a notice when its tool is not installed.
# Usage: scripts/check-rendered.sh [rendered-dir]   (default: rendered, from `make render-example`)
set -eu
R=${1:-rendered}
[ -d "$R" ] || { echo "no $R directory; run make render-example first" >&2; exit 1; }
fail=0
ok()   { printf 'ok    %s\n' "$*"; }
bad()  { printf 'FAIL  %s\n' "$*"; fail=1; }
skip() { printf 'skip  %s\n' "$*"; }

SUDO=""; [ "$(id -u)" -eq 0 ] || SUDO=sudo

if command -v nft >/dev/null 2>&1; then
  for f in "$R"/*/app/pgfort-agent/config/nftables.nft; do
    [ -f "$f" ] || continue # firewalld, or a firewall PgFort leaves alone
    if $SUDO nft -c -f "$f" >/dev/null 2>&1; then ok "nft $f"; else bad "nft $f"; $SUDO nft -c -f "$f" || true; fi
  done
else skip "nft not installed"; fi

# Real load, rollback and confirm of the agent's firewall in a throwaway network namespace.
if ls "$R"/*/app/pgfort-agent/config/nftables.nft >/dev/null 2>&1 && command -v nft >/dev/null 2>&1 && command -v unshare >/dev/null 2>&1 && $SUDO unshare -n true 2>/dev/null; then
  f=$(realpath "$(ls "$R"/*/app/pgfort-agent/config/nftables.nft | head -1)")
  if $SUDO env "PATH=$PATH" "HOME=$HOME" "GOCACHE=$(go env GOCACHE)" "GOMODCACHE=$(go env GOMODCACHE)" PGFORT_NFT_RULES="$f" \
       unshare -n go test -count=1 -tags nftlocal -run TestRealFirewall ./internal/agent/ >/tmp/pgfort-nft.log 2>&1; then
    ok "firewall apply/rollback/confirm (netns)"
  else bad "firewall apply/rollback/confirm (netns)"; cat /tmp/pgfort-nft.log; fi
else skip "no nftables rules or no network namespaces for the firewall round trip"; fi

if docker info >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  docker volume inspect pg_run >/dev/null 2>&1 || docker volume create pg_run >/dev/null
  for c in "$R"/*/app/*/docker-compose.yml; do
    if (cd "$(dirname "$c")" && docker compose config -q); then ok "compose $c"; else bad "compose $c"; fi
  done
else skip "docker daemon or compose not available"; fi

PATRONI=${PATRONI:-}
if [ -z "$PATRONI" ]; then
  if command -v patroni >/dev/null 2>&1; then PATRONI=patroni
  elif command -v python3 >/dev/null 2>&1; then
    V=${PGFORT_VENV:-$HOME/.cache/pgfort/patroni-venv}
    [ -x "$V/bin/patroni" ] || { python3 -m venv "$V" && "$V/bin/pip" install -q "patroni[etcd3]==4.1.*" psycopg2-binary; }
    PATRONI="$V/bin/patroni"
  fi
fi
if [ -n "$PATRONI" ]; then
  tmp=$(mktemp)
  for f in "$R"/*/app/postgres/config/patroni.yml; do
    [ -e "$f" ] || continue
    # Closed local port: the etcd reachability probe fails at once instead of timing out.
    sed 's/[0-9.]*:2379/127.0.0.1:1/g' "$f" > "$tmp"
    out=$("$PATRONI" --validate-config "$tmp" 2>&1 || true)
    rest=$(printf '%s\n' "$out" | grep -v -e 'is not reachable' -e 'bin_dir' -e '^$' || true)
    if [ -z "$rest" ]; then ok "patroni $f"; else bad "patroni $f"; printf '%s\n' "$rest"; fi
  done
  rm -f "$tmp"
else skip "patroni / python3 not available"; fi

if docker info >/dev/null 2>&1 && { docker image inspect haproxy:3.2 >/dev/null 2>&1 || docker pull -q haproxy:3.2 >/dev/null 2>&1; }; then
  for d in "$R"/*/app/haproxy/config; do
    [ -d "$d" ] || continue
    t=$(mktemp -d); cp -r "$d"/. "$t"/; mkdir -p "$t/certs"
    openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=t -keyout "$t/k" -out "$t/c" -days 1 >/dev/null 2>&1
    cp "$t/c" "$t/certs/ca.crt"; cat "$t/c" "$t/k" > "$t/certs/haproxy-client.pem"; cp "$t/certs/haproxy-client.pem" "$t/certs/haproxy-server.pem"
    chmod -R a+rX "$t"
    if docker run --rm -v "$t:/usr/local/etc/haproxy:ro" haproxy:3.2 haproxy -c -f /usr/local/etc/haproxy/haproxy.cfg >/dev/null 2>&1; then ok "haproxy $d"; else bad "haproxy $d"; fi
    rm -rf "$t"
  done
else skip "haproxy:3.2 image not available"; fi

# Alert rules, Alertmanager, scrape jobs and exporter TLS config (promtool/amtool:
#   GOBIN=/somewhere go install github.com/prometheus/prometheus/cmd/promtool@latest
#   GOBIN=/somewhere go install github.com/prometheus/alertmanager/cmd/amtool@latest).
PROMTOOL=${PROMTOOL:-$(command -v promtool || true)}
AMTOOL=${AMTOOL:-$(command -v amtool || true)}
if [ -n "$PROMTOOL" ] && command -v python3 >/dev/null 2>&1 && command -v openssl >/dev/null 2>&1; then
  t=$(mktemp -d)
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=t -keyout "$t/k" -out "$t/c" -days 1 >/dev/null 2>&1
  for f in "$R"/*/app/vmalert/config/rules/*.yml; do
    [ -f "$f" ] || continue
    if "$PROMTOOL" check rules "$f" >/dev/null 2>&1; then ok "rules $f"; else bad "rules $f"; "$PROMTOOL" check rules "$f" || true; fi
  done
  for f in "$R"/*/app/victoriametrics/config/scrape.d/*.yml; do
    [ -f "$f" ] || continue
    python3 - "$f" "$t" <<'PY'
import sys, yaml
jobs = yaml.safe_load(open(sys.argv[1]))
for j in jobs:
    if "tls_config" in j:
        j["tls_config"] = {"ca_file": sys.argv[2] + "/c", "cert_file": sys.argv[2] + "/c", "key_file": sys.argv[2] + "/k"}
yaml.safe_dump({"scrape_configs": jobs}, open(sys.argv[2] + "/prom.yml", "w"))
PY
    if "$PROMTOOL" check config --syntax-only "$t/prom.yml" >/dev/null 2>&1; then ok "scrape $f"; else bad "scrape $f"; "$PROMTOOL" check config --syntax-only "$t/prom.yml" || true; fi
  done
  for f in "$R"/*/app/exporters/config/web.yml; do
    sed -e "s|/etc/exporter/certs/exporter.crt|$t/c|; s|/etc/exporter/certs/exporter.key|$t/k|; s|/etc/exporter/certs/ca.crt|$t/c|" "$f" > "$t/web.yml"
    if "$PROMTOOL" check web-config "$t/web.yml" >/dev/null 2>&1; then ok "web-config $f"; else bad "web-config $f"; fi
  done
  rm -rf "$t"
else skip "promtool not available (rules, scrape jobs, exporter TLS)"; fi
if [ -n "$AMTOOL" ]; then
  for f in "$R"/*/app/alertmanager/config/alertmanager.yml; do
    [ -f "$f" ] || continue
    if "$AMTOOL" check-config "$f" >/dev/null 2>&1; then ok "alertmanager $f"; else bad "alertmanager $f"; "$AMTOOL" check-config "$f" || true; fi
  done
else skip "amtool not available"; fi

exit $fail
