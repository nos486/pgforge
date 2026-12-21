#!/bin/sh
# Smoke test of the image (run inside the container): preload libraries load,
# every standard extension can be created, and a PostGIS column works in a hypertable.
set -eu
D=$(mktemp -d /tmp/smoke.XXXXXX)
initdb -D "$D/data" -U postgres --auth=trust --data-checksums >/dev/null
pg_ctl -D "$D/data" -w -l "$D/log" -o "-c listen_addresses='' -c unix_socket_directories='$D' -c shared_preload_libraries=timescaledb,pg_stat_statements,auto_explain,pgaudit,pg_cron,pg_wait_sampling -c timescaledb.telemetry_level=off" start >/dev/null
psql -h "$D" -U postgres -d postgres -v ON_ERROR_STOP=1 -q <<'SQL'
CREATE EXTENSION timescaledb;
CREATE EXTENSION postgis;
CREATE EXTENSION postgis_raster;
CREATE EXTENSION postgis_topology;
CREATE EXTENSION pgrouting;
CREATE EXTENSION h3;
CREATE EXTENSION vector;
CREATE EXTENSION pg_cron;
CREATE EXTENSION pg_stat_statements;
CREATE EXTENSION pgaudit;
CREATE EXTENSION pg_wait_sampling;
CREATE EXTENSION hypopg;
CREATE EXTENSION pg_partman;
CREATE EXTENSION pg_repack;
CREATE EXTENSION pg_trgm;
CREATE EXTENSION btree_gist;
CREATE EXTENSION pgcrypto;
CREATE TABLE m (ts timestamptz NOT NULL, dev int, geom geometry(Point, 4326));
SELECT create_hypertable('m', 'ts');
INSERT INTO m VALUES (now(), 1, ST_SetSRID(ST_MakePoint(51.4, 35.7), 4326));
SELECT count(*) AS rows_with_geom FROM m WHERE ST_DWithin(geom::geography, ST_MakePoint(51.4, 35.7)::geography, 10);
SELECT extname, extversion FROM pg_extension ORDER BY 1;
SHOW timescaledb.telemetry_level;
SQL
pg_ctl -D "$D/data" -m fast -w stop >/dev/null
patroni --version
pgbackrest version
echo "smoke test passed"
