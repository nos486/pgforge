#!/bin/sh
# Dump pg_settings of this image as JSON for the PGForge parameter catalog
# (plan §8b.2). Starts a throw-away cluster in /tmp with every preload library
# so that extension GUCs (timescaledb.*, cron.*, pgaudit.*, ...) are included.
set -eu
PRELOAD="${PRELOAD:-timescaledb,pg_stat_statements,auto_explain,pgaudit,pg_cron,pg_wait_sampling,pg_qualstats,pg_stat_kcache,credcheck}"
D=$(mktemp -d /tmp/pgcat.XXXXXX)
initdb -D "$D/data" -U postgres --auth=trust --no-sync >/dev/null
pg_ctl -D "$D/data" -o "-c listen_addresses='' -c unix_socket_directories='$D' -c shared_preload_libraries='$PRELOAD' -c timescaledb.telemetry_level=off" -w -l "$D/log" start >/dev/null
# Placeholder GUCs of extensions are registered once the library loads; LOAD the rest.
psql -h "$D" -U postgres -d postgres -Atq -v ON_ERROR_STOP=1 <<'SQL'
LOAD 'auto_explain';
SELECT json_build_object(
  'server_version', current_setting('server_version'),
  'server_version_num', current_setting('server_version_num')::int,
  'settings', json_agg(json_build_object(
     'name', name, 'setting', setting, 'unit', unit, 'category', category,
     'short_desc', short_desc, 'extra_desc', extra_desc, 'context', context,
     'vartype', vartype, 'min_val', min_val, 'max_val', max_val,
     'enumvals', enumvals, 'boot_val', boot_val, 'reset_val', reset_val)
   ORDER BY name))
FROM pg_settings;
SQL
pg_ctl -D "$D/data" -m fast -w stop >/dev/null
rm -rf "$D"
