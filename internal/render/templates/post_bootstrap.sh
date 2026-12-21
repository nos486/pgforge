#!/bin/sh
# Rendered by PGForge. Patroni runs this once, on the node that initialises the
# cluster, with a superuser connection URL as $1 (bootstrap.post_bootstrap).
# It creates the service roles and the PgBouncer auth_query function
# (plan §9.2). Everything is idempotent so a manual re-run is safe.
set -eu
URL="$1"

psql "$URL" -v ON_ERROR_STOP=1 -q <<'SQL'
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgbouncer_auth') THEN
    CREATE ROLE pgbouncer_auth LOGIN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgforge_monitor') THEN
    CREATE ROLE pgforge_monitor LOGIN IN ROLE pg_monitor;
  END IF;
END $$;
ALTER ROLE pgbouncer_auth PASSWORD '{{ secret "pgbouncer_auth" }}' CONNECTION LIMIT 10;
ALTER ROLE pgforge_monitor PASSWORD '{{ secret "pg_monitor" }}' CONNECTION LIMIT 10;
CREATE EXTENSION IF NOT EXISTS pg_cron;
SQL

# The auth_query function lives in every database PgBouncer serves. template1
# gets it too, so new databases inherit it. \connect keeps host, port and user.
FUNC=$(cat <<'SQL'
SET client_min_messages = warning;
CREATE SCHEMA IF NOT EXISTS pgforge AUTHORIZATION postgres;
REVOKE ALL ON SCHEMA pgforge FROM PUBLIC;
GRANT USAGE ON SCHEMA pgforge TO pgbouncer_auth;
CREATE OR REPLACE FUNCTION pgforge.user_lookup(i_username text, OUT usename text, OUT passwd text)
RETURNS SETOF record LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$
  SELECT rolname::text, rolpassword::text FROM pg_authid
  WHERE rolname = i_username AND rolcanlogin
    AND rolname NOT IN ('postgres', 'replicator', 'rewind_user', 'pgbouncer_auth')
$$;
REVOKE ALL ON FUNCTION pgforge.user_lookup(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgforge.user_lookup(text) TO pgbouncer_auth;
SQL
)
for db in template1 postgres; do
  printf '\\connect %s\n%s\n' "$db" "$FUNC"
done | psql "$URL" -v ON_ERROR_STOP=1 -q
