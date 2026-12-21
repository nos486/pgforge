# pgforge/pgbouncer: PgBouncer from PGDG with the fixed UID 1002 (plan §4.3, §9.6).
FROM debian:trixie-slim
ARG PGBOUNCER_VERSION=1.26
RUN set -eux; \
    groupadd -r -g 1002 pgbouncer; useradd -r -u 1002 -g 1002 -d /var/run/pgbouncer -s /usr/sbin/nologin pgbouncer; \
    apt-get update; apt-get install -y --no-install-recommends ca-certificates curl lsb-release; \
    install -d /usr/share/postgresql-common/pgdg; \
    curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc; \
    echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" > /etc/apt/sources.list.d/pgdg.list; \
    apt-get update; apt-get install -y --no-install-recommends "pgbouncer=${PGBOUNCER_VERSION}*"; \
    rm -rf /var/lib/apt/lists/*; \
    install -d -o 1002 -g 1002 -m 0750 /var/run/pgbouncer /var/log/pgbouncer
USER 1002:1002
CMD ["pgbouncer", "/etc/pgbouncer/pgbouncer.ini"]
