# syntax=docker/dockerfile:1.7
# pgforge/postgres: PostgreSQL + TimescaleDB + PostGIS + standard extensions +
# Patroni + pgBackRest in one image (plan §7.1, §7.5, §1b.1).
#
# Tag: pgforge/postgres:<pgmajor>.<pgminor>-ts<tsver>-b<build>
# Versions come from compat.yaml through build args; `pgforge bundle build`
# resolves ".x" versions and pins the resulting digest in the bundle manifest.
ARG BASE_IMAGE=debian:trixie-slim
FROM ${BASE_IMAGE} AS base

ARG PG_MAJOR=18
# PG_OLD_MAJOR builds the major-upgrade "bridge" image (plan §7.1, §11.23b):
# the server and the same extensions for the old major too, with the same
# TimescaleDB version, so pg_upgrade can run old and new binaries side by side.
ARG PG_OLD_MAJOR=
ARG PG_VERSION=18.7
ARG TIMESCALEDB_VERSION=2.30
ARG POSTGIS_MAJOR=3
ARG PATRONI_VERSION=4.1.6
ARG BUILD=1

ENV LANG=C.UTF-8 \
    PG_MAJOR=${PG_MAJOR} \
    PATH=/usr/lib/postgresql/${PG_MAJOR}/bin:/opt/patroni/bin:$PATH \
    PROJ_NETWORK=OFF \
    PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf

# UID/GID 999 is fixed across all nodes (plan §4.3). Created before any package
# so the postgresql packages do not pick another id.
RUN groupadd -r -g 999 postgres \
 && useradd -r -u 999 -g 999 -d /var/lib/postgresql -s /bin/bash postgres \
 && mkdir -p /var/lib/postgresql && chown 999:999 /var/lib/postgresql

# Several layers on purpose: a cut link loses only the layer it was in, and an
# update brings only the layers that changed.
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl gnupg lsb-release; \
    install -d /usr/share/postgresql-common/pgdg /etc/apt/keyrings; \
    curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
      -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc; \
    echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" \
      > /etc/apt/sources.list.d/pgdg.list; \
    curl -fsSL https://packagecloud.io/timescale/timescaledb/gpgkey | gpg --dearmor -o /etc/apt/keyrings/timescaledb.gpg; \
    echo "deb [signed-by=/etc/apt/keyrings/timescaledb.gpg] https://packagecloud.io/timescale/timescaledb/debian/ $(lsb_release -cs) main" \
      > /etc/apt/sources.list.d/timescaledb.list; \
    # Do not let postgresql-common create a cluster inside the image.
    install -d /etc/postgresql-common/createcluster.d; \
    echo 'create_main_cluster = false' > /etc/postgresql-common/createcluster.d/pgforge.conf; \
    apt-get install -y --no-install-recommends python3 python3-venv tini socat jq less procps iproute2 locales; \
    apt-get purge -y --auto-remove gnupg; \
    rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      "postgresql-${PG_MAJOR}=${PG_VERSION}*" \
      "postgresql-client-${PG_MAJOR}=${PG_VERSION}*" \
      pgbackrest; \
    # backup-standby=prefer, and a lock of its own for each repository.
    dpkg --compare-versions "$(dpkg-query -W -f='${Version}' pgbackrest)" ge 2.54; \
    rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      "timescaledb-2-postgresql-${PG_MAJOR}=${TIMESCALEDB_VERSION}*" \
      "timescaledb-2-loader-postgresql-${PG_MAJOR}=${TIMESCALEDB_VERSION}*" \
      timescaledb-tools; \
    rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      "postgresql-${PG_MAJOR}-postgis-${POSTGIS_MAJOR}" \
      "postgresql-${PG_MAJOR}-postgis-${POSTGIS_MAJOR}-scripts" \
      "postgresql-${PG_MAJOR}-pgrouting" \
      "postgresql-${PG_MAJOR}-h3" \
      proj-data; \
    rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      "postgresql-${PG_MAJOR}-cron" \
      "postgresql-${PG_MAJOR}-pgaudit" \
      "postgresql-${PG_MAJOR}-pg-wait-sampling" \
      "postgresql-${PG_MAJOR}-partman" \
      "postgresql-${PG_MAJOR}-repack" \
      "postgresql-${PG_MAJOR}-pgvector" \
      "postgresql-${PG_MAJOR}-hypopg" \
      "postgresql-${PG_MAJOR}-pg-qualstats" \
      "postgresql-${PG_MAJOR}-pg-stat-kcache" \
      "postgresql-${PG_MAJOR}-credcheck"; \
    rm -rf /var/lib/apt/lists/*

# Patroni in a pinned venv (plan §7.1).
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends python3-dev gcc libpq-dev; \
    python3 -m venv /opt/patroni; \
    /opt/patroni/bin/pip install --no-cache-dir "patroni[etcd3,psycopg3]==${PATRONI_VERSION}" "psycopg[binary]"; \
    apt-get purge -y --auto-remove python3-dev gcc libpq-dev; \
    rm -rf /var/lib/apt/lists/* /root/.cache

RUN set -eux; \
    if [ -n "${PG_OLD_MAJOR}" ]; then \
      apt-get update; \
      apt-get install -y --no-install-recommends \
        "postgresql-${PG_OLD_MAJOR}" \
        "timescaledb-2-postgresql-${PG_OLD_MAJOR}=${TIMESCALEDB_VERSION}*" \
        "timescaledb-2-loader-postgresql-${PG_OLD_MAJOR}=${TIMESCALEDB_VERSION}*" \
        "postgresql-${PG_OLD_MAJOR}-postgis-${POSTGIS_MAJOR}" \
        "postgresql-${PG_OLD_MAJOR}-postgis-${POSTGIS_MAJOR}-scripts" \
        "postgresql-${PG_OLD_MAJOR}-pgrouting" "postgresql-${PG_OLD_MAJOR}-h3" "postgresql-${PG_OLD_MAJOR}-cron" \
        "postgresql-${PG_OLD_MAJOR}-pgaudit" "postgresql-${PG_OLD_MAJOR}-pg-wait-sampling" "postgresql-${PG_OLD_MAJOR}-partman" \
        "postgresql-${PG_OLD_MAJOR}-repack" "postgresql-${PG_OLD_MAJOR}-pgvector" "postgresql-${PG_OLD_MAJOR}-hypopg" \
        "postgresql-${PG_OLD_MAJOR}-pg-qualstats" "postgresql-${PG_OLD_MAJOR}-pg-stat-kcache" "postgresql-${PG_OLD_MAJOR}-credcheck"; \
      rm -rf /var/lib/apt/lists/*; \
    fi

# A database that comes from another server keeps its sort order only when its
# locale exists here (docs/migration.md).
RUN set -eux; \
    for l in en_US en_GB en_CA en_AU de_DE de_AT de_CH fr_FR es_ES it_IT pt_BR pt_PT nl_NL sv_SE da_DK nb_NO fi_FI pl_PL cs_CZ sk_SK hu_HU ro_RO \
             ru_RU uk_UA bg_BG el_GR tr_TR fa_IR ar_SA ar_AE ar_EG he_IL hi_IN en_IN id_ID vi_VN th_TH ja_JP ko_KR zh_CN zh_TW; do \
      localedef -i "$l" -f UTF-8 "$l.UTF-8"; \
    done; \
    # The controller reads it: an image without the locale of a database cannot run it.
    install -d /usr/share/pgforge; \
    locale -a > /usr/share/pgforge/locales

# The tiger geocoder is US-only data and not shipped (plan §7.5).
RUN rm -f /usr/share/postgresql/${PG_MAJOR}/extension/postgis_tiger_geocoder*

RUN install -d -o 999 -g 999 -m 0700 /var/lib/postgresql/data /var/lib/postgresql/wal /run/patroni \
 && install -d -o 999 -g 999 -m 0775 /var/run/postgresql \
 && install -d -o 999 -g 999 -m 0750 /var/log/postgresql /var/log/patroni /var/log/pgbackrest /var/spool/pgbackrest /etc/pgbackrest \
 && install -d -m 0755 /etc/patroni

COPY --chmod=0755 healthcheck.sh /usr/local/bin/pgforge-healthcheck
COPY --chmod=0755 catalog-dump.sh /usr/local/bin/pgforge-catalog-dump
COPY --chmod=0755 smoke-test.sh /usr/local/bin/pgforge-smoke-test

LABEL org.opencontainers.image.title="pgforge/postgres" \
      org.opencontainers.image.source="https://github.com/nos486/pgforge" \
      io.pgforge.pg-major="${PG_MAJOR}" \
      io.pgforge.pg-old-major="${PG_OLD_MAJOR}" \
      io.pgforge.pg-version="${PG_VERSION}" \
      io.pgforge.timescaledb="${TIMESCALEDB_VERSION}" \
      io.pgforge.patroni="${PATRONI_VERSION}" \
      io.pgforge.build="${BUILD}"

USER 999:999
WORKDIR /var/lib/postgresql
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["patroni", "/etc/patroni/patroni.yml"]
