# pgforge/etcd: upstream etcd binaries with the fixed UID 1001 (plan §4.3, §9.7).
ARG ETCD_VERSION=v3.6.6
FROM gcr.io/etcd-development/etcd:${ETCD_VERSION} AS upstream
FROM debian:trixie-slim
RUN groupadd -r -g 1001 etcd && useradd -r -u 1001 -g 1001 -d /var/lib/etcd -s /usr/sbin/nologin etcd \
 && install -d -o 1001 -g 1001 -m 0700 /var/lib/etcd
COPY --from=upstream /usr/local/bin/etcd /usr/local/bin/etcdctl /usr/local/bin/etcdutl /usr/local/bin/
USER 1001:1001
CMD ["etcd", "--config-file", "/etc/etcd/etcd.yml"]
