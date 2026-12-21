# pgforge/haproxy: upstream HAProxy LTS; runs as uid 99 (plan §4.3, §9.3).
ARG HAPROXY_VERSION=3.2
FROM haproxy:${HAPROXY_VERSION}
USER root
RUN install -d -o 99 -g 99 -m 0750 /var/lib/haproxy
USER 99:99
