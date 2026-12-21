# pgforge/keepalived: VRRP unicast for the VIP (plan §9.5). Needs NET_ADMIN, NET_RAW, NET_BROADCAST.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends keepalived socat iproute2 \
 && rm -rf /var/lib/apt/lists/*
CMD ["keepalived", "--dont-fork", "--log-console", "--use-file", "/etc/keepalived/keepalived.conf"]
