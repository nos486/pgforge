#!/bin/sh
# Healthy when the HAProxy admin socket answers (plan §9.5).
echo "show info" | socat -t 1 stdio unix-connect:/var/lib/haproxy/admin.sock 2>/dev/null | grep -q '^Pid:'
