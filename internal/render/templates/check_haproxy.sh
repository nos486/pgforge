#!/bin/sh
# Healthy when HAProxy answers 200 on localhost (plan §9.5): it runs, and the
# other load balancer is not the only one that reaches the primary.
printf 'GET / HTTP/1.0\r\n\r\n' | socat -t 1 - TCP:127.0.0.1:8405,connect-timeout=1 2>/dev/null | grep -q '^HTTP/1[.][01] 200'
