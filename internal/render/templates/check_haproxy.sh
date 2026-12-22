#!/bin/sh
# Healthy when HAProxy answers a request on localhost (plan §9.5).
printf 'GET / HTTP/1.0\r\n\r\n' | socat -t 1 - TCP:127.0.0.1:8405,connect-timeout=1 2>/dev/null | grep -q '^HTTP/1[.][01] 200'
