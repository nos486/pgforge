#!/bin/sh
# Patroni callback: on_role_change <action> <role> <scope>.
# Informational only (plan §9.1): the agent reads roles from the Patroni REST API.
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) pgforge on_role_change action=$1 role=$2 scope=$3"
exit 0
