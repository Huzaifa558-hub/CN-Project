#!/usr/bin/env bash
set -euo pipefail

GATEWAY_IP="${1:?Usage: setup_client_route.sh <router-ip>}"

# Remove any default route and force all lab traffic (10.10.0.0/16) through the controlled router
ip route del default 2>/dev/null || true
ip route replace 10.10.0.0/16 via "$GATEWAY_IP"

echo "[node] Routed 10.10.0.0/16 via $GATEWAY_IP"
exec sleep infinity