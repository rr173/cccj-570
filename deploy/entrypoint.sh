#!/usr/bin/env bash
# Container entrypoint: ensure a writable config exists on the state volume,
# seeding it from the read-only example shipped via the compose mount.
set -euo pipefail

CONFIG="${RASTER_SERVICE_CONFIG:-/var/lib/raster/config.json}"
SEED="${RASTER_SERVICE_SEED_CONFIG:-/etc/raster-service/config.seed.json}"

mkdir -p "$(dirname "$CONFIG")"
if [ ! -e "$CONFIG" ] && [ -e "$SEED" ]; then
  cp "$SEED" "$CONFIG"
  echo "seeded $CONFIG from $SEED"
fi

cd /app
exec python -m raster_service "$@"
