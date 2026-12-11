#!/usr/bin/env bash
# Launch the raster service. The service imports the Zarr v2 source tree that
# lives in this repository (/workspace/zarr) plus the raster_service package.
#
# Environment:
#   RASTER_SERVICE_CONFIG  path to JSON config (default /workspace/raster_service.json)
#   RASTER_SERVICE_HOST    bind host (default 0.0.0.0)
#   RASTER_SERVICE_PORT    bind port (default 8080)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$WORKSPACE"
export PYTHONPATH="$WORKSPACE${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1
exec python3 -m raster_service serve \
  --config "${RASTER_SERVICE_CONFIG:-$WORKSPACE/raster_service.json}" \
  --host "${RASTER_SERVICE_HOST:-0.0.0.0}" \
  --port "${RASTER_SERVICE_PORT:-8080}" "$@"
