#!/usr/bin/env bash
# Launch the paired local-Zarr v2 handoff service.
#
# Env:
#   RASTER_PAIR_CONFIG   path to pair JSON config (required unless flags given)
#   RASTER_PAIR_HOST      bind host (default 127.0.0.1)
#   RASTER_PAIR_PORT      bind port (default 8090)
#
# The config is a flat pair document:
#   {
#     "pair_id": "elev-pair",
#     "source_dir": "/data/pending.zarr",   # 待交接图幅 (existing Zarr v2 array)
#     "target_dir": "/data/official.zarr",  # 正式图幅   (existing Zarr v2 array)
#     "state_dir": "/var/lib/raster-pair",  # durable journal + live copies
#     "host": "127.0.0.1", "port": 8090
#   }
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$WORKSPACE"
# Prefer the repository root (raster_service package + bundled Zarr source).
# A workspace-local .pydeps target, if present, provides third-party deps as a
# fallback for environments without them installed site-wide.
INCOMING_PYTHONPATH="${PYTHONPATH:-}"
PYTHONPATH="$WORKSPACE"
if [ -d "$WORKSPACE/.pydeps" ]; then
  PYTHONPATH="$PYTHONPATH:$WORKSPACE/.pydeps"
fi
if [ -n "$INCOMING_PYTHONPATH" ]; then
  PYTHONPATH="$PYTHONPATH:$INCOMING_PYTHONPATH"
fi
export PYTHONPATH
export PYTHONUNBUFFERED=1
exec python3 -m raster_service pair-serve \
  --config "${RASTER_PAIR_CONFIG:-$WORKSPACE/pair_service.json}" \
  --host "${RASTER_PAIR_HOST:-127.0.0.1}" \
  --port "${RASTER_PAIR_PORT:-8090}" "$@"
