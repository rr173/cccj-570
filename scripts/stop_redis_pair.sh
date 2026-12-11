#!/usr/bin/env bash
# Stop the Redis pair started by start_redis_pair.sh.
# Usage: scripts/stop_redis_pair.sh [BASE_DIR]
set -euo pipefail
BASE_DIR="${1:-/tmp/raster-redis}"
for name in old new; do
  pidfile="$BASE_DIR/$name/redis.pid"
  if [ -f "$pidfile" ]; then
    pid="$(cat "$pidfile")"
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then break; fi
      sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    echo "stopped $name (pid $pid)"
  fi
done
echo "done; data remains under $BASE_DIR"
