#!/usr/bin/env bash
# Start two independent Redis instances standing in for the two Redis
# containers of the topology. Each gets its own data directory and port.
#
# Usage: scripts/start_redis_pair.sh [OLD_PORT] [NEW_PORT] [BASE_DIR]
# Defaults: 16379 16380 /tmp/raster-redis
set -euo pipefail

OLD_PORT="${1:-16379}"
NEW_PORT="${2:-16380}"
BASE_DIR="${3:-/tmp/raster-redis}"
REDIS_SERVER="${RASTER_REDIS_SERVER:-$(command -v redis-server || true)}"
if [ -z "${REDIS_SERVER:-}" ]; then
  CANDIDATE="/home/node/local/redis-src/redis-7.4.2/src/redis-server"
  [ -x "$CANDIDATE" ] && REDIS_SERVER="$CANDIDATE"
fi
[ -n "${REDIS_SERVER:-}" ] && [ -x "$REDIS_SERVER" ] || {
  echo "redis-server not found; set RASTER_REDIS_SERVER=/path/to/redis-server" >&2
  exit 1
}
REDIS_CLI="${RASTER_REDIS_CLI:-$(command -v redis-cli || true)}"
if [ -z "${REDIS_CLI:-}" ]; then
  CANDIDATE_CLI="$(dirname "$REDIS_SERVER")/redis-cli"
  [ -x "$CANDIDATE_CLI" ] && REDIS_CLI="$CANDIDATE_CLI"
fi
[ -n "${REDIS_CLI:-}" ] || { echo "redis-cli not found" >&2; exit 1; }

start_one() {
  local name="$1"
  local port="$2"
  local dir="$BASE_DIR/$name"
  mkdir -p "$dir"
  if "$REDIS_SERVER" --port "$port" --bind 127.0.0.1 \
       --daemonize yes --pidfile "$dir/redis.pid" \
       --logfile "$dir/redis.log" --dir "$dir" \
       --save "" --appendonly no; then
    echo "started $name Redis on 127.0.0.1:$port (dir=$dir)"
  else
    echo "failed to start $name on port $port (see $dir/redis.log)" >&2
    exit 1
  fi
  for _ in $(seq 1 50); do
    if "$REDIS_CLI" -p "$port" ping 2>/dev/null | grep -q PONG; then
      echo "  $name PONG"
      return 0
    fi
    sleep 0.1
  done
  echo "  $name did not become ready" >&2
  exit 1
}

start_one old "$OLD_PORT"
start_one new "$NEW_PORT"
echo
echo "OLD_REDIS_URL=redis://127.0.0.1:$OLD_PORT/0"
echo "NEW_REDIS_URL=redis://127.0.0.1:$NEW_PORT/0"
echo "stop with: scripts/stop_redis_pair.sh $BASE_DIR"
