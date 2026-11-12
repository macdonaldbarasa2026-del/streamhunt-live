#!/bin/sh
# Start the server as a background daemon (works on Serv00/any host)
set -a
[ -f "$(dirname "$0")/../.env" ] && . "$(dirname "$0")/../.env"
set +a
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
LOG="$APP_DIR/server.log"
cd "$APP_DIR"

# stop previous instance
for p in $(pgrep -f "node dist/backend/server.js" 2>/dev/null); do
  [ "$p" != "$$" ] && kill "$p" 2>/dev/null
done
sleep 1

NODE_BIN="$(command -v node || command -v node22 || echo /usr/local/bin/node22)"

nohup "$NODE_BIN" "$APP_DIR/dist/backend/server.js" >> "$LOG" 2>&1 &
echo "Started PID $! (log: $LOG)"
