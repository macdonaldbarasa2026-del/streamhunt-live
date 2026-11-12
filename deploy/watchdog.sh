#!/bin/sh
# Watchdog: restart the server if it died. Run via crontab every 5 min.
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
if ! pgrep -f "node $APP_DIR/dist/backend/server.js" > /dev/null 2>&1; then
  "$APP_DIR/deploy/start.sh"
fi
