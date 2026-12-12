#!/bin/sh
# Run ONCE on the Serv00 server after upload:
#   ./deploy/serv00-setup.sh [HTTP_PORT] [TCP_PORT] [DOMAIN]
set -e
HTTP_PORT="${1:-3000}"
TCP_PORT="${2:-3001}"
DOMAIN="${3:-}"
cd "$(dirname "$0")/.."

devil lang set english >/dev/null 2>&1 || true
devil binexec on >/dev/null 2>&1 || true

# reserve ports; fall back to a random port if requested one is taken
if ! devil port add tcp "$HTTP_PORT" streamhunt-http >/dev/null 2>&1; then
  HTTP_PORT="$(devil port add tcp random streamhunt-http 2>/dev/null | grep -oE '[0-9]+' | head -1)"
  echo "HTTP port fell back to: $HTTP_PORT"
fi
if ! devil port add tcp "$TCP_PORT" streamhunt-tcp >/dev/null 2>&1; then
  TCP_PORT="$(devil port add tcp random streamhunt-tcp 2>/dev/null | grep -oE '[0-9]+' | head -1)"
  echo "TCP port fell back to: $TCP_PORT"
fi

# HTTPS entry point: proxy site -> local daemon port
if [ -n "$DOMAIN" ]; then
  devil www add "$DOMAIN" proxy localhost "$HTTP_PORT" || echo "WARN: www add failed; create a Proxy site in DevilWEB pointing to localhost:$HTTP_PORT"
fi

# runtime deps only (dist/ is built locally and uploaded)
npm install --omit=dev --no-audit --no-fund

if [ ! -f .env ]; then
  cat > .env <<EOF
PORT=$HTTP_PORT
TCP_PORT=$TCP_PORT
REDIS_URL=
EOF
  echo "!! .env created but REDIS_URL is empty - edit ~/typescript-project/.env"
fi

chmod +x deploy/*.sh
./deploy/start.sh

# watchdog every 5 minutes
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
( crontab -l 2>/dev/null | grep -v "deploy/watchdog.sh"; echo "*/5 * * * * $APP_DIR/deploy/watchdog.sh" ) | crontab -

echo "--- Setup complete ---"
devil port list 2>/dev/null || true
devil www list 2>/dev/null || true
