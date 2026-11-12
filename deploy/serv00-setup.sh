#!/bin/sh
# Run ONCE on the Serv00 server after uploading the project.
# Usage: ./deploy/serv00-setup.sh <http_port> <tcp_port>
set -e
HTTP_PORT="${1:-3000}"
TCP_PORT="${2:-3001}"

cd "$(dirname "$0")/.."

# reserve ports with Serv00's devil CLI
devil port add tcp "$HTTP_PORT" || true
devil port add tcp "$TCP_PORT" || true

# install only runtime deps
npm install --omit=dev --no-audit --no-fund

# make env file if missing
if [ ! -f .env ]; then
  cat > .env <<EOF
PORT=$HTTP_PORT
TCP_PORT=$TCP_PORT
REDIS_URL=UPSTASH_URL_HERE
EOF
  echo "!! Edit .env and paste your Upstash rediss:// URL"
fi

chmod +x deploy/*.sh
./deploy/start.sh

# watchdog every 5 minutes via crontab
( crontab -l 2>/dev/null | grep -v "deploy/watchdog.sh" ; echo "*/5 * * * * $HOME/deploy/watchdog.sh" ) | crontab -

echo "Serv00 setup complete. Site: http://$(devil dns list 2>/dev/null | head -2 | tail -1)"
