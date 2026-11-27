#!/bin/sh
# Keep Render free instance warm: ping it every run (cron every 5 min).
# Prevents 15-min idle spin-down and the ~60s cold start.
# Install on Serv00 via crontab: */5 * * * * $HOME/typescript-project/deploy/keepalive.sh >> $HOME/keepalive.log 2>&1
RENDER_URL="${RENDER_URL:-https://streamhuntapp-ecmc.onrender.com/api/v1/warm}"
HTTP_CODE=$(curl -s -o /dev/null -w '%{http_code}' --max-time 30 "$RENDER_URL")
echo "$(date '+%F %T') keepalive ping -> HTTP $HTTP_CODE"
