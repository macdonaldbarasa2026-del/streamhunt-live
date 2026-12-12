#!/bin/sh
# Upload the project to Serv00 via SSH/SCP.
# Usage: ./deploy/upload.sh <serv00_username> <panel_number>
#   e.g. ./deploy/upload.sh myuser s10   -> myuser@s10.serv00.com
set -e
USER="${1:?username required}"
HOST="${2:?panel required (e.g. s10)}"
TARGET="$USER@$HOST.serv00.com"
REMOTE_DIR="~/typescript-project"

cd "$(dirname "$0")/.."

# build locally first
./deploy/build.sh

tar czf /tmp/deploy-bundle.tgz dist package.json package-lock.json deploy .env
scp /tmp/deploy-bundle.tgz "$TARGET:/tmp/deploy-bundle.tgz"
ssh "$TARGET" "mkdir -p ~/typescript-project && tar xzf /tmp/deploy-bundle.tgz -C ~/typescript-project && rm /tmp/deploy-bundle.tgz && cd ~/typescript-project && chmod +x deploy/*.sh && ./deploy/serv00-setup.sh ${PORT:-3000} ${TCP_PORT:-3001} $USER.serv00.net"
rm /tmp/deploy-bundle.tgz
echo "Deployed to $TARGET"
