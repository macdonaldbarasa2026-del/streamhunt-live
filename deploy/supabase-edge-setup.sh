#!/usr/bin/env bash
# Wire the edge worker to Supabase and deploy it.
# Reads credentials from ./.env (gitignored). Never prints secret values.
# The schema itself is applied via supabase/schema.sql (MCP or SQL editor).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="$ROOT/.env"

if [ ! -f "$ENV_FILE" ]; then
  echo "Missing $ENV_FILE — needs SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_WRITE_TOKEN" >&2
  exit 1
fi
set -a
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

for key in SUPABASE_URL SUPABASE_ANON_KEY SUPABASE_WRITE_TOKEN; do
  if [ -z "$(printenv "$key" || true)" ]; then echo "Missing $key in .env" >&2; exit 1; fi
done

echo "[1/2] Setting Wrangler secret + real Supabase URL ..."
(cd "$ROOT/edge" && printf '%s' "$SUPABASE_ANON_KEY" | wrangler secret put SUPABASE_ANON_KEY --name streamhunt-edge)
node -e '
const fs=require("fs");
const p=process.argv[1], url=process.argv[2];
let s=fs.readFileSync(p,"utf8");
s=s.replace(/SUPABASE_URL = "[^"]*"/, `SUPABASE_URL = "${url}"`);
fs.writeFileSync(p,s);
' "$ROOT/edge/wrangler.toml" "$SUPABASE_URL"
echo "      edge configured"

echo "[2/2] Deploying streamhunt-edge ..."
(cd "$ROOT/edge" && wrangler deploy "$ROOT/edge/src/worker.js" --name streamhunt-edge)
echo "Done. Verify /api/v1/edge/status on the deployed worker."
