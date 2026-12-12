# Scout Worker v4.1 — Deployment Checklist

## ✅ Pre-Deployment

- [x] Code changes complete (1875 lines, +84 lines)
- [x] All new functions exported
- [x] Version updated to v4.1
- [x] UPGRADES.md documentation created

## 🚀 Deploy Steps

### 1. Deploy the upgraded scout worker
```bash
cd /data/data/com.termux/files/home/streamhunt/streamhunt-live/worker
wrangler deploy src/index.js --name streamhunt-scout
```

### 2. (Optional) Enable QStash durable ingest
If you want reliable ingest with retries:
```bash
# Set the QStash token (get it from Upstash console)
wrangler secret put QSTASH_TOKEN

# Verify it's set
wrangler secret list
```

**Note:** If QSTASH_TOKEN is not set, the worker will fall back to direct POST (current behavior).

### 3. (Optional) Enable webhook notifications
If you want Render to receive scrape notifications:
```bash
# Set the webhook URL (your Render backend endpoint)
wrangler secret put RENDER_WEBHOOK_URL
# Example: https://streamhuntapp-ecmc.onrender.com/api/v1/webhook
```

**Note:** If RENDER_WEBHOOK_URL is not set, notifications are skipped (no error).

## 📊 Verify Deployment

### Check worker status
```bash
curl https://streamhunt-scout.curlwet.workers.dev/run \
  -H "x-worker-secret: YOUR_SECRET"
```

Expected output:
```
scraped=N alive=N ingest=200 {...} src=primary+epic+secondary notified=1
```

### Check logs
```bash
wrangler tail streamhunt-scout
```

Look for:
- `[SCOUT] scraped=N alive=N ingest=200` — successful cycle
- `queued for Render delivery` — QStash is working (if configured)
- `notified=1` — webhook fired (if configured)

## 🎯 What Changed

### Sources (11 → 24)
The scout now rotates through 24 secondary sites instead of 11:
- **New:** StreamEast, Sportsurge, MethStreams, Crackstreams, WeakSpell
- **New:** SportsBay, FootyBite, HesGoal, YourSport, Stream2Watch
- **New:** Bosscast, 12thPlayer, FirstRow, StreamHD

### Reliability
- **QStash ingest:** 5 automatic retries if Render is down
- **Flow control:** Prevents ingest overload (parallelism=1)
- **Webhook:** Real-time notifications to Render backend

### Match Detection
- **+8 cup competitions:** Copa del Rey, FA Cup, DFB Pokal, etc.
- **+50 teams:** Celtic, Rangers, Benfica, Porto, Galatasaray, etc.
- **Better isLive():** Detects aet/pen as finished
- **Stale filtering:** kickoffFrom() + staleMatch() filter old matches
- **STOP_TOKENS:** Better match attribution

## 🔍 Testing

### Test 1: Verify new sources are being used
```bash
# Trigger a manual run
curl https://streamhunt-scout.curlwet.workers.dev/run?force=1 \
  -H "x-worker-secret: YOUR_SECRET"

# Check logs for source names
wrangler tail streamhunt-scout | grep -E "StreamEast|Sportsurge|MethStreams"
```

### Test 2: Verify QStash (if configured)
```bash
# Check Upstash console for queued messages
# Or check logs for "queued for Render delivery"
wrangler tail streamhunt-scout | grep "queued"
```

### Test 3: Verify webhook (if configured)
```bash
# Check Render backend logs for webhook POST
# Or check logs for "notified=1"
wrangler tail streamhunt-scout | grep "notified"
```

## 📈 Expected Improvements

1. **More matches discovered** — 24 sources vs 11 = 2x coverage
2. **Fewer missed ingests** — QStash retries if Render is cold
3. **Better match attribution** — More teams/leagues recognized
4. **Cleaner data** — Stale matches filtered out
5. **Real-time monitoring** — Webhook notifications to backend

## 🐛 Troubleshooting

### Worker fails to deploy
```bash
# Check syntax
node --check src/index.js

# Check wrangler version
wrangler --version

# Try with verbose logging
wrangler deploy src/index.js --name streamhunt-scout --log-level debug
```

### QStash not working
```bash
# Verify token is set
wrangler secret list | grep QSTASH

# Check token value (should not be empty)
wrangler secret get QSTASH_TOKEN

# Verify QSTASH_URL is correct (default: https://qstash.upstash.io)
# Set if needed:
wrangler secret put QSTASH_URL
```

### Webhook not firing
```bash
# Verify URL is set
wrangler secret list | grep RENDER_WEBHOOK

# Check URL is accessible
curl -X POST https://your-render-url.com/api/v1/webhook \
  -H "Content-Type: application/json" \
  -d '{"test":true}'
```

## 📚 Files

- `src/index.js` — Main worker code (1875 lines)
- `UPGRADES.md` — Detailed changelog
- `wrangler.toml` — Worker configuration (unchanged)

## 🎉 You're Done!

The scout worker is now v4.1 with football worker parity. It has:
- ✅ 2x more sources
- ✅ Durable ingest with retries
- ✅ Better match detection
- ✅ Webhook notifications

Deploy it and watch the logs — you should see more matches discovered and fewer failed ingests!
