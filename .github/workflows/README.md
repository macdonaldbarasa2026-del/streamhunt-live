# GitHub Actions Continuous Scrapers

## Overview

You now have **4 suppliers** running in parallel:

1. **Cloudflare Scout** (`streamhunt-scout`) — runs every minute via cron
2. **Cloudflare Football** (`streamhunt-football`) — runs every minute via cron
3. **Cloudflare Edge** (`streamhunt-edge`) — runs every 15 minutes via cron
4. **GitHub Actions Scout** (NEW) — runs every 4 minutes via workflow dispatch

## Why 4 Suppliers?

More suppliers = more scraping power = better match coverage within Cloudflare's 10ms-per-scrape limit.

Each supplier runs independently and sends data to the same Render backend:
```
Render Backend (/api/v1/epic/ingest)
    ↑
    ├── Cloudflare Scout (every 1 min)
    ├── Cloudflare Football (every 1 min)
    ├── Cloudflare Edge (every 15 min, keep-warm)
    └── GitHub Actions Scout (every 4 min, NEW)
```

## GitHub Actions Scout Workflow

**File:** `.github/workflows/scout-continuous.yml`

**Schedule:** Every 4 minutes (continuous loop)

**What it does:**
1. Checks out the repo
2. Runs the scout worker once (same code as Cloudflare scout)
3. Waits 220 seconds (~4 minutes total cycle)
4. Dispatches itself again to continue the loop

**Environment:**
- `RENDER_INGEST_URL`: Your Render backend
- `WORKER_SECRET`: From GitHub repo secrets
- `MAX_MATCHES`: 12
- `MAX_PROBES`: 30
- `MAX_ENTRIES`: 40

## How to Start

### Option 1: Manual start (one-time)
Go to GitHub → Actions → "Scout continuous scraper" → Run workflow

### Option 2: Automatic start (recommended)
The workflow will keep running itself every 4 minutes as long as `keep_running` is true (default).

To stop: Go to Actions → Scout continuous scraper → the workflow will stop after the current cycle.

## Monitoring

### View logs
GitHub → Actions → Scout continuous scraper → Click on a run

Look for:
```
[SCOUT ACTIONS] completed one scrape cycle
```

### Check Render backend
The GitHub Actions scout sends data to the same endpoint as the Cloudflare scouts:
```
POST https://streamhuntapp-ecmc.onrender.com/api/v1/epic/ingest
```

## Differences from Cloudflare Scout

| Feature | Cloudflare Scout | GitHub Actions Scout |
|---------|------------------|----------------------|
| **Schedule** | Every 1 min (cron) | Every 4 min (workflow) |
| **Runtime** | ~10 seconds | ~4 minutes |
| **Budget** | 49 subrequests | 49 subrequests |
| **Sources** | 24 secondary sites | 24 secondary sites |
| **Cost** | Free (Cloudflare) | Free (2000 min/month) |
| **Reliability** | High (Cloudflare infra) | Medium (GitHub Actions) |

## GitHub Actions Free Tier

- **2000 minutes/month** for private repos
- **Unlimited** for public repos
- Each run uses ~4 minutes
- 2000 min / 4 min = **500 runs/month** = ~16 runs/day

**Recommendation:** Keep it running 24/7 if you have a public repo, or run during peak hours if on private repo.

## Stopping the Workflow

### Temporary stop
The workflow will stop automatically after the current cycle if you:
1. Go to Actions → Scout continuous scraper
2. Click "Cancel all" or wait for the current run to finish

### Permanent stop
Disable the workflow:
1. Go to Actions → Scout continuous scraper
2. Click "..." → "Disable workflow"

### Re-enable
Click "..." → "Enable workflow" → Run workflow

## Combining with Football Workflow

You already have `.github/workflows/football-scraper.yml` which runs the football worker every 5 minutes.

**Total GitHub Actions suppliers:**
- Scout continuous (every 4 min)
- Football secondary (every 5 min)

**Total Cloudflare suppliers:**
- streamhunt-scout (every 1 min)
- streamhunt-football (every 1 min)
- streamhunt-edge (every 15 min, keep-warm)

**Grand total: 5 suppliers** (3 Cloudflare + 2 GitHub Actions)

## Troubleshooting

### Workflow not starting
- Check that `WORKER_SECRET` is set in GitHub repo secrets
- Verify the workflow file is in `.github/workflows/`
- Check Actions tab for errors

### Workflow stops unexpectedly
- Check logs for errors
- Verify `keep_running` input is true
- Check GitHub Actions minutes quota

### Data not appearing in Render
- Verify `RENDER_INGEST_URL` is correct
- Check Render backend logs for incoming POST requests
- Verify `WORKER_SECRET` matches between GitHub and Render

## Performance Impact

With 5 suppliers running:
- **Cloudflare scouts:** ~2 scrapes/minute total
- **GitHub Actions scouts:** ~0.25 scrapes/minute total
- **Combined:** ~2.25 scrapes/minute = ~135 scrapes/hour

This gives you much better coverage than Cloudflare alone, especially during peak match times.

## Next Steps

1. **Start the workflow:** GitHub → Actions → Scout continuous scraper → Run workflow
2. **Monitor logs:** Watch for successful cycles
3. **Check Render:** Verify data is flowing
4. **Optional:** Also start the football workflow for even more coverage

---

**You now have a multi-supplier scraping system!** 🚀
