# Football secondary scraper

GitHub Actions runs this football-only worker every five minutes. Each run invokes one scrape and posts verified football stream links to the website ingest endpoint. The existing Cloudflare workers and their directories are separate and are not changed by this workflow.

## GitHub setup

In the repository, add an Actions secret named `WORKER_SECRET` with the same ingest secret configured on the website backend:

**Settings → Secrets and variables → Actions → New repository secret**

The ingest URL is configured in `.github/workflows/football-scraper.yml`. The workflow also supports a manual run from **Actions → Football secondary scraper → Run workflow**.

A workflow run is limited to four minutes, and concurrency prevents overlapping runs. GitHub schedule times use UTC and may start a few minutes after the requested time.
