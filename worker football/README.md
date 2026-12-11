# Football secondary scraper

This football-only GitHub Actions worker scrapes for up to four minutes per run, posts verified links to the Render ingest endpoint, then starts the next run about five minutes after the previous one began. The first run is started from **Actions → Football secondary scraper → Run workflow**. Keep `keep_running` enabled to continue the loop; disable it for a one-time run.

The existing Cloudflare workers and their files are separate and remain unchanged.

## GitHub setup

The repository Actions secret `WORKER_SECRET` must match the website backend's ingest secret. It is stored under **Settings → Secrets and variables → Actions**. The action passes it only to the football worker; it is never written to the repository.

To stop the recurring loop, disable the workflow in GitHub Actions. The workflow uses a repository-scoped Actions token to dispatch its next run.
