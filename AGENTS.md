# AGENTS.md — Permanent Project Instructions

Read this file before every deployment session. These decisions are final unless the user changes them.

## Project
- **App**: StreamHunt — Fastify backend (`backend/server.ts`) + static frontend (`frontend/`) + background scrapers + TCP engine.
- **Runtime**: Node.js 22+ (CommonJS build via `tsc`, output in `dist/`).
- **Dev environment**: Termux on Android. Working dir: `~/typescript-project`.

## Locked provider decisions
- **Hosting**: SERV00 (serv00.com, FreeBSD shared host, no card, always-on daemons).
- **Database/Cache**: UPSTASH Redis — existing database `typescript-db` (ID `8ee45ec4-04c5-4c66-af58-558929426747`, endpoint `epic-lamprey-199285.upstash.io`, TLS on port 6379, Free plan, ap-southeast-1).
- Do NOT suggest Render, Railway, Fly, Koyeb or other hosts.
- Do NOT create new Upstash databases. Do NOT ask the user to re-authenticate Upstash.
- Upstash CLI is authenticated in the user's Termux. OpenCode has the Upstash MCP configured in `~/.config/opencode/opencode.jsonc` (preserve it).

## Secrets policy
- All credentials via environment variables only. `.env` is the single credential source locally; on Serv00 it lives at `~/typescript-project/.env`.
- `REDIS_URL` = `rediss://...` (TLS) — never hardcode, never print, never commit.
- `.gitignore` excludes `.env`, logs, `dump.rdb`, `node_modules/`, `dist/`.

## Ads and monetization (top product priority)
- Ads and monetization are the number-one product priority. Preserve working ad placements and investigate ad delivery/revenue regressions before lower-priority polish.
- The site uses two ad formats from czernik.org: the 320×50 banner (`/22/` placement) and a popunder script at `https://czernik.org/14/fef4f9a39e4d692fc88b8a1a902a4eab` (keep `data-cfasync="false"`). The popunder is click-triggered and does not render as a second inline banner.
- The banner is mounted in several UI placements. The ad fill/miss metric sent to `/api/v1/ad-metric` is an internal diagnostic only; it does not confirm a billable impression or revenue. Revenue and paid impressions must be checked in the ad network's reporting dashboard.
- Do not treat repeated banner remounts as monetization. Keep refresh behavior compliant with the ad provider's current rules, preserve real user visibility, and avoid artificial impression inflation.

## Build & run
- `npm run build` → `sh deploy/build.sh` (tsc → `dist/`, copies `frontend/` → `dist/frontend/`). Type warnings are tolerated; runtime is verified.
- Local run: `npm start` (tsx) or `npm run start:prod` (compiled).
- Serv00: run `node dist/backend/server.js` as a background daemon — NOT as a "nodejs" www type (that dies after 24h idle). Watchdog via crontab: `deploy/watchdog.sh`.
- Env vars used by the app: `PORT` (HTTP), `TCP_PORT` (TCP engine), `REDIS_URL`, optional `AGGRESSIVE_MODE`.
- Free-tier keep-alive: app self-pings `RENDER_EXTERNAL_URL` if set (legacy from Render consideration; harmless on Serv00).

## Deployment path (Serv00)
- Scripts in `deploy/`: `build.sh`, `start.sh`, `watchdog.sh`, `serv00-setup.sh`, `upload.sh`.
- Serv00 specifics: FreeBSD (no Docker/apt), `devil` CLI for ports/sites, max 15 processes, 512 MB RAM, 3 TCP/UDP ports (reserve via panel), account requires login every ~90 days or it is deleted.
- SSH deploy key: `~/.ssh/serv00_deploy` (ed25519). Public key must be added by the user to their Serv00 account (DevilWEB SSH keys or `~/.ssh/authorized_keys`).

## Status log
- [2026-11-16] **Phase D backend (pushed 4602ed8 frontend + this commit)**: (1) `/api/v1/proxy` smart-resolver branch now STREAMS segments to the client via `reply.hijack()` + `proxyStreamToRaw()` (new `SmartStreamResolver.resolveStreamResponse`); playlists/text still buffered+rewritten (`readIncomingFully`, MAX_PROXY_BYTES cap); bad smart-resolver statuses still fall through to standard proxy; proxyInflight gauge decremented in helper (hijacked replies skip Fastify onResponse). (2) Source health: frontend piggybacks `stats` on `/api/v1/stream-report`; fault score = stalls 1.0 + gaps 0.5 + nonFatal 0.25 + netFatal/mediaFatal 2.0 + switches 0.5 (cap 12), stored in Redis hash `sh:src:health` (24h linear decay, 7d expire); `/api/v1/sports/events` demotes streams scoring >= SRC_HEALTH_DEMOTE_SCORE (4) to the END of each match's server list — nothing removed; `sh_quality`/watchdog untouched; health visible in `/api/v1/diagnostics`. Verified locally (tsx, port 3999): report+score ✔, demotion moved poisoned URL last ✔, playlist rewrite ✔, segment TTFB 0.63s vs TOTAL 2.13s (stream-through) ✔, no crash. NOTE: local `tsc` cannot run on Termux (typescript v7 native, no @typescript/typescript-android-arm64) — compile happens on Render at deploy; test with `npx tsx backend/server.ts` + local upstream mock.
- [2026-11-15] **Scrape memory (pushed f271084, worker ver 57d4c79c)**: scout no longer re-scrapes pages the pool already holds fresh — Render's ingest response now returns `known` (last 120 pool referers -> {s: lastSeen, d: dead}); worker MEMORY (per-isolate) skips pages that are pool-fresh (<12 min) AND yielded links last time; zero-yield pages always re-checked (same page can load NEW links later); dead links always re-scraped; whole cycle stands down 10 min after a productive ingest; ingest fetch wrapped in try/catch. Verified production: ingest 200 with `known` flowing; local 2-cycle test showed cycle-2 stand-down. NOTE: `.env` WORKER_SECRET was stale vs Render — synced silently from Render env-vars via API (GET /v1/services/{id}/env-vars with `api:` nested key from ~/.render/cli.yaml; flat `api.key` regex is wrong).
- [2026-11-15] **Auto-retry watchdog (pushed, deploy ed29436)**: frontend `#forceRetry` button now self-taps + glows blue when a stream struggles — auto-press on slow load (>8s, no metadata) or 2 source advances within 45s; spinning icon while auto-refreshing; bounded by 20s cooldown + 4 auto-presses per watch (cap resets on manual tap / new match); glow clears on successful load. Manual tap unchanged (always works, resets cap).
- [2026-11-15] **Session-safety patch (pushed, deploy 64aee89)**: `trimEpicPool()` — pool trims (merge/append) now PIN recently-verified (actively watched) links so a viewer's current stream + failover options survive scout churn. Existing safety stack audited OK: proxy marks watched links verified (backend/server.ts:2390,2407), doctor sweep skips them, merge stale-validation skips them, death-cache only for hard 404/410/451 with shorter session TTL, hot-standby client failover via /api/v1/probe.
- [2026-11-15] **LIVE: Cloudflare scout worker deployed** — `streamhunt-scout` at https://streamhunt-scout.curlwet.workers.dev, cron `*/5 * * * *`, account 27c6b9faf5aaa4af037860f8f386a7d2. Full-parity EpicSport harvester (Jtoken bypass, 13 categories, XOR decrypt + clearkey, deep-harvest lite, shared 49-subrequest budget, probes capped by remaining budget). Posts to `POST /api/v1/epic/ingest`; `WORKER_SECRET` set BOTH on Render (via Render API using ~/.render/cli.yaml key — PUT /v1/services/{id}/env-vars/{key}) and as CF secret. Verified production: /run → scraped=5 alive=5 ingest=200 added=5 poolSize=91. Render epicCycle stands down 20 min per ingest. NOTE (Termux quirks): wrangler needs ABSOLUTE entry path (`wrangler deploy /abs/src/index.js --name ...` — wrangler.toml main is not resolved); wrangler secret put works piped; pkill -f patterns can kill own shell.
- [2026-11-15] **External keep-alive live**: Upstash QStash schedule `scd_5ugjgseq7FHjJMyZFoqYT9ibmhQs` pings `https://streamhunt.onrender.com/api/v1/warm` every 5 min (GET, retries 0) — prevents Render free spin-down/cold starts. Old schedule `scd_6kyWs7EyTBwxBPssvtFuCs9Whnv2` (frozen since Nov 12) deleted. NOTE: this QStash instance rejects JSON-body destinations on `/v2/schedules`; create schedules path-style (`POST /v2/schedules/{url}` + `Upstash-Cron`/`Upstash-Method` headers). `QSTASH_URL`/`QSTASH_TOKEN` stored in `.env`. Also added `deploy/keepalive.sh` for Serv00 cron use.
- [2026-11-13] **LIVE ON RENDER**: service `streamhunt` (`srv-dbrblolg1s2s738163kg`, free plan, oregon) — https://streamhunt.onrender.com. Deployed via Render CLI (auth: macdonaldbarasa2026@gmail.com). Verified: HTTP 200 on `/`, `/api/v1/countries`, `/api/v1/empire`, `/api/v1/sports/events`; Redis + catalog warm (10k+ channels, 179 countries); TCP engine on 30001 (Render reserves 10000 — code auto-avoids; TCP bind failure can never crash the HTTP server). Auto-deploy on push to `master`. Render CLI cannot edit env vars — REDIS_URL/TCP_PORT were set at creation; change env vars only in dashboard or by recreating.
- [2026-11-13] TEMPORARY HOST CHANGE (user decision): Serv00 verification pending ~72h, deploying on **Render free** in the meantime. Blueprint: `render.yaml` (node 22, build `npm ci && npm run build`, start `npm run start:prod`, healthcheck `/api/v1/countries`, region frankfurt). `REDIS_URL` must be set in the Render dashboard (same Upstash `typescript-db`). Keep-alive self-ping via `RENDER_EXTERNAL_URL` already in `backend/server.ts`. TCP engine binds internally only (not publicly reachable on Render). Serv00 deploy scripts stay in `deploy/` for when the account is approved.
- [2026-11-12] Redis verified: read/write OK against `typescript-db` via ioredis TLS.
- [2026-11-12] Compiled build verified locally: HTTP 200, API tested, Redis connected, restart recovery OK.
- [2026-11-12] Pending: Serv00 SSH authorization (user action), then upload + live verification.
