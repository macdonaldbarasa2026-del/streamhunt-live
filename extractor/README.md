# Extractor Runbook System

**Purpose:** Manually map new relay chains when the automated scout worker needs new sources it can't scrape automatically.

## When to Use This

The scout worker (`worker/src/index.js`) already scrapes 88+ sites automatically every 5 minutes. Use the extractor when:

1. **A new site needs manual mapping** — complex token derivation, WebRTC, or encrypted streams
2. **A site is blocked** — Cloudflare Turnstile, geo-restrictions, or rate limiting
3. **You need to understand a relay** — to add it to the automated scraper with proper headers/tokens
4. **Debugging a dead source** — capture what's actually happening in the browser

## Integration with Scout Worker

Once you map a relay:
1. Add the site to `SPORTS_STREAMING_WEBSITES` in `worker/src/index.js` (line 1157)
2. If it needs custom headers/tokens, add them to the fetch logic
3. The scout will automatically rotate through it every 5 minutes

## Structure

```
extractor/
├── RUNBOOK.md              # Full procedure (copy of the runbook)
├── scripts/
│   ├── hooks.js           # Browser instrumentation (hls.js, dash.js, fetch, XHR, media, WebRTC)
│   ├── capture.js         # Automated capture with stealth + HAR
│   └── validate.js        # Four-check validator (manifest 200, #EXTM3U, segment 200, >1KB)
├── captures/              # One directory per relay capture
│   └── relay-xx-01/
│       ├── capture.har
│       ├── hooks.json
│       ├── cookies.json
│       ├── responses.json
│       ├── urls.txt
│       └── profile/       # Persistent browser profile
├── specs/                 # One YAML spec per relay
│   └── relay-xx-01.yaml
└── registry/
    └── registry.yaml      # Host fingerprinting + scoring
```

## Quick Start

### 1. Install dependencies (Termux)
```bash
npm install playwright-extra puppeteer-extra-plugin-stealth
npx playwright install chromium
```

### 2. Capture a relay
```bash
node extractor/scripts/capture.js \
  "https://parent-site.example" \
  "https://embed-url.example" \
  extractor/captures/relay-xx-01/
```

### 3. Validate a manifest
```bash
node extractor/scripts/validate.js \
  "https://cdn.example/master.m3u8" \
  '{"Referer":"https://embed-url.example","User-Agent":"Mozilla/5.0..."}'
```

### 4. Fill the spec
Copy the template from `RUNBOOK.md` section 7, fill every field from the capture, and save to `specs/relay-xx-01.yaml`.

### 5. Add to scout worker
Edit `worker/src/index.js` line 1157, add to `SPORTS_STREAMING_WEBSITES`:
```javascript
{ name:'NewSite', url:'https://newsite.com/', sports:['Football'], region:'int' },
```

If it needs custom headers, add them to the fetch logic in `fetchDocument()`.

## Workflow

1. **Triage** (60 seconds) — decide if the relay is worth it
2. **Capture** — run `capture.js` with parent + embed URLs
3. **Read** — classify each hop from the capture
4. **Token analysis** — only if hop 3 requires it
5. **Validate** — run `validate.js` until all four checks pass
6. **Spec** — fill every field, zero `UNVERIFIED` fields
7. **Integrate** — add to `SPORTS_STREAMING_WEBSITES` in scout worker

## Rules

- One hop per run
- Capture, never describe
- Nothing is "working" until a segment 200s
- Fingerprint before you count
- A capture without timestamps is worthless
- Never scrape the portal's HTML for stream data