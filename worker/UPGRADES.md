# Scout Worker v4.1 Upgrades

## Summary
Strengthened the main scout worker (`worker/src/index.js`) by porting key features from the football worker to increase scraping power and coverage.

## Changes Made

### 1. **Added 13 New Football Sources** (+13 sources)
Expanded `SPORTS_STREAMING_WEBSITES` from 11 to 24 sources:
- StreamEast (the.st, streameast.xyz, streameast.best)
- Sportsurge (sportsurge.net)
- MethStreams (methstreams.com)
- Crackstreams (crackstreams.biz)
- WeakSpell (weakspell.to)
- SportsBay (sportsbay.org)
- FootyBite (footybite.to, footybite.cc)
- HesGoal (hesgoal.pro, hesgoal.win)
- YourSport (yoursport.se)
- Stream2Watch (stream2watch.is)
- Bosscast (bosscast.net)
- 12thPlayer (12thplayer.com)
- FirstRow (firstrowsports.eu)
- StreamHD (streamhd.eu)

**Impact:** The scout now rotates through 24 secondary sites instead of 11, dramatically increasing match discovery coverage.

### 2. **QStash Durable Ingest** (reliability boost)
Added `enqueueRenderIngest()` function that queues ingest payloads to Upstash QStash with:
- 5 automatic retries if Render is unavailable
- Flow control (parallelism=1) to prevent overload
- Fallback to direct POST if QSTASH_TOKEN not configured

**Impact:** Ingest no longer fails silently when Render is cold or down. Data is durably queued and retried.

### 3. **Expanded LEAGUE_TAGS** (+8 competitions)
Added missing cup competitions:
- Copa del Rey → "Copa Rey"
- Coppa Italia → "Coppa"
- DFB Pokal → "DFB Pokal"
- FA Cup → "FA Cup"
- Carabao Cup / League Cup → "EFL Cup"
- Scottish Cup → "Scot Cup"
- Copa Libertadores → "Libertadores"

**Impact:** Better league detection for cup matches, improving match attribution and filtering.

### 4. **Expanded TEAM_WORDS** (+50+ teams)
Added major European teams that were missing:
- Celtic, Rangers (Scotland)
- Benfica, Porto, Sporting, Braga (Portugal)
- Galatasaray, Fenerbahce, Besiktas (Turkey)
- Olympiacos, Panathinaikos (Greece)
- Anderlecht, Brugge (Belgium)
- Leeds, Southampton, Leicester, Nottingham Forest, Bournemouth, and 20+ more English teams

**Impact:** Improved team recognition for match token attribution, reducing false positives.

### 5. **Enhanced isLive() Detection**
Added `aet` (after extra time) and `pen` (penalties) to the "finished" detection regex:
```javascript
if(/\b(final|finished|ended|postponed|ft|ht|aet|pen)\b/i.test(text)) return false;
```

**Impact:** Matches that ended in extra time or penalties are now correctly marked as finished, not live.

### 6. **Added kickoffFrom() + staleMatch()**
Ported time-based filtering from football worker:
- `kickoffFrom(text)`: Extracts kickoff time from match text (HH:MM format)
- `staleMatch(m)`: Filters out matches older than 3 hours or with past date slugs

**Impact:** Scout can now filter out stale matches, focusing budget on current/upcoming fixtures.

### 7. **Added STOP_TOKENS**
New constant for match token filtering:
```javascript
const STOP_TOKENS = new Set(['the','and','fc','afc','cf','sc','fk','cd','ud','sv','vs','live','stream','hd','tv','sport','sports','channel','match','watch','player','free','link','links','streams','today','now']);
```

**Impact:** Better match attribution by filtering out generic words when matching team tokens.

### 8. **Webhook Notification to Render**
Added `notifyRender()` function that POSTs scrape results to `RENDER_WEBHOOK_URL`:
```javascript
{ event:'scrape', at: Date.now(), scraped: N, alive: N, source: 'primary+epic+secondary' }
```

**Impact:** Render backend gets real-time notifications of successful scrapes, enabling better monitoring and debugging.

## Budget Impact
- **No change** to subrequest budget (still 49 per cycle)
- More sources means better rotation and coverage within the same budget
- QStash reduces wasted ingest attempts (retries happen outside the worker)

## Deployment
To deploy the upgraded scout:
```bash
cd /data/data/com.termux/files/home/streamhunt/streamhunt-live/worker
wrangler deploy src/index.js --name streamhunt-scout
```

Optional: Set QSTASH_TOKEN secret for durable ingest:
```bash
wrangler secret put QSTASH_TOKEN
```

## Files Changed
- `worker/src/index.js`: 1791 → 1875 lines (+84 lines)

## Version
Updated from v4.0 → v4.1
