# Extractor Runbook — v1

**Purpose:** deterministically locate the stream chain of a live sports relay, capture it, validate it, and produce a spec a coding agent can implement without guessing.
**Scope:** one relay at a time. Never a site list. One run = one hop or one full chain.
**Definition of done:** `validate.js` returns `OK` on a live event, and the spec has zero `UNVERIFIED` fields.

---

## 0. Ground rules

1. **Capture, never describe.** Every field comes from a HAR, a hook log, or a cookie dump. Memory is not a source.
2. **One hop per run.** You do not get to skip hop 2 because hop 3 looks interesting.
3. **Nothing is "working" until a segment 200s.** A manifest URL alone is a guess.
4. **Fingerprint before you count.** Most sites are the same relay. Dedupe by host first or you'll do the same work 15 times.
5. **A capture without timestamps is worthless.** Live chains rotate; you need to know how fast.
6. **Never scrape the portal's HTML for stream data.** Portals are hop 1 only.

---

## 1. Environment

Desktop browser path (default — use this unless the site is app-only):

- Dedicated browser profile per relay. Never share profiles; cookies collide.
- Stealth: `playwright-extra` + `puppeteer-extra-plugin-stealth`, `headless: false` for the first pass (you need to see Cloudflare and solve it by hand once), headless after it's mapped.
- Egress in the target country, residential preferred. Datacenter IPs get empty JSON and 403s on the play API.
- mitmproxy attached with a system CA so you can see the API calls the hook misses.
- Fixed clock awareness: note device time vs UTC. Pre-kickoff emptiness depends on it.

Emulator path (only if the relay is app-only):

- Rooted AOSP image, Magisk + system CA, `apk-mitm` on the APK, Frida for unpinning and native token hooks. Same procedure, different transport.

---

## 2. Sixty-second triage

Before any capture, decide whether the relay is worth it. Kill it if:

- No stream appears at all more than 40 minutes before kickoff **and** it's a known lazy generator → mark `timing` and come back at T-15.
- It requires login with no guest path and no throwaway signup.
- It's a portal wrapping a relay you already mapped → record the parent, skip the work.
- Manifest is WebRTC-only and you have no RTC branch yet → tag `rtc`, park.
- Cloudflare Turnstile that won't clear with stealth and a real solve → park, revisit.

Record the verdict either way. Parked ≠ dead.

---

## 3. Capture procedure

```
node capture.js <parentUrl> <embedUrl> captures/<relay-id>/
```

`capture.js` does all of this in order:

1. Fresh persistent profile, stealth on, HAR recording on.
2. `hooks.js` injected before any page script.
3. Navigate parent page, wait 2.5s → cookies set.
4. Navigate embed with `Referer: parent` in the same context.
5. Three play nudges: `video.play()` muted, `postMessage('play')` into every iframe, 4s apart.
6. Dump `hooks.json`, `cookies.json`, `responses.json`, `urls.txt`.
7. Close context (flushes the HAR).

Then, by hand:

8. If nothing appeared, open the page in the same profile with DevTools open and follow the iframe chain manually. Nested hop → back to step 3 with the new URL.
9. Screenshot every hop.
10. Copy the exact header set of the successful play call from the HAR. Do not paraphrase; copy.

---

## 4. Reading the capture

Classify each hop. This classification *is* the spec's `extract.rule`.

| What you see | Rule | Agent instruction |
|---|---|---|
| Manifest in `hooks.json` | `js_hook` | Hook hls.js `loadSource`, done. |
| Manifest as plain string in HTML | `regex` | Pattern + anchor, no JS needed. |
| iframe in HTML | `iframe_src` | Follow, new hop, capture again. |
| JSON with `url`/`stream`/`src` | `json_path` | Path + required headers + token source. |
| Base64 blob in body or JSON | `base64` | Decode, then re-check. |
| AES/CryptoJS in the player | `js_hook` + `token.derivation` | Hook the decrypt call, capture 3 input/output pairs. |
| No manifest, `rtc: true` | `webrtc` | Route to RTC branch, HLS never appears. |
| 403 despite full headers | `geo` | Egress change, then re-run. |
| Empty JSON, kickoff far out | `timing` | Re-run at T-15. |

If the capture is empty and `rtc: false`, you missed a hop. Go deeper, don't conclude "dead."

---

## 5. Token and signature analysis

Only when hop 3 requires it.

1. Locate the field in the play response or the page's JS.
2. Find the function producing it. `grep` the deobfuscated bundle for the field name.
3. Capture three input/output pairs by logging at the call site.
4. Record algorithm + the pairs in `captures/<relay-id>/tok-*.txt`.
5. Reimplement in Node. Verify all three pairs before moving on.

If the derivation lives in a native `.so`, ship the `.so` and call it via FFI rather than reimplementing. Faster and it survives less churn.

---

## 6. Validation

```
node validate.js "<manifestUrl>" '<headersJson>'
```

All four checks must pass:
1. Manifest status 200
2. Body starts with `#EXTM3U`
3. First segment status 200
4. Segment > 1KB

Anything less is `UNVERIFIED`.

---

## 7. The spec

Fill every field from the capture. Empty fields are `UNVERIFIED` and block the hand-off.

```yaml
id: relay-xx-01
label: "Relay XX"
status: live
geo_required: BR
egress: residential-br
version: 1
updated: 2026-12-16T19:40Z
captures: captures/relay-xx-01/

timing:
  earliest_resolve: T-10min
  manifest_ttl_observed: 45s
  playlist_refresh: 20s
  re_resolve_on_failure: true

hop_1:   { method, url, headers{}, cookies_from, expect{status, body_contains}, extract{rule, output} }
hop_2:   { ... same shape ... }
hop_3_play_api:
  method: GET
  url: "https://api.example/play/{stream_id}"
  headers: { Referer: "{hop_2_url}", Origin: "https://api.example", X-Requested-With: "XMLHttpRequest", User-Agent: "<captured>" }
  cookies_from: hop_1
  token: { source: "json field `s`", derivation: "md5(stream_id+s+ts)", pairs: "captures/relay-xx-01/tok-*.txt", lifetime_observed: 300s }
  expect: { status: 200, json_path: "$.url", non_empty: true }
  extract: { rule: json_path, output: manifest_url }

manifest:
  type: hls
  ip_bound: true
  headers_required_on_segments: { Referer: "{hop_2_url}", User-Agent: "<captured>" }
  proxy_required: true

validation: ["manifest 200", "starts #EXTM3U", "first segment 200", "segment > 1KB"]

failure_map:
  empty_json_200: "check clock, then token; else pre-kickoff"
  403: "re-resolve, then rotate egress, then flag geo"
  html_checking_browser: "cloudflare — fresh context"
  no_manifest_rtc: "rtc branch"
  timeout_30s: "count toward quarantine"

known_changes:
  - "2026-12-16: created from capture"
```

---

## 8. Registry and consistency

**Host fingerprinting.** For every site, record its final relay host. Two sites sharing a host are one relay. This is how 41 sites becomes maybe 8 real targets.

```yaml
relay_id: relay-xx-01
hosts: ["api.example", "cdn.example"]
parents: ["site-a.example", "site-b.example"]
score: 50
state: live
attempts_30d: 0
success_30d: 0
last_success_at: null
failure_reasons: {}
```

**Scoring.** Start 50. Success +5 (cap 100). Failure −8. Three consecutive timeouts → quarantine. Below 25 → quarantine. Hourly probe; two consecutive successes → restore. Below 10 for 14 days → dead. Every score change writes the reason.

**Changelog discipline.** Every edit bumps `version` and adds a dated `known_changes` line. Quarantined relays keep their spec so the next run isn't from scratch.

---

## 9. Live-event operations

- Resolve at `earliest_resolve`, never at browse.
- Pre-warm the context at T-15 so cookies and challenge are done before the manifest exists.
- Refresh the playlist at `playlist_refresh`; on any playlist failure, re-resolve the full chain, not just the manifest.
- Replay `headers_required_on_segments` and the cookie jar on every segment fetch.
- Never expose the source URL to the client; the proxy is the only thing the player sees.
- Abort and switch relay after 2 failed re-resolves. Never leave a spinner.

---

## 10. Hand-off to the coding agent

- One hop per task, in order. Task includes: capture dir, the hop block, its `expect`.
- Agent writes the hop, runs `validate.js`, asserts `expect`, stops.
- Agent may not touch a hop with `UNVERIFIED` fields — it reports and waits.
- Agent may not add headers it didn't see in the capture.
- Acceptance is `validate.js` → `OK` end to end on a live event.

---

## 11. Ops notes

No permission needed and none granted — you're a client, not a partner. Content is already gray, so you inherit gray. Nothing guarantees uptime; your only protection is the fallback chain and the health scores. If you monetize, ads or a subscription, keep the legal exposure on the relay side and keep the doc trail so you can prove where each stream came from.

---

Ship order: environment → triage ten sites → fingerprint and collapse to relays → one full chain end to end → validator → proxy → second relay → scoring → RTC branch.