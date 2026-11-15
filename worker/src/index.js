// StreamHunt Scout — Cloudflare Worker (full-parity EpicSport harvester)
// Scrapes + decrypts EpicSport streams OFF-Render so the free Render instance
// is relieved from the 5-min scrape cycle. Posts verified links to Render's
// /api/v1/epic/ingest which merges them into the epic:pool in Upstash Redis.
//
// Extraction parity with backend/server.ts EpicSportScraper:
//   Jtoken bypass -> category crawl -> play.php deep links -> piped-stream
//   parser -> embedded XOR-payload decrypt (SecureKey123! family) -> embed
//   recursion (depth 2) -> deep-harvest (b64 blob sweep + relative media
//   resolution) -> referer-variant health probes.
//
// Free-plan budget: 50 subrequests/invocation. Every fetch() is counted;
// 1 subrequest is always reserved for the ingest POST.

const GATEWAY = 'https://epicsport.me';
const MIRRORS = ['https://epicsport.live', 'http://ww19.epicsport.me', 'https://epic-sports.live', 'https://vipleague.im'];
const CATEGORY_PATHS = ['', 'football', 'soccer', 'cricket', 'basketball', 'live', 'nfl', 'hockey', 'tennis', 'motorsport', 'boxing', 'rugby', 'mma'];
const UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
const SUBREQUEST_BUDGET = 49; // 50 minus the ingest POST

const isStreamUrl = (url) => {
  const v = url.toLowerCase();
  if (!/^https?:\/\//.test(v)) return false;
  if (/\.(jpg|jpeg|png|gif|css|js|woff2?|ttf|svg)(\?|$)/.test(v)) return false;
  return /\.m3u8(\?|$)|\.mpd(\?|$)|\.mp4(\?|$)/.test(v);
};

const isEmbedUrl = (url) => {
  const v = url.toLowerCase();
  if (!/^https?:\/\//.test(v)) return false;
  if (isStreamUrl(v)) return false;
  if (/\/play\.php\?id=/.test(v)) return true;
  return /\.html?(\?|$)|\.php(\?|$)/.test(v);
};

function base64ToBytes(b64) {
  const bin = atob(b64.replace(/-/g, '+').replace(/_/g, '/').replace(/=+$/, '') + '='.repeat((4 - (b64.replace(/-/g, '+').replace(/_/g, '/').replace(/=+$/, '').length % 4)) % 4));
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

function xorToString(bytes, key) {
  let out = '';
  for (let i = 0; i < bytes.length; i++) out += String.fromCharCode(bytes[i] ^ key.charCodeAt(i % key.length));
  return out;
}

// durbinlive-style players hide manifests in `encrypted = "<base64>"` blobs
// XOR-ed with `decryptionKey` (default SecureKey123!). Payload often carries
// clearkey kid/key for DASH playback.
function decryptEmbedded(html) {
  const empty = { text: '', clearkey: '' };
  try {
    const encrypted = /(?:let|var|const)\s+encrypted\s*=\s*"([^"]{20,})"/.exec(html)?.[1];
    if (!encrypted) return empty;
    const key = /(?:let|var|const)\s+decryptionKey\s*=\s*"([^"]+)"/.exec(html)?.[1] || 'SecureKey123!';
    const decoded = base64ToBytes(encrypted);
    if (decoded.length === 0) return empty;
    const output = xorToString(decoded, key);
    if (!/m3u8|mpd|mp4/i.test(output)) return empty;
    const kid = /(?:const|let|var)\s+kid\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(output)?.[1] || '';
    const ckey = /(?:const|let|var)\s+key\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(output)?.[1] || '';
    return { text: output, clearkey: kid && ckey ? `${kid}:${ckey}` : '' };
  } catch { return empty; }
}

// deep-harvest lite: sweep base64 blobs (24+ chars) and XOR them with every
// plausible key found on the page; resolve relative media URLs. Mirrors the
// spirit of backend/deep-scraper.ts without its full fixpoint engine.
function deepHarvestLite(html, pageUrl) {
  const found = [];
  const push = (url) => { if (isStreamUrl(url)) found.push(url); };
  // Relative media URLs (player2-style: src="live/index.m3u8?s=..")
  const relRe = /['"=\s(]((?:[\w./-])+\/)?([\w.-]+\.(?:m3u8|mpd|mp4)(?:\?[\w.&=-]*)?)['"\s)<>]/gi;
  let m;
  while ((m = relRe.exec(html)) !== null && found.length < 30) {
    try { push(new URL(m[1] ? m[1] + m[2] : m[2], pageUrl).toString()); } catch { /* skip */ }
  }
  // Base64 blobs: try page keys then the SecureKey123! default
  const keys = new Set(['SecureKey123!']);
  for (const km of html.matchAll(/(?:decryptionKey|key|secret)\s*=\s*["']([^"']{4,32})["']/gi)) keys.add(km[1]);
  const b64Re = /["']([A-Za-z0-9+/=_-]{24,})["']/g;
  while ((m = b64Re.exec(html)) !== null && found.length < 60) {
    const blob = m[1];
    if (!/[A-Za-z0-9+/]{20,}/.test(blob)) continue;
    for (const key of keys) {
      try {
        const out = xorToString(base64ToBytes(blob), key);
        if (/m3u8|mpd|mp4/i.test(out)) {
          const kid = /(?:const|let|var)\s+kid\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(out)?.[1] || '';
          const ckey = /(?:const|let|var)\s+key\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(out)?.[1] || '';
          const clearkey = kid && ckey ? `${kid}:${ckey}` : '';
          const urlRe = /https?:\/\/[^\s"'<>|]+\.m3u8(?:\?[^\s"'<>|]*)?/gi;
          let u;
          while ((u = urlRe.exec(out)) !== null && found.length < 60) {
            found.push({ url: u[0], clearkey });
            break; // one manifest per blob is enough
          }
        }
      } catch { /* not base64 — skip */ }
    }
  }
  return found;
}

// Piped-stream parser: https://host/live/index.m3u8?s=..|user-agent=..|referer=..|origin=..
function parsePipedStream(raw, pageUrl) {
  const segments = raw.split('|').map((s) => s.trim());
  const url = segments[0]?.replace(/&amp;/g, '&');
  if (!url || !isStreamUrl(url)) return null;
  let userAgent = '';
  let referer = pageUrl;
  for (const segment of segments.slice(1)) {
    const eq = segment.indexOf('=');
    if (eq < 0) continue;
    const key = segment.slice(0, eq).toLowerCase();
    const value = segment.slice(eq + 1);
    if (key === 'user-agent' && value !== '0') userAgent = value;
    else if (key === 'referer') referer = (value === '0' || value === '1') ? pageUrl : value;
  }
  try { if (referer) referer = new URL(referer, pageUrl).toString(); } catch { referer = pageUrl; }
  return { url, title: 'EpicSport Stream', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent, referer, clearkey: '' };
}

function cleanMatchTitle(raw) {
  let title = String(raw || '').replace(/\s+/g, ' ').trim();
  title = title.replace(/\s*[|·:\-–—]\s*(?:epics?ports?(?:\s*(?:me|live|hd|official))*|watch\s*live|live\s*stream(?:ing)?|stream\d*|hd)\s*[\s|·:\-–—]*(?:live|hd|online)?\s*$/i, '');
  title = title.replace(/^(?:watch|stream)\s*[:\-–—]\s*/i, '').trim();
  return title.slice(0, 120);
}

function extractFromPage(html, pageUrl, depth, out, budget, visited, pending) {
  const pageTitle = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html)?.[1] || '';
  const matchTitle = cleanMatchTitle(pageTitle);
  const grab = (raw, clearkey = '') => {
    const entry = parsePipedStream(raw, pageUrl);
    if (entry) {
      if (matchTitle && entry.title === 'EpicSport Stream') entry.title = matchTitle;
      if (clearkey && !entry.clearkey) entry.clearkey = clearkey;
      if (!out.has(entry.url)) out.set(entry.url, entry);
    }
  };
  const recurse = (embedUrl) => {
    const clean = embedUrl.replace(/&amp;/g, '&');
    if (!visited.has(clean) && out.size < 40 && depth < 2 && budget.trySpend()) {
      visited.add(clean);
      const p = fetchDocument(clean, pageUrl, budget)
        .then((res) => (res && res.status < 300 ? res.text() : null))
        .then((embedHtml) => { if (embedHtml) extractFromPage(embedHtml, clean, depth + 1, out, budget, visited, pending); })
        .catch(() => {});
      pending.push(p);
    }
  };
  const grabOrRecurse = (raw, clearkey = '') => {
    const candidate = raw.replace(/&amp;/g, '&');
    if (isEmbedUrl(candidate)) { recurse(candidate); return; }
    grab(raw, clearkey);
  };
  const scan = (text, clearkey = '') => {
    let m;
    const onclick = /changeIframe\('([^']+)'\)/gi;
    while ((m = onclick.exec(text)) !== null) grabOrRecurse(m[1], clearkey);
    const srcAttr = /(?:data-src|src)\s*=\s*["']([^"']+)["']/gi;
    while ((m = srcAttr.exec(text)) !== null) grabOrRecurse(m[1], clearkey);
    const rawRegex = /https?:\/\/[^\s"'<>|]+\.m3u8(?:\?[^\s"'<>|]*)?/gi;
    while ((m = rawRegex.exec(text)) !== null) grab(m[0], clearkey);
    const dashRegex = /https?:\/\/[^\s"'<>|]+\.mpd(?:\?[^\s"'<>|]*)?/gi;
    while ((m = dashRegex.exec(text)) !== null) grab(m[0], clearkey);
    const mp4Regex = /https?:\/\/[^\s"'<>|]+\.mp4(?:\?[^\s"'<>|]*)?/gi;
    while ((m = mp4Regex.exec(text)) !== null) grab(m[0], clearkey);
  };
  scan(html);
  const decrypted = decryptEmbedded(html);
  if (decrypted.text) {
    scan(decrypted.text, decrypted.clearkey);
    console.log(`[SCOUT] decrypted embed payload from ${new URL(pageUrl).hostname} (clearkey: ${decrypted.clearkey ? 'yes' : 'no'})`);
  }
  for (const found of deepHarvestLite(html + '\n' + decrypted.text, pageUrl)) {
    if (!out.has(found.url)) {
      out.set(found.url, { url: found.url, title: matchTitle || 'EpicSport Stream', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent: '', referer: pageUrl, clearkey: found.clearkey || '' });
    }
  }
  if (depth < 2) {
    const embedRegex = /(?:changeIframe\(|(?:data-src|src)\s*=\s*["'])\s*(https?:\/\/[^"'\s)]+\.(?:html|php)[^"'\s)]*)/gi;
    let m;
    while ((m = embedRegex.exec(html)) !== null) recurse(m[1]);
  }
}

function makeBudget(limit) {
  let used = 0;
  return {
    used: () => used,
    remaining: () => limit - used,
    trySpend: () => (used < limit ? (used++, true) : false)
  };
}

// --- SCRAPE MEMORY (per-isolate, stays warm across 5-min crons) ---
// The ingest response from Render carries the pool's play-page map
// (referer -> { s: lastSeen, d: dead }). Pages whose links are still fresh
// are SKIPPED entirely — the scout only fetches pages that are new, stale
// (links older than FRESH_MS) or dead. That means: no re-scraping finished
// matches while they're still cached, and instant users are served from the
// pool while the scout hunts only what it doesn't know.
const MEMORY = { known: new Map(), pageYield: new Map(), lastIngest: 0, lastAdded: 0 };
const FRESH_MS = 12 * 60 * 1000; // re-check pages just before their pool links go stale

function isKnownFresh(referer) {
  if (!referer) return false;
  // Same page can load NEW links later — only skip pages that both (a) hold
  // fresh pool links and (b) actually yielded links last time. Pages that
  // produced nothing are re-fetched every cycle in case servers appeared.
  if ((MEMORY.pageYield.get(referer) || 0) <= 0) return false;
  const k = MEMORY.known.get(referer);
  if (!k) return false;
  if (k.d) return false; // dead — needs re-scrape
  return k.s && Date.now() - k.s < FRESH_MS;
}

function rememberPool(known) {
  if (!Array.isArray(known)) return;
  const next = new Map();
  for (const k of known) {
    if (k && k.r) next.set(k.r, { s: Number(k.s) || 0, d: Boolean(k.d) });
  }
  MEMORY.known = next;
}

function updateMemoryFromResponse(res) {
  MEMORY.lastIngest = Date.now();
  try { MEMORY.lastAdded = Number(res.added) || 0; } catch { MEMORY.lastAdded = 0; }
  rememberPool(res.known);
}

async function fetchDocument(url, referer, budget, cookieHeader = '') {
  if (!budget.trySpend()) return null;
  const headers = {
    'User-Agent': UA,
    'Accept': 'text/html,application/xhtml+xml,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.9'
  };
  if (cookieHeader) headers['Cookie'] = cookieHeader;
  if (referer) headers['Referer'] = referer;
  const response = await fetch(url, { headers, redirect: 'manual', signal: AbortSignal.timeout(12000) });
  if (!response.ok && response.status !== 301 && response.status !== 302) throw new Error(`HTTP ${response.status}`);
  return response;
}

// Jtoken challenge bypass: GET / -> window.location.replace(js-token URL) +
// sid cookie -> js-token URL -> 302 -> real host. Handles the direct-302
// variant too (load-balancer dependent).
async function authenticate(budget) {
  try {
    const first = await fetchDocument(GATEWAY, '', budget);
    if (!first) return { host: '', cookie: '' };
    const jar = new Map();
    for (const line of first.headers.getSetCookie?.() || []) {
      const [pair] = line.split(';');
      const eq = pair.indexOf('=');
      if (eq > 0) jar.set(pair.slice(0, eq).trim(), pair.slice(eq + 1).trim());
    }
    if (first.status >= 300 && first.status < 400) {
      const location = first.headers.get('location');
      if (location) return { host: new URL(location, GATEWAY).origin, cookie: [...jar.entries()].map(([k, v]) => `${k}=${v}`).join('; ') };
    }
    const gate = await first.text();
    const tokenUrl = /window\.location\.replace\('([^']+)'\)/.exec(gate)?.[1];
    if (tokenUrl) {
      const cookie = [...jar.entries()].map(([k, v]) => `${k}=${v}`).join('; ');
      const second = await fetch(tokenUrl, { headers: { 'User-Agent': UA, 'Referer': GATEWAY + '/', 'Cookie': cookie }, redirect: 'manual', signal: AbortSignal.timeout(12000) });
      for (const line of second.headers.getSetCookie?.() || []) {
        const [pair] = line.split(';');
        const eq = pair.indexOf('=');
        if (eq > 0) jar.set(pair.slice(0, eq).trim(), pair.slice(eq + 1).trim());
      }
      const location = second.headers.get('location');
      if (location) {
        const real = new URL(location, GATEWAY);
        return { host: real.origin, cookie: [...jar.entries()].map(([k, v]) => `${k}=${v}`).join('; ') };
      }
    }
  } catch { /* fall through to mirrors */ }
  return { host: '', cookie: '' };
}

function matchLinks(html, base) {
  const found = new Set();
  const patterns = [
    /location\.href\s*=\s*'((?:play\.php|\/play\.php)[^']+)'/gi,
    /href\s*=\s*"((?:play\.php|\/play\.php)[^"]+)"/gi,
    /"((?:play\.php|\/play\.php)[^"']+)"/gi
  ];
  for (const pattern of patterns) {
    let m;
    while ((m = pattern.exec(html)) !== null) {
      try { found.add(new URL(m[1], base + '/').toString()); } catch { /* skip */ }
    }
  }
  return found;
}

// Health-check: probe each manifest with page/origin/no referer, like Render.
// Budget-aware: stops when fewer than 2 subrequests remain (1 reserved for ingest).
async function probe(entry, budget) {
  let origins = [];
  try { origins = [new URL(entry.url).origin]; } catch { return false; }
  const refererVariants = [...new Set([entry.referer || '', ...origins, ''])];
  for (const referer of refererVariants) {
    if (budget.remaining() < 2) return false;
    try {
      const headers = { 'User-Agent': entry.userAgent || UA, 'Accept': '*/*' };
      if (referer) headers['Referer'] = referer;
      const res = await fetch(entry.url, { headers, redirect: 'follow', signal: AbortSignal.timeout(7000) });
      if (!res.ok) continue;
      const type = (res.headers.get('content-type') || '').toLowerCase();
      if (type.includes('video/') || type.includes('audio/')) return true;
      const head = (await res.text()).slice(0, 800);
      if (/#EXTM3U|#EXT-X|m3u8|\.mpd|<MPD/i.test(head)) return true;
    } catch { continue; }
  }
  return false;
}

async function scrape(env, budget) {
  const results = new Map();
  const pending = [];
  const { host, cookie } = await authenticate(budget);
  const bases = host ? [host] : [];
  bases.push(...MIRRORS);

  outer: for (const base of bases) {
    const targets = new Set();
    for (const category of CATEGORY_PATHS) {
      const pageUrl = category ? `${base}/${category}` : base;
      try {
        const res = await fetchDocument(pageUrl, base, budget, cookie);
        if (!res) break outer;
        if (res.status >= 300) continue;
        const html = await res.text();
        if (!html || html.length < 500) continue;
        for (const link of matchLinks(html, pageUrl)) targets.add(link);
      } catch { continue; }
    }
    if (targets.size === 0) continue;
    // Skip pages whose links the pool already holds fresh — no wasted fetches
    // on matches that are still cached (or already finished and pending prune).
    const todo = [...targets].filter((playUrl) => !isKnownFresh(playUrl));
    const pageList = todo.slice(0, Number(env.MAX_MATCHES) || 12);
    if (pageList.length === 0) {
      console.log('[SCOUT] all match pages already fresh in pool — skipping deep harvest');
      break;
    }
    const visited = new Set();
    for (const playUrl of pageList) {
      const size0 = results.size;
      try {
        const res = await fetchDocument(playUrl, base, budget, cookie);
        if (!res) break outer;
        if (res.status >= 300) continue;
        const html = await res.text();
        extractFromPage(html, playUrl, 0, results, budget, visited, pending);
        // Remember whether this page produced anything — zero-yield pages
        // are always re-checked next cycle (they may load new links later).
        MEMORY.pageYield.set(playUrl, results.size - size0);
      } catch { continue; }
    }
    // Let embed recursion settle (bounded) so its fetches don't leak into probes.
    await Promise.race([Promise.allSettled(pending), new Promise((r) => setTimeout(r, 9000))]);
    if (results.size > 0) break;
  }
  console.log(`[SCOUT] budget used ${budget.used()}/${SUBREQUEST_BUDGET + 1}`);
  return [...results.values()];
}

// One full scout cycle: scrape -> settle -> probe (clearkey-priority) -> ingest.
// One shared subrequest budget across ALL phases (50/invocation on the free
// plan), with 1 always reserved for the ingest POST.
//
// SCRAPE-LESS cadence: when the last ingest added links and they're still
// fresh (<10 min ago), the whole cycle stands down — the pool serves users
// instantly and upstream sites get a breather.
async function runCycle(env) {
  if (MEMORY.lastIngest && MEMORY.lastAdded > 0 && Date.now() - MEMORY.lastIngest < 10 * 60 * 1000) {
    console.log('[SCOUT] pool refreshed recently — standing down this cycle');
    return { scraped: 0, alive: 0, ingest: 0, body: 'stand-down (pool fresh)' };
  }
  const budget = makeBudget(SUBREQUEST_BUDGET);
  const found = await scrape(env, budget);
  const entries = found.slice(0, Number(env.MAX_ENTRIES) || 25);
  // Validate the most valuable ones first (decrypted/clearkey carriers).
  entries.sort((a, b) => (b.clearkey ? 1 : 0) - (a.clearkey ? 1 : 0));
  const alive = [];
  for (const entry of entries) {
    if (alive.length >= (Number(env.MAX_PROBES) || 10)) break;
    if (budget.remaining() < 2) { console.log('[SCOUT] budget exhausted — skipping further probes'); break; }
    if (await probe(entry, budget)) alive.push(entry);
  }
  if (alive.length === 0 && entries.length > 0) alive.push(...entries.slice(0, 5));
  if (alive.length === 0) return { scraped: found.length, alive: 0, ingest: 0, body: 'nothing to ingest' };
  try {
    const res = await fetch(env.RENDER_INGEST_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-worker-secret': env.WORKER_SECRET || '' },
      body: JSON.stringify({ entries: alive }),
      signal: AbortSignal.timeout(15000)
    });
    const body = await res.text();
    let parsed = null;
    try { parsed = JSON.parse(body); } catch { /* plain error body */ }
    if (res.ok && parsed) updateMemoryFromResponse(parsed);
    return { scraped: found.length, alive: alive.length, ingest: res.status, body };
  } catch (e) {
    // Ingest timeout/network failure: memory untouched, next cycle re-scrapes.
    return { scraped: found.length, alive: alive.length, ingest: 0, body: `ingest failed: ${e && e.message}` };
  }
}

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil((async () => {
      try {
        const { scraped, alive, ingest, body } = await runCycle(env);
        console.log(`[SCOUT] scraped=${scraped} alive=${alive} ingest=${ingest} ${body}`);
      } catch (e) {
        console.error('[SCOUT] cycle failed:', e && e.message);
      }
    })());
  },

  // Manual trigger for testing: GET /run (protect with the same secret).
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/run') {
      if (!env.WORKER_SECRET || request.headers.get('x-worker-secret') !== env.WORKER_SECRET) {
        return new Response('Unauthorized', { status: 401 });
      }
      try {
        const { scraped, alive, ingest, body } = await runCycle(env);
        return new Response(`scraped=${scraped} alive=${alive} ingest=${ingest} ${body}`, { headers: { 'Content-Type': 'text/plain' } });
      } catch (e) {
        return new Response(`error: ${e && e.message}`, { status: 500, headers: { 'Content-Type': 'text/plain' } });
      }
    }
    return new Response('streamhunt-scout: only cron + /run', { status: 404 });
  }
};

export { runCycle, scrape, decryptEmbedded, deepHarvestLite, probe };
