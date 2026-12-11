// StreamHunt edge — the FAST path for opened cards.
//
// Freshness model (rewired to Supabase):
//   - The Cloudflare scout writes scraped streams into Supabase Postgres.
//   - Render syncs ESPN fixtures + stream attachments into the same database.
//   - This worker reads Supabase directly on every catalog request, so a card
//     opened now shows data scraped seconds ago — not a 10-minute-old KV copy
//     and not a cold Render origin.
//   - Origin + KV stay as fallback ONLY when Supabase is unavailable/unset or
//     when query filters not covered by the RPCs are requested.
// Everything non-read (player proxy, probe, POSTs, icons, sw.js) passes through to Render.

const ORIGIN = 'https://streamhuntapp-ecmc.onrender.com';
const EDGE_TTL = 180; // fallback KV age before cron/read refresh

const WARM_PATHS = [
  '/api/v1/countries',
  '/api/v1/empire?limit=600',
  '/api/v1/sports/events?limit=80&state=live',
  '/api/v1/sports/events?limit=80&state=upcoming',
  '/api/v1/sports/events?limit=80&state=finished',
  '/api/v1/sports/events?limit=80',
  '/api/v1/sports/events',
];

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
  'Access-Control-Allow-Headers': '*',
};
const jsonHeaders = { 'Content-Type': 'application/json; charset=utf-8', ...CORS };
const freshHeaders = { ...jsonHeaders, 'Cache-Control': 'public, max-age=1' };

function getOrigin(env) {
  return String((env && env.ORIGIN) || ORIGIN).replace(/\/+$/, '');
}

function kvKey(path) {
  return 'p:' + path;
}

async function kvGetJson(env, path) {
  const cached = await env.CACHE.get(kvKey(path), 'json');
  return cached && typeof cached === 'object' && 'body' in cached ? cached : null;
}

async function originFetch(env, path, timeoutMs = 6000) {
  try {
    const opts = {
      cf: { cacheTtl: 0, cacheEverything: false },
      headers: { 'user-agent': 'streamhunt-edge/1.1' },
    };
    if (typeof AbortSignal !== 'undefined' && AbortSignal.timeout) {
      opts.signal = AbortSignal.timeout(timeoutMs);
    }
    const res = await fetch(getOrigin(env) + path, opts);
    const body = await res.text();
    return { ok: res.ok, status: res.status, body };
  } catch (err) {
    return { ok: false, status: 0, body: '' };
  }
}

async function kvPutJson(env, path, body) {
  await env.CACHE.put(kvKey(path), JSON.stringify({ body, ts: Date.now() }));
}

async function refreshIfStale(env, path, force = false, timeoutMs = 6000) {
  const cached = await kvGetJson(env, path);
  if (!force && cached && Date.now() - cached.ts < EDGE_TTL * 1000) return;
  const fresh = await originFetch(env, path, timeoutMs);
  if (fresh.ok && fresh.body) {
    if (!cached || cached.body !== fresh.body) await kvPutJson(env, path, fresh.body);
    else await env.CACHE.put(kvKey(path), JSON.stringify({ body: cached.body, ts: Date.now() }));
  }
}

// ---------------------------------------------------------------------------
// SUPABASE READ PATH — anon key only, PostgREST RPCs from supabase/schema.sql
// ---------------------------------------------------------------------------
function sbConfig(env) {
  const url = String(env.SUPABASE_URL || '').replace(/\/+$/, '');
  const key = String(env.SUPABASE_ANON_KEY || env.SUPABASE_SERVICE_ROLE_KEY || '');
  if (!url || !key || url.includes('YOUR_PROJECT')) return null;
  return { url, key };
}

async function sbRpc(env, fn, args) {
  const cfg = sbConfig(env);
  if (!cfg) return null;
  try {
    const res = await fetch(`${cfg.url}/rest/v1/rpc/${fn}`, {
      method: 'POST',
      headers: {
        apikey: cfg.key,
        Authorization: `Bearer ${cfg.key}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(args || {}),
      signal: AbortSignal.timeout(3000),
    });
    if (!res.ok) {
      console.warn(`[EDGE] Supabase ${fn} -> ${res.status}`);
      return null;
    }
    return await res.json();
  } catch (err) {
    console.warn(`[EDGE] Supabase ${fn} failed: ${err && err.message}`);
    return null;
  }
}

function numeric(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

// "Somebody opened the app": ask the origin to refresh Supabase, but keep the
// current feed read off that network round trip. Coalesce concurrent nudges
// and cap them to one per isolate every five seconds to avoid warm-request noise.
async function nudgeOrigin(env) {
  try {
    await fetch(getOrigin(env) + '/api/v1/warm', {
      headers: { 'user-agent': 'streamhunt-edge-open/1.1' },
      signal: AbortSignal.timeout(1500),
    });
  } catch (err) {
    // Cold origin is fine — Supabase still has the last successful sync.
  }
}

let lastOriginNudgeAt = 0;
let originNudgeInFlight = null;
function scheduleOriginNudge(env, ctx) {
  if (originNudgeInFlight) {
    ctx.waitUntil(originNudgeInFlight);
    return;
  }
  const now = Date.now();
  if (now - lastOriginNudgeAt < 5000) return;
  lastOriginNudgeAt = now;
  originNudgeInFlight = nudgeOrigin(env).finally(() => {
    originNudgeInFlight = null;
  });
  ctx.waitUntil(originNudgeInFlight);
}

function extractMissingLive(rows) {
  if (!Array.isArray(rows)) return [];
  const out = [];
  for (const r of rows) {
    if (!r || r.state !== 'in') continue;
    if (Array.isArray(r.streams) && r.streams.length > 0) continue;
    out.push({
      id: r.id || '',
      name: r.name || '',
      shortName: r.shortName || '',
      sport: r.sport || '',
      league: r.league || '',
      leagueSlug: r.leagueSlug || '',
      home: (r.homeTeam && r.homeTeam.name) || '',
      away: (r.awayTeam && r.awayTeam.name) || '',
      broadcasts: Array.isArray(r.broadcasts) ? r.broadcasts : [],
      status: r.status || '',
      startTime: r.startTime || '',
    });
    if (out.length >= 20) break;
  }
  return out;
}

// Debounced scout nudge: when someone opens the app and the scout hasn't run
// in the last 45s (or 20s when live matches have no streams), trigger a fresh
// scrape in the background and pass any live matches missing streams.
function nudgeScout(env, ctx, missingLive = []) {
  const scoutUrls = [...new Set([
    String(env.SCOUT_URL || '').trim(),
    String(env.FOOTBALL_SCOUT_URL || '').trim(),
  ].filter(Boolean))];
  const secret = String(env.SCOUT_SECRET || env.WORKER_SECRET || '');
  if (!scoutUrls.length || !secret || !ctx) return;
  const hasMissing = Array.isArray(missingLive) && missingLive.length > 0;
  ctx.waitUntil(Promise.allSettled(scoutUrls.map(async (scoutUrl, index) => {
    const source = index === 0 ? 'scout' : 'football';
    const key = `scraper:${source}:launch_ts`;
    const now = Date.now();
    try {
      const last = Number(await env.CACHE.get(key)) || 0;
      const cooldown = hasMissing ? 20_000 : 45_000;
      if (now - last < cooldown) return;
      await env.CACHE.put(key, String(now));
      const response = await fetch(scoutUrl, {
        method: 'POST',
        headers: {
          'x-worker-secret': secret,
          'content-type': 'application/json',
          'user-agent': 'streamhunt-edge-nudge/1.3',
        },
        body: JSON.stringify({
          reason: hasMissing ? 'missing_live' : 'app_launch',
          source: 'edge',
          count: missingLive.length,
          missing: missingLive,
        }),
        signal: AbortSignal.timeout(25000),
      });
      if (!response.ok) {
        console.warn(`[EDGE] ${source} scraper nudge returned ${response.status}`);
      }
    } catch (err) {
      // Each scraper is independent; a failed nudge must not block other workers or app reads.
      console.warn(`[EDGE] ${source} scraper nudge failed: ${err && err.message}`);
    }
  })));
}

function emptyFeedResponse() {
  return new Response(JSON.stringify({
    status: 'success',
    timestamp: new Date().toISOString(),
    source: 'supabase-empty',
    count: 0,
    data: [],
  }), {
    status: 200,
    headers: { ...freshHeaders, 'x-sh-edge': 'supabase-empty' },
  });
}

function filterEmpireRows(rows, url) {
  const cat = (url.searchParams.get('category') || '').trim().toUpperCase();
  const q = (url.searchParams.get('q') || '').trim().toLowerCase();
  let out = rows;
  if (cat && cat !== 'ALL' && cat !== 'LIVE') {
    out = out.filter((r) => String(r && r.category || '').toUpperCase() === cat);
  }
  if (q) {
    out = out.filter((r) => `${r && r.title || ''} ${r && r.description || ''}`.toLowerCase().includes(q));
  }
  return out;
}

function snapshotResponse(payload, limit, filterUrl = null) {
  if (Array.isArray(payload)) {
    const filtered = filterUrl ? filterEmpireRows(payload, filterUrl) : payload;
    if (filterUrl && filtered.length === 0) return null;
    const data = limit ? filtered.slice(0, limit) : filtered;
    return new Response(JSON.stringify({
      status: 'success',
      timestamp: new Date().toISOString(),
      source: 'supabase',
      count: data.length,
      data,
    }), {
      status: 200,
      headers: { ...freshHeaders, 'x-sh-edge': 'supabase' },
    });
  }
  if (payload && typeof payload === 'object') {
    const raw = Array.isArray(payload.data) ? (filterUrl ? filterEmpireRows(payload.data, filterUrl) : payload.data) : payload.data;
    if (filterUrl && Array.isArray(raw) && raw.length === 0) return null;
    const data = Array.isArray(raw) && limit ? raw.slice(0, limit) : raw;
    const body = Array.isArray(data)
      ? { ...payload, source: payload.source || 'supabase', count: data.length, data }
      : payload;
    return new Response(JSON.stringify(body), {
      status: 200,
      headers: { ...freshHeaders, 'x-sh-edge': 'supabase' },
    });
  }
  return null;
}

function hasUnsupportedEventFilters(url) {
  return Boolean(
    url.searchParams.get('q') ||
    url.searchParams.get('league') ||
    url.searchParams.get('date') ||
    url.searchParams.get('network') ||
    url.searchParams.get('broadcaster')
  );
}

function hasUnsupportedEmpireFilters(url) {
  const country = (url.searchParams.get('country') || '').trim().toLowerCase();
  const epic = (url.searchParams.get('epic') || '').trim().toLowerCase();
  return Boolean(
    (country && country !== 'all') ||
    epic === 'live' ||
    epic === 'off'
  );
}

// Returns a Response when Supabase has fresh data, otherwise null.
async function supabaseResponse(url, env, ctx) {
  const feedMax = numeric(env.FEED_MAX_AGE_SECONDS, 600);
  const snapMax = numeric(env.SNAPSHOT_MAX_AGE_SECONDS, 600);

  if (url.pathname === '/api/v1/sports/events') {
    if (hasUnsupportedEventFilters(url)) return null;
    scheduleOriginNudge(env, ctx);
    const rows = await sbRpc(env, 'get_feed', {
      p_max_age_seconds: feedMax,
      p_state: url.searchParams.get('state') || null,
      p_sport: url.searchParams.get('sport') || null,
      p_limit: Math.min(200, numeric(url.searchParams.get('limit'), 80)),
    });
    if (!Array.isArray(rows)) return null;
    if (rows.length === 0) return emptyFeedResponse();
    const missingLive = extractMissingLive(rows);
    if (missingLive.length > 0) nudgeScout(env, ctx, missingLive);
    return new Response(JSON.stringify({
      status: 'success',
      timestamp: new Date().toISOString(),
      source: 'supabase',
      count: rows.length,
      data: rows,
    }), {
      status: 200,
      headers: {
        ...freshHeaders,
        'x-sh-edge': 'supabase',
        'x-sh-missing-live': String(missingLive.length),
      },
    });
  }

  if (url.pathname === '/api/v1/empire') {
    if (hasUnsupportedEmpireFilters(url)) return null;
    const payload = await sbRpc(env, 'get_snapshot', { p_kind: 'empire', p_max_age_seconds: snapMax });
    if (!payload) return null;
    const limit = url.searchParams.get('limit') ? Math.min(1000, numeric(url.searchParams.get('limit'), 600)) : 0;
    return snapshotResponse(payload, limit, url);
  }

  if (url.pathname === '/api/v1/countries') {
    const payload = await sbRpc(env, 'get_snapshot', { p_kind: 'countries', p_max_age_seconds: snapMax });
    if (!payload) return null;
    return snapshotResponse(payload, 0);
  }
  return null;
}

async function serveApi(path, url, env, ctx) {
  // Supabase first: this is the "scraped seconds ago" path.
  const configured = Boolean(sbConfig(env));
  if (configured) {
    const fresh = await supabaseResponse(url, env, ctx);
    if (fresh) {
      if (url.pathname === '/api/v1/sports/events' || url.pathname === '/api/v1/empire') {
        nudgeScout(env, ctx);
      }
      return fresh;
    }
    // Configured but no fresh rows yet / all rows stale: serve an honest
    // empty feed for unfiltered sports/events rather than stale matches.
    if (url.pathname === '/api/v1/sports/events' && !hasUnsupportedEventFilters(url)) {
      nudgeScout(env, ctx);
      ctx.waitUntil(refreshIfStale(env, path));
      return emptyFeedResponse();
    }
  }
  if (url.pathname === '/api/v1/sports/events' || url.pathname === '/api/v1/empire') {
    nudgeScout(env, ctx);
  }

  // Fallback: live origin first, then KV stale-while-revalidate.
  const freshOrigin = await originFetch(env, path, 10000);
  if (freshOrigin.ok && freshOrigin.body) {
    ctx.waitUntil(kvPutJson(env, path, freshOrigin.body));
    return new Response(freshOrigin.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'origin', 'x-sh-edge-age': '0' },
    });
  }

  const cached = await kvGetJson(env, path);
  if (cached) {
    const ageSec = Math.round((Date.now() - cached.ts) / 1000);
    ctx.waitUntil(refreshIfStale(env, path));
    return new Response(cached.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'kv-fallback', 'x-sh-edge-age': String(ageSec) },
    });
  }

  return new Response(JSON.stringify({ data: [], edge: 'unavailable' }), {
    status: 503,
    headers: { ...jsonHeaders, 'x-sh-edge': 'miss' },
  });
}

async function serveStatic(path, env, ctx) {
  const fresh = await originFetch(env, path, 6000);
  if (fresh.ok && fresh.body) {
    ctx.waitUntil(kvPutJson(env, path, fresh.body));
    return new Response(fresh.body, {
      status: 200,
      headers: { 'x-sh-edge': 'origin', ...CORS, 'content-type': guessType(path) },
    });
  }
  const cached = await kvGetJson(env, path);
  if (cached) {
    return new Response(cached.body, {
      status: 200,
      headers: { 'x-sh-edge': 'kv', ...CORS, 'content-type': guessType(path) },
    });
  }
  return new Response('origin down and edge cache empty', { status: 502, headers: { ...CORS, 'x-sh-edge': 'miss' } });
}

function guessType(path) {
  if (path.endsWith('.html') || path === '/') return 'text/html; charset=utf-8';
  if (path.endsWith('.js')) return 'application/javascript; charset=utf-8';
  if (path.endsWith('.css')) return 'text/css; charset=utf-8';
  if (path.endsWith('.webmanifest')) return 'application/manifest+json';
  if (path.endsWith('.png')) return 'image/png';
  if (path.endsWith('.svg')) return 'image/svg+xml';
  return 'application/octet-stream';
}

// Cron: wake origin (which syncs Supabase), refresh fallback KV, and probe Supabase RPC.
async function warm(env) {
  await originFetch(env, '/api/v1/warm', 35000);
  const paths = [...WARM_PATHS, '/', '/vendor/hls.min.js'];
  await Promise.all(paths.map((p) => refreshIfStale(env, p, true, 20000)));
  if (sbConfig(env)) {
    await sbRpc(env, 'get_feed', { p_max_age_seconds: numeric(env.FEED_MAX_AGE_SECONDS, 600), p_limit: 1 });
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname + (url.search || '');

    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    if (request.method === 'GET' || request.method === 'HEAD') {
      let res = null;
      if (url.pathname === '/api/v1/edge/status') {
        res = new Response(JSON.stringify({
          status: 'ok',
          timestamp: new Date().toISOString(),
          supabase: Boolean(sbConfig(env)),
          feedMaxAgeSeconds: numeric(env.FEED_MAX_AGE_SECONDS, 600),
          snapshotMaxAgeSeconds: numeric(env.SNAPSHOT_MAX_AGE_SECONDS, 600),
          origin: getOrigin(env),
        }), { status: 200, headers: freshHeaders });
      } else if (
        url.pathname === '/api/v1/countries' ||
        url.pathname === '/api/v1/empire' ||
        url.pathname === '/api/v1/sports/events'
      ) {
        res = await serveApi(path, url, env, ctx);
      } else if (url.pathname === '/' || url.pathname === '/index.html' || url.pathname === '/vendor/hls.min.js') {
        res = await serveStatic(url.pathname === '/index.html' ? '/' : url.pathname, env, ctx);
      }
      if (res) {
        return request.method === 'HEAD'
          ? new Response(null, { status: res.status, headers: res.headers })
          : res;
      }
    }

    // Everything else (proxy, probe, POSTs, icons, sw.js): forward to origin.
    const init = {
      method: request.method,
      headers: request.headers,
      cf: { cacheTtl: 0, cacheEverything: false },
    };
    if (request.method !== 'GET' && request.method !== 'HEAD') {
      init.body = request.body;
    }
    return fetch(getOrigin(env) + path, init);
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(warm(env));
  },
};
