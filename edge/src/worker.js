// StreamHunt edge mirror — serves last-known shell + catalog APIs from the
// Cloudflare edge when the Render origin is down (502 switchover windows,
// cold starts, outages). Pairs with the browser service worker, which falls
// back to this worker when the origin is unreachable.
//
// Storage: KV (durable, survives eviction, no egress cost).
// Freshness model:
//   - cron */15: keep-warm floor — refresh shell + default API variants.
//   - on-read stale-while-revalidate: serve KV instantly, refresh in the
//     background if the entry is older than EDGE_TTL seconds.
// Everything the origin serves that is not a cached read (player proxy,
// probe, ad-metric, ...) passes straight through to Render unchanged.

const ORIGIN = 'https://streamhuntapp-ecmc.onrender.com';
const EDGE_TTL = 600; // seconds a KV entry may serve before a read triggers refresh

// Warmed by cron so first-time visitors hit cached data immediately.
const WARM_PATHS = [
  '/api/v1/countries',
  '/api/v1/empire?limit=600',
  '/api/v1/sports/events?limit=80',
];

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
  'Access-Control-Allow-Headers': '*',
};

const jsonHeaders = { 'Content-Type': 'application/json; charset=utf-8', ...CORS };

function kvKey(path) {
  return 'p:' + path;
}

async function kvGetJson(env, path) {
  const cached = await env.CACHE.get(kvKey(path), 'json');
  return cached && typeof cached === 'object' && 'body' in cached ? cached : null;
}

// Fetch a string from the origin; returns { ok, body, status }.
async function originFetch(path) {
  try {
    const res = await fetch(ORIGIN + path, {
      cf: { cacheTtl: 0, cacheEverything: false },
      headers: { 'user-agent': 'streamhunt-edge/1.0' },
    });
    const body = await res.text();
    return { ok: res.ok, status: res.status, body };
  } catch (err) {
    return { ok: false, status: 0, body: '' };
  }
}

async function kvPutJson(env, path, body) {
  await env.CACHE.put(kvKey(path), JSON.stringify({ body, ts: Date.now() }));
}

// Refresh one API path in KV only when stale past EDGE_TTL (caps KV writes).
async function refreshIfStale(env, path, force = false) {
  const cached = await kvGetJson(env, path);
  if (!force && cached && Date.now() - cached.ts < EDGE_TTL * 1000) return;
  const fresh = await originFetch(path);
  if (fresh.ok) {
    if (!cached || cached.body !== fresh.body) await kvPutJson(env, path, fresh.body);
    else await env.CACHE.put(kvKey(path), JSON.stringify({ body: cached.body, ts: Date.now() }));
  } else if (!cached && fresh.body) {
    // First sight of the path while origin is erroring — keep the error page
    // OUT of KV so we never serve garbage as cached data.
    return;
  }
}

// Edge read path for the catalog APIs: instant KV serve + SWR.
async function serveApi(path, env, ctx) {
  const cached = await kvGetJson(env, path);
  if (cached) {
    ctx.waitUntil(refreshIfStale(env, path));
    return new Response(cached.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'kv', 'x-sh-edge-age': String(Math.round((Date.now() - cached.ts) / 1000)) },
    });
  }
  // Cold entry: fetch origin inline (user is waiting on first-ever request).
  await refreshIfStale(env, path, true);
  const warmed = await kvGetJson(env, path);
  if (warmed) {
    return new Response(warmed.body, { status: 200, headers: { ...jsonHeaders, 'x-sh-edge': 'kv-cold' } });
  }
  return new Response(JSON.stringify({ data: [], edge: 'unavailable' }), {
    status: 503,
    headers: { ...jsonHeaders, 'x-sh-edge': 'miss' },
  });
}

// Shell + statics: origin-first (deploys go live immediately), KV on failure.
async function serveStatic(path, env, ctx) {
  const fresh = await originFetch(path);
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

// Cron keep-warm: shell + default API variants + hls.js (playback-critical).
async function warm(env) {
  const paths = [...WARM_PATHS, '/', '/vendor/hls.min.js'];
  await Promise.all(paths.map((p) => refreshIfStale(env, p, true)));
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname + (url.search || '');

    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    // Catalog reads — the resilient layer.
    if (request.method === 'GET' || request.method === 'HEAD') {
      let res = null;
      if (
        url.pathname === '/api/v1/countries' ||
        url.pathname === '/api/v1/empire' ||
        url.pathname === '/api/v1/sports/events'
      ) {
        res = await serveApi(path, env, ctx);
      } else if (url.pathname === '/' || url.pathname === '/index.html' || url.pathname === '/vendor/hls.min.js') {
        // Shell + critical statics — origin-first with KV stale fallback.
        res = await serveStatic(url.pathname === '/index.html' ? '/' : url.pathname, env, ctx);
      }
      if (res) {
        return request.method === 'HEAD'
          ? new Response(null, { status: res.status, headers: res.headers })
          : res;
      }
    }

    // Everything else (proxy, probe, POSTs): straight pass-through.
    return fetch(request, { cf: { cacheTtl: 0, cacheEverything: false } });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(warm(env));
  },
};
