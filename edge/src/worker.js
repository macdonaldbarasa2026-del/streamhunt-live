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
const EDGE_TTL = 180; // seconds a KV entry is considered fresh before re-fetching origin inline

// Warmed by cron so first-time visitors and fallback reads hit fresh data.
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

function getOrigin(env) {
  return (env && env.ORIGIN) || ORIGIN;
}

function kvKey(path) {
  return 'p:' + path;
}

async function kvGetJson(env, path) {
  const cached = await env.CACHE.get(kvKey(path), 'json');
  return cached && typeof cached === 'object' && 'body' in cached ? cached : null;
}

// Fetch a string from the origin with a timeout; returns { ok, body, status }.
async function originFetch(env, path, timeoutMs = 6000) {
  try {
    const opts = {
      cf: { cacheTtl: 0, cacheEverything: false },
      headers: { 'user-agent': 'streamhunt-edge/1.0' },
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

// Refresh one API path in KV only when stale past EDGE_TTL (caps KV writes).
async function refreshIfStale(env, path, force = false, timeoutMs = 6000) {
  const cached = await kvGetJson(env, path);
  if (!force && cached && Date.now() - cached.ts < EDGE_TTL * 1000) return;
  const fresh = await originFetch(env, path, timeoutMs);
  if (fresh.ok && fresh.body) {
    if (!cached || cached.body !== fresh.body) await kvPutJson(env, path, fresh.body);
    else await env.CACHE.put(kvKey(path), JSON.stringify({ body: cached.body, ts: Date.now() }));
  }
}

// Edge read path for catalog APIs:
// - If KV is fresh (< EDGE_TTL), serve KV immediately.
// - Otherwise fetch origin inline first so users get up-to-date content,
//   falling back to stale KV only if origin fails or times out.
async function serveApi(path, env, ctx) {
  const cached = await kvGetJson(env, path);
  const ageMs = cached ? Date.now() - cached.ts : Infinity;
  if (cached && ageMs < EDGE_TTL * 1000) {
    return new Response(cached.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'kv', 'x-sh-edge-age': String(Math.round(ageMs / 1000)) },
    });
  }

  const fresh = await originFetch(env, path, 6000);
  if (fresh.ok && fresh.body) {
    ctx.waitUntil(kvPutJson(env, path, fresh.body));
    return new Response(fresh.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'origin', 'x-sh-edge-age': '0' },
    });
  }

  if (cached) {
    return new Response(cached.body, {
      status: 200,
      headers: { ...jsonHeaders, 'x-sh-edge': 'kv-stale', 'x-sh-edge-age': String(Math.round(ageMs / 1000)) },
    });
  }

  return new Response(JSON.stringify({ data: [], edge: 'unavailable' }), {
    status: 503,
    headers: { ...jsonHeaders, 'x-sh-edge': 'miss' },
  });
}

// Shell + statics: origin-first (deploys go live immediately), KV on failure.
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

// Cron keep-warm: wake origin if sleeping, then refresh shell + API variants + hls.js.
async function warm(env) {
  await originFetch(env, '/api/v1/warm', 35000);
  const paths = [...WARM_PATHS, '/', '/vendor/hls.min.js'];
  await Promise.all(paths.map((p) => refreshIfStale(env, p, true, 20000)));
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
