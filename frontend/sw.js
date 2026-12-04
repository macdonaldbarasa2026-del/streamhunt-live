// StreamHunt service worker — installable PWA + offline shell + instant load.
// Strategy:
//   - static assets (icons, manifest, vendor): cache-first (immutable files)
//   - index.html / navigation: network-first with cache fallback (deploys go live immediately)
//   - catalog read APIs (countries / empire / sports events): STALE-WHILE-REVALIDATE —
//     cached copy is served INSTANTLY, then refreshed in the background. When the
//     origin (Render) is down or 502ing, we fall back to the Cloudflare edge mirror
//     (streamhunt-edge worker, KV-warmed every 15 min), then to the last cached copy
//     of any age. Users keep seeing their links even mid-outage.
//   - everything else under /api/ (proxy, probe, telemetry): network-only — live data.
const VERSION = 'v8';
const STATIC_CACHE = `sh-static-${VERSION}`;
const SHELL_CACHE = `sh-shell-${VERSION}`;
const API_CACHE = `sh-api-${VERSION}`;
const STATIC_ASSETS = ['/icons/icon-192.png', '/icons/icon-512.png', '/icons/maskable-icon-512.png', '/manifest.webmanifest', '/vendor/hls.min.js'];
const MIRROR = 'https://streamhunt-edge.curlwet.workers.dev';
const RETRYABLE = new Set([502, 503, 504]);

function isCatalogRead(url) {
  return (
    url.pathname === '/api/v1/countries' ||
    url.pathname === '/api/v1/empire' ||
    url.pathname === '/api/v1/sports/events'
  );
}

// Origin fetch with a hard timeout so a hung origin can't stall playback of
// cached mode; falls back gracefully on browsers without AbortSignal.timeout.
function fetchWithTimeout(request, ms) {
  if (!AbortSignal.timeout) return fetch(request);
  return fetch(request, { signal: AbortSignal.timeout(ms) });
}

async function cachePut(cacheName, request, response) {
  try {
    const cache = await caches.open(cacheName);
    await cache.put(request, response.clone());
  } catch (err) { /* storage failure must never break the response path */ }
}

const CATALOG_MAX_AGE_MS = 120 * 1000;

async function catalogHandler(request, url, event) {
  // Serve the last successful catalog immediately only if it is fresh (< 2 min).
  // Stale entries (e.g. from hours or a week ago) fetch live first, falling
  // back to the edge mirror and then the stale cache if origin is unreachable.
  const cached = await caches.match(request);
  const cachedDate = cached ? Date.parse(cached.headers.get('date') || '') : NaN;
  const isFresh = cached && Number.isFinite(cachedDate) && Date.now() - cachedDate < CATALOG_MAX_AGE_MS;
  if (isFresh) {
    const refresh = async () => {
      try {
        const res = await fetchWithTimeout(request, 6000);
        if (res.ok) { await cachePut(API_CACHE, request, res); return; }
        if (!RETRYABLE.has(res.status)) return;
      } catch (err) { /* try the edge copy below */ }
      try {
        const mirrorRes = await fetchWithTimeout(MIRROR + url.pathname + url.search, 6000);
        if (mirrorRes.ok) await cachePut(API_CACHE, request, mirrorRes);
      } catch (err) { /* keep the existing cached response */ }
    };
    event.waitUntil(refresh());
    return cached;
  }

  // Missing or stale local copy: use the live origin, then the edge mirror.
  try {
    const res = await fetchWithTimeout(request, 6000);
    if (res.ok) {
      await cachePut(API_CACHE, request, res);
      return res;
    }
    if (!RETRYABLE.has(res.status)) return res; // genuine 4xx — pass through
  } catch (err) { /* timeout / network error — continue to fallbacks */ }

  // 2) Cloudflare edge mirror (KV-warmed shell of the catalog, CORS-enabled).
  try {
    const mirrorRes = await fetchWithTimeout(MIRROR + url.pathname + url.search, 6000);
    if (mirrorRes.ok) {
      // Store under the ORIGINAL same-origin key so later offline reads hit cache.
      await cachePut(API_CACHE, request, mirrorRes);
      return mirrorRes;
    }
  } catch (err) { /* mirror unreachable — continue */ }

  // 3) Last cached copy of any age — down-mode floor.
  const anyCached = await caches.match(request);
  if (anyCached) return anyCached;

  // 4) Nothing anywhere — structured empty payload the app already tolerates.
  return new Response(JSON.stringify({ data: [], offline: true }), {
    status: 200,
    headers: { 'Content-Type': 'application/json', 'x-sh-cache': 'empty' },
  });
}

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches
      .open(STATIC_CACHE)
      .then((c) => c.addAll(STATIC_ASSETS))
      .then(() => caches.open(API_CACHE))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => !k.endsWith(VERSION)).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  if (event.request.method !== 'GET' || url.origin !== self.location.origin) return;

  if (url.pathname.startsWith('/api/')) {
    if (isCatalogRead(url)) event.respondWith(catalogHandler(event.request, url, event));
    return; // live data (proxy, probe, telemetry) — never intercepted
  }

  // Navigation + index: network-first, fall back to cached shell offline.
  if (event.request.mode === 'navigate' || url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith((async () => {
      const cache = await caches.open(SHELL_CACHE);
      const cached = await cache.match('/index.html');
      const refresh = async () => {
        try {
          const res = await fetchWithTimeout(event.request, 6000);
          if (res.ok) await cachePut(SHELL_CACHE, '/index.html', res);
          else if (!cached) {
            const mirror = await fetchWithTimeout(MIRROR + '/', 6000).catch(() => null);
            if (mirror && mirror.ok) await cachePut(SHELL_CACHE, '/index.html', mirror);
          }
        } catch (err) {
          if (!cached) {
            const mirror = await fetchWithTimeout(MIRROR + '/', 6000).catch(() => null);
            if (mirror && mirror.ok) await cachePut(SHELL_CACHE, '/index.html', mirror);
          }
        }
      };
      if (cached) {
        event.waitUntil(refresh());
        return cached;
      }
      try {
        const res = await fetchWithTimeout(event.request, 6000);
        if (res.ok) { await cachePut(SHELL_CACHE, '/index.html', res); return res; }
      } catch (err) { /* edge fallback below */ }
      const mirror = await fetchWithTimeout(MIRROR + '/', 6000).catch(() => null);
      if (mirror && mirror.ok) { await cachePut(SHELL_CACHE, '/index.html', mirror); return mirror; }
      return new Response('StreamHunt is temporarily unavailable.', { status: 503 });
    })());
    return;
  }

  // Everything else: cache-first.
  event.respondWith(
    caches.match(event.request).then((hit) => hit || fetch(event.request).then((res) => {
      cachePut(STATIC_CACHE, event.request, res);
      return res;
    }))
  );
});
