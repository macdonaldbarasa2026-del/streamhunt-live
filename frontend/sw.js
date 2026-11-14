// StreamHunt service worker — installable PWA + offline shell.
// Strategy:
//   - static assets (icons, manifest, vendor): cache-first (immutable files)
//   - index.html / navigation: network-first with cache fallback (deploys go live immediately)
//   - /api/: network-only — live data must never be served stale
const VERSION = 'v2';
const STATIC_CACHE = `sh-static-${VERSION}`;
const SHELL_CACHE = `sh-shell-${VERSION}`;
const STATIC_ASSETS = ['/icons/icon-192.png', '/icons/icon-512.png', '/manifest.webmanifest', '/vendor/hls.min.js'];

self.addEventListener('install', (event) => {
  event.waitUntil(caches.open(STATIC_CACHE).then((c) => c.addAll(STATIC_ASSETS)).then(() => self.skipWaiting()));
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
  if (url.pathname.startsWith('/api/')) return; // live data — never cache

  // Navigation + index: network-first, fall back to cached shell offline.
  if (event.request.mode === 'navigate' || url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith(
      fetch(event.request)
        .then((res) => {
          const copy = res.clone();
          caches.open(SHELL_CACHE).then((c) => c.put('/index.html', copy));
          return res;
        })
        .catch(() => caches.match('/index.html'))
    );
    return;
  }

  // Everything else: cache-first.
  event.respondWith(
    caches.match(event.request).then((hit) => hit || fetch(event.request).then((res) => {
      const copy = res.clone();
      caches.open(STATIC_CACHE).then((c) => c.put(event.request, copy));
      return res;
    }))
  );
});
