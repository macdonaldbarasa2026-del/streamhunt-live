"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const fastify_1 = __importDefault(require("fastify"));
const static_1 = __importDefault(require("@fastify/static"));
const path_1 = __importDefault(require("path"));
const http_1 = __importDefault(require("http"));
const https_1 = __importDefault(require("https"));
const stream_1 = require("stream");
const ioredis_1 = __importDefault(require("ioredis"));
const url_1 = require("url");
const net_1 = __importDefault(require("net"));
const promises_1 = __importDefault(require("dns/promises"));
const fs_1 = __importDefault(require("fs"));
const deep_scraper_1 = require("./deep-scraper");
const supabase_1 = require("./supabase");
// --- CONFIGURATION ---
const PORT = Number(process.env.PORT || 3000);
// Render reserves port 10000 for its own proxy — never bind TCP there.
const rawTcpPort = Number(process.env.TCP_PORT || 3001);
const TCP_PORT = process.env.RENDER_EXTERNAL_URL && rawTcpPort === 10000 ? 30001 : rawTcpPort;
const STREAMS_PER_CATEGORY = Number(process.env.STREAMS_PER_CATEGORY || 120);
const CATALOG_TTL_MS = Number(process.env.CATALOG_TTL_MS || 5 * 60 * 1000);
const SHADOW_TTL_MS = Number(process.env.SHADOW_TTL_MS || 2 * 60 * 1000); // 2 mins for shadow data
const SECTION_CACHE_TTL = Number(process.env.SECTION_CACHE_TTL || 120);
const FETCH_TIMEOUT_MS = Number(process.env.FETCH_TIMEOUT_MS || 60000);
const MAX_PROXY_BYTES = Number(process.env.MAX_PROXY_BYTES || 25 * 1024 * 1024);
const STREAM_PROXY_TIMEOUT_MS = 30_000;
const AGGRESSIVE_MODE = process.env.AGGRESSIVE_MODE === 'true';
// Render serves scout data from process memory; Cloudflare workers own discovery and refresh scraping.
// RENDER_CACHE_ONLY: skip heavy CPU scraping (catalog M3U fetch, EpicSport page crawl)
// when running on Render. Redis (Upstash) is ALWAYS used for warm cache & epic pool.
const RENDER_CACHE_ONLY = Boolean(process.env.RENDER_EXTERNAL_URL);
// EpicSport/livetv match-discovery cap per scan cycle. Youcine-class coverage
// needs every match page, not a 12-page slice (env-tunable for small instances).
const EPIC_SCAN_MAX_MATCHES = Math.max(1, Math.min(60, Number(process.env.EPIC_SCAN_MAX_MATCHES || 40) || 40));
// Load shedding: when this many proxy streams are in flight, the box is busy
// SERVING video — background scrapers (Epic, LiveTV, catalog probes) skip their
// cycle so viewers keep full CPU/RAM. Scraping resumes when traffic drops.
const PROXY_LOAD_SHED = Math.max(1, Number(process.env.PROXY_LOAD_SHED || 10) || 10);
let proxyInflight = 0;
// --- DIRECTORIES ---
const FRONTEND_DIR = path_1.default.join(__dirname, '..', 'frontend');
// --- REDIS ---
// Always connect to Upstash (REDIS_URL) — this is the shared warm cache and epic pool store.
// RENDER_CACHE_ONLY only disables CPU-heavy scraping, NOT Redis access.
const redis = new ioredis_1.default(process.env.REDIS_URL || 'redis://localhost:6379', {
    lazyConnect: true,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 1,
    connectTimeout: 5000,
    retryStrategy: (times) => Math.min(times * 500, 8000)
});
let redisReady = false;
redis.on('ready', () => { redisReady = true; console.log('[Redis] Connected'); });
redis.on('close', () => { redisReady = false; });
redis.on('error', (error) => console.log(`[Redis] Error: ${error.message}`));
// --- HELPERS ---
async function cacheGet(key) {
    if (!redisReady)
        return null;
    try {
        return await redis.get(key);
    }
    catch (e) {
        return null;
    }
}
async function cacheSet(key, value, ttlSeconds) {
    if (!redisReady)
        return;
    try {
        await redis.set(key, value, 'EX', ttlSeconds);
    }
    catch (e) {
        console.log(`[Redis] Set failed: ${e}`);
    }
}
// --- FREE-TIER SURVIVAL KIT (Upstash-powered) ---
// Render free: 15-min idle spin-down + 512 MB RAM. Upstash Redis/QStash are
// free and external, so they keep working even while the instance is asleep.
// 1. Distributed fixed-window rate limiter — protects the small instance from
// script abuse without any extra dependency. Generous by design: it must
// never punish a real viewer, only obvious floods.
const RATE_LIMIT_WINDOW_SEC = 60;
async function rateLimit(ip, limit) {
    if (!redisReady || !ip)
        return true;
    try {
        const bucket = Math.floor(Date.now() / (RATE_LIMIT_WINDOW_SEC * 1000));
        const key = `ratelimit:${ip}:${bucket}`;
        const hits = await redis.incr(key);
        if (hits === 1)
            await redis.expire(key, RATE_LIMIT_WINDOW_SEC * 2);
        return hits <= limit;
    }
    catch {
        return true;
    }
}
// 2. Daily growth stats — the one-person investor dashboard. Cheap by design
// (free tier = 10k Redis cmds/day): one INCR per request, one SADD per new
// device (frontend sends a persistent x-sh-visitor id).
const statsDayKey = () => new Date().toISOString().slice(0, 10).replace(/-/g, '');
const SEEN_VISITORS = new Set();
async function recordVisit(visitorId) {
    if (!redisReady)
        return;
    const day = statsDayKey();
    try {
        const hits = await redis.incr(`stats:requests:${day}`);
        if (hits === 1)
            await redis.expire(`stats:requests:${day}`, 30 * 24 * 3600);
        if (visitorId && !SEEN_VISITORS.has(visitorId)) {
            if (SEEN_VISITORS.size < 5000) {
                SEEN_VISITORS.add(visitorId);
                const added = await redis.sadd(`stats:visitors:${day}`, visitorId);
                if (added === 1)
                    await redis.expire(`stats:visitors:${day}`, 3 * 24 * 3600);
            }
        }
    }
    catch { /* stats must never break traffic */ }
}
async function readStats() {
    const days = [];
    let requests = 0, visitors = 0;
    try {
        const pipe = redis.multi();
        const dates = [];
        for (let i = 0; i < 14; i++) {
            const d = new Date(Date.now() - i * 24 * 3600 * 1000).toISOString().slice(0, 10).replace(/-/g, '');
            dates.push(d);
            pipe.get(`stats:requests:${d}`);
            pipe.scard(`stats:visitors:${d}`);
        }
        const rows = await pipe.exec();
        dates.forEach((d, i) => {
            const dayRequests = Number(rows[i * 2]?.[1]) || 0;
            const dayVisitors = Number(rows[i * 2 + 1]?.[1]) || 0;
            requests += dayRequests;
            visitors += dayVisitors;
            days.push({ date: d, requests: dayRequests, visitors: dayVisitors });
        });
    }
    catch { /* degraded stats are fine */ }
    let adsFill = 0, adsMiss = 0;
    try {
        const day = statsDayKey();
        adsFill = Number(await redis.get(`stats:ads_fill:${day}`)) || 0;
        adsMiss = Number(await redis.get(`stats:ads_miss:${day}`)) || 0;
    }
    catch { /* degraded stats are fine */ }
    return { requests, visitors, ads: { fill: adsFill, miss: adsMiss }, days };
}
// 3. Warm lock — parallel warm pings (QStash + user traffic) must not stampede
// the scrapers. SET NX lock in Redis; local processes simply skip when held.
async function acquireWarmLock(task, ttlSeconds = 180) {
    if (!redisReady)
        return true;
    try {
        const got = await redis.set(`warmlock:${task}`, '1', 'EX', ttlSeconds, 'NX');
        return got === 'OK';
    }
    catch {
        return true;
    }
}
const MEMORY_CACHE = new Map();
const MEMORY_CACHE_TTL_MS = 60_000;
const MEMORY_CACHE_STALE_MS = 10 * 60_000;
const MEMORY_CACHE_MAX_ENTRIES = 40;
function memoryGet(key, allowStale = false) {
    const entry = MEMORY_CACHE.get(key);
    if (!entry)
        return null;
    const age = Date.now() - entry.at;
    if (age < MEMORY_CACHE_TTL_MS)
        return entry.value;
    if (allowStale && age < MEMORY_CACHE_STALE_MS)
        return entry.value;
    return null;
}
function memorySet(key, value) {
    MEMORY_CACHE.set(key, { value, at: Date.now() });
    if (MEMORY_CACHE.size <= MEMORY_CACHE_MAX_ENTRIES)
        return;
    let oldestKey = '';
    let oldestAt = Number.POSITIVE_INFINITY;
    for (const [entryKey, entry] of MEMORY_CACHE) {
        if (entry.at < oldestAt) {
            oldestAt = entry.at;
            oldestKey = entryKey;
        }
    }
    if (oldestKey)
        MEMORY_CACHE.delete(oldestKey);
}
const regionNames = (() => {
    try {
        return new Intl.DisplayNames(['en'], { type: 'region' });
    }
    catch {
        return null;
    }
})();
function countryName(code) {
    if (!code)
        return '';
    try {
        return regionNames?.of(code.toUpperCase()) || code.toUpperCase();
    }
    catch {
        return code.toUpperCase();
    }
}
// --- SMART STREAM RESOLVER (The Bypass Engine) ---
class SmartStreamResolver {
    static http = http_1.default;
    static https = https_1.default;
    // The Core Bypass Function
    static async resolveStream(url, sourceUrl) {
        const target = new url_1.URL(url);
        const headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
            'Accept': '*/*',
            'Accept-Language': 'en-US,en;q=0.9',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        };
        // 1. Smart Referer Injection (Critical for Official Sites)
        let referer = '';
        let origin = '';
        if (sourceUrl) {
            try {
                const source = new url_1.URL(sourceUrl);
                if (source.hostname.includes('espn.com')) {
                    referer = 'https://www.espn.com/';
                    origin = 'https://www.espn.com';
                }
                else if (source.hostname.includes('skysports.com')) {
                    referer = 'https://www.skysports.com/';
                    origin = 'https://www.skysports.com';
                }
                else if (source.hostname.includes('dazn.com')) {
                    referer = 'https://global.dazn.com/';
                    origin = 'https://global.dazn.com';
                }
                else if (source.hostname.includes('paramountplus.com')) {
                    referer = 'https://www.paramountplus.com/';
                    origin = 'https://www.paramountplus.com';
                }
                else if (source.hostname.includes('peacocktv.com')) {
                    referer = 'https://www.peacocktv.com/';
                    origin = 'https://www.peacocktv.com';
                }
                else if (source.hostname.includes('sky.com')) {
                    referer = 'https://www.sky.com/';
                    origin = 'https://www.sky.com';
                }
                else if (source.hostname.includes('foxsports.com')) {
                    referer = 'https://www.foxsports.com/';
                    origin = 'https://www.foxsports.com';
                }
                else {
                    referer = sourceUrl;
                    origin = source.origin;
                }
            }
            catch { }
        }
        if (referer)
            headers.Referer = referer;
        if (origin)
            headers.Origin = origin;
        return new Promise((resolve, reject) => {
            const lib = target.protocol === 'https:' ? this.https : this.http;
            const req = lib.request(target, { method: 'GET', headers, timeout: 30000 }, (res) => {
                const chunks = [];
                let size = 0;
                res.on('data', (chunk) => { size += chunk.length; chunks.push(chunk); });
                res.on('end', () => {
                    const body = Buffer.concat(chunks);
                    resolve({
                        status: res.statusCode || 200,
                        headers: res.headers,
                        body: body,
                        finalUrl: target.toString()
                    });
                });
                res.on('error', reject);
            });
            req.on('error', reject);
            req.on('timeout', () => req.destroy(new Error('Smart Resolver Timeout')));
            req.end();
        });
    }
    // Streaming variant of resolveStream: hands back the live response socket
    // instead of slurping the whole body into RAM. Segments are forwarded to the
    // viewer byte-by-byte (Epic-style stability layer); only playlists/text are
    // read fully (they are tiny and need rewriting).
    static async resolveStreamResponse(url, sourceUrl) {
        const target = new url_1.URL(url);
        const headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
            'Accept': '*/*',
            'Accept-Language': 'en-US,en;q=0.9',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        };
        let referer = '';
        let origin = '';
        if (sourceUrl) {
            try {
                const source = new url_1.URL(sourceUrl);
                if (source.hostname.includes('espn.com')) {
                    referer = 'https://www.espn.com/';
                    origin = 'https://www.espn.com';
                }
                else if (source.hostname.includes('skysports.com')) {
                    referer = 'https://www.skysports.com/';
                    origin = 'https://www.skysports.com';
                }
                else if (source.hostname.includes('dazn.com')) {
                    referer = 'https://global.dazn.com/';
                    origin = 'https://global.dazn.com';
                }
                else if (source.hostname.includes('paramountplus.com')) {
                    referer = 'https://www.paramountplus.com/';
                    origin = 'https://www.paramountplus.com';
                }
                else if (source.hostname.includes('peacocktv.com')) {
                    referer = 'https://www.peacocktv.com/';
                    origin = 'https://www.peacocktv.com';
                }
                else if (source.hostname.includes('sky.com')) {
                    referer = 'https://www.sky.com/';
                    origin = 'https://www.sky.com';
                }
                else if (source.hostname.includes('foxsports.com')) {
                    referer = 'https://www.foxsports.com/';
                    origin = 'https://www.foxsports.com';
                }
                else {
                    referer = sourceUrl;
                    origin = source.origin;
                }
            }
            catch { }
        }
        if (referer)
            headers.Referer = referer;
        if (origin)
            headers.Origin = origin;
        return new Promise((resolve, reject) => {
            const lib = target.protocol === 'https:' ? this.https : this.http;
            const req = lib.request(target, { method: 'GET', headers, timeout: 30000 }, (res) => {
                resolve({
                    status: res.statusCode || 200,
                    headers: res.headers,
                    finalUrl: target.toString(),
                    stream: res
                });
            });
            req.on('error', reject);
            req.on('timeout', () => req.destroy(new Error('Smart Resolver Timeout')));
            req.end();
        });
    }
}
// --- BRUTAL FORCE SCRAPER (Enhanced) ---
class BrutalScraper {
    static async resolveSourceIp(url) {
        try {
            const parsed = new url_1.URL(url);
            const hostname = parsed.hostname;
            const addresses = await promises_1.default.resolve4(hostname);
            if (addresses.length > 0) {
                const ip = addresses[0];
                console.log(`[DNS] Resolved ${hostname} -> ${ip}`);
                return url.replace(hostname, ip);
            }
        }
        catch (e) {
            console.log(`[DNS] Resolution failed for ${url}: ${e}`);
        }
        return url;
    }
    static async scrapeBrutal(url) {
        try {
            const response = await fetch(url, {
                headers: {
                    'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
                    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                    'Accept-Language': 'en-US,en;q=0.9',
                    'DNT': '1',
                    'Connection': 'keep-alive'
                },
                signal: AbortSignal.timeout(FETCH_TIMEOUT_MS)
            });
            if (!response.ok)
                throw new Error(`HTTP ${response.status}`);
            const html = await response.text();
            const entries = [];
            const sourceRegex = /<source[^>]*src="([^"]+)"/gi;
            let match;
            while ((match = sourceRegex.exec(html)) !== null) {
                const src = match[1];
                if (this.isValidStreamUrl(src)) {
                    entries.push({ url: src, title: 'Direct Source', logo: '', group: 'Aggressive Scrub', tvgId: '', country: '', userAgent: '', referer: url });
                }
            }
            const videoRegex = /<video[^>]*poster="([^"]*)"[^>]*>/gi;
            while ((match = videoRegex.exec(html)) !== null) {
                const poster = match[1];
                if (poster) {
                    entries.push({ url: '', title: 'Video Player', logo: poster, group: 'Visual Source', tvgId: '', country: '', userAgent: '', referer: url });
                }
            }
            const aggressivePatterns = [
                /(https?:\/\/[^\s"']+\.m3u8[^\s"']*)/gi,
                /(https?:\/\/[^\s"']+\.mpd[^\s"']*)/gi,
                /(https?:\/\/[^\s"']+\.mp4[^\s"']*)/gi,
                /(https?:\/\/[^\s"']+\/stream[^\s"']*)/gi
            ];
            for (const pattern of aggressivePatterns) {
                while ((match = pattern.exec(html)) !== null) {
                    const src = match[1];
                    if (this.isValidStreamUrl(src) && !entries.some(e => e.url === src)) {
                        entries.push({ url: src, title: `Found via Regex ${pattern}`, logo: '', group: 'Brute Force', tvgId: '', country: '', userAgent: '', referer: url });
                    }
                }
            }
            const iframeRegex = /<iframe[^>]*src="([^"]*)"[^>]*>/gi;
            while ((match = iframeRegex.exec(html)) !== null) {
                const src = match[1];
                if (src && (src.includes('m3u8') || src.includes('stream'))) {
                    entries.push({ url: src, title: 'Embedded Stream', logo: '', group: 'Iframe Source', tvgId: '', country: '', userAgent: '', referer: url });
                }
            }
            try {
                for (const found of (0, deep_scraper_1.deepHarvest)(html, url)) {
                    if (!this.isValidStreamUrl(found.url))
                        continue;
                    if (entries.some((e) => e.url === found.url))
                        continue;
                    entries.push({ url: found.url, title: `Deep Decode (${found.chain})`, logo: '', group: 'Deep Decode', tvgId: '', country: '', userAgent: found.userAgent, referer: found.referer || url });
                }
            }
            catch (e) {
                console.warn(`[BRUTAL] deep harvest failed for ${url}: ${e}`);
            }
            if (entries.length > 0) {
                console.log(`[BRUTAL] Found ${entries.length} streams from ${url}`);
                return entries;
            }
            return [];
        }
        catch (error) {
            console.warn(`[BRUTAL] Failed to scrub ${url}: ${error}`);
            return [];
        }
    }
    static isValidStreamUrl(url) {
        if (!url)
            return false;
        const value = url.toLowerCase();
        const falsePositives = ['.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.woff', '.ttf', '.svg'];
        if (falsePositives.some(ext => value.includes(ext)))
            return false;
        return /m3u8|mpd|mp4|stream/i.test(value);
    }
}
// --- SHADOW NETWORK SCRAPER (New) ---
class ShadowNetwork {
    static async fetchShadowData(targetUrl) {
        try {
            const shadowUrls = [
                `https://r.jina.ai/http://${targetUrl}`,
                `https://r.jina.ai/http://www.${targetUrl}`,
                `https://r.jina.ai/http://m.${targetUrl}`
            ];
            const results = await Promise.allSettled(shadowUrls.map(url => fetch(url).then(r => r.text()).catch(() => '')));
            const html = results.find((r, i) => r.status === 'fulfilled' && r.value.length > 100)?.value || '';
            if (!html)
                return [];
            const entries = [];
            const sourceRegex = /<source[^>]*src="([^"]+)"/gi;
            let match;
            while ((match = sourceRegex.exec(html)) !== null) {
                const src = match[1];
                if (this.isValidStreamUrl(src)) {
                    entries.push({ url: src, title: 'Shadow Mirror', logo: '', group: 'Shadow Network', tvgId: '', country: '', userAgent: '', referer: targetUrl });
                }
            }
            return entries;
        }
        catch (e) {
            return [];
        }
    }
    static isValidStreamUrl(url) {
        if (!url)
            return false;
        return /m3u8|mpd|mp4|stream/i.test(url.toLowerCase());
    }
}
// --- EPICSPORT DEEP-LINK ENGINE (Jtoken bypass + mirror network + embed recursion) ---
class EpicSportScraper {
    static cookieJar = new Map();
    static resolvedHost = null;
    static sessionAt = 0;
    static SESSION_TTL_MS = 5 * 60 * 1000;
    static UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
    // Verified mirror network: epicsport.me (Jtoken-protected) + server-rendered mirrors
    static GATEWAY = 'https://epicsport.me';
    static MIRRORS = ['https://epicsport.live', 'http://ww19.epicsport.me', 'https://epic-sports.live', 'https://vipleague.im'];
    static CATEGORY_PATHS = ['', 'football', 'soccer', 'cricket', 'basketball', 'live', 'nfl', 'hockey', 'tennis', 'motorsport', 'boxing', 'rugby', 'mma'];
    static cookieHeader() {
        return [...this.cookieJar.entries()].map(([k, v]) => `${k}=${v}`).join('; ');
    }
    static harvestCookies(res) {
        const raw = typeof res.headers.getSetCookie === 'function' ? res.headers.getSetCookie() : [];
        for (const line of raw) {
            const [pair] = line.split(';');
            const eq = pair.indexOf('=');
            if (eq > 0)
                this.cookieJar.set(pair.slice(0, eq).trim(), pair.slice(eq + 1).trim());
        }
    }
    // 1. JTOKEN CHALLENGE BYPASS — replays the exact browser dance:
    //    GET / -> challenge page with window.location.replace(js-token URL) + sid cookie
    //    GET js-token URL (with cookie) -> 302 -> real host (wwN.epicsport.me)
    //    GET real host (with cookies) -> real content
    static async authenticate() {
        if (this.resolvedHost && Date.now() - this.sessionAt < this.SESSION_TTL_MS)
            return this.resolvedHost;
        const sessionCookie = (await cacheGet('epic:sid')) || '';
        if (sessionCookie) {
            const [k, v] = sessionCookie.split('=');
            if (k && v)
                this.cookieJar.set(k, v);
        }
        try {
            const first = await fetch(this.GATEWAY, { headers: { 'User-Agent': this.UA, 'Accept': 'text/html' }, redirect: 'manual', signal: AbortSignal.timeout(15000) });
            this.harvestCookies(first);
            const gate = await first.text();
            const tokenUrl = /window\.location\.replace\('([^']+)'\)/.exec(gate)?.[1];
            if (tokenUrl) {
                const second = await fetch(tokenUrl, { headers: { 'User-Agent': this.UA, 'Referer': this.GATEWAY + '/' }, redirect: 'manual', signal: AbortSignal.timeout(15000) });
                this.harvestCookies(second);
                const location = second.headers.get('location');
                if (location) {
                    const real = new url_1.URL(location, this.GATEWAY);
                    this.resolvedHost = real.origin;
                    this.sessionAt = Date.now();
                    const sid = [...this.cookieJar.entries()].find(([k]) => k.toLowerCase() === 'sid');
                    if (sid)
                        await cacheSet('epic:sid', `${sid[0]}=${sid[1]}`, 86400);
                    console.log(`[EPIC] Jtoken bypass OK -> ${this.resolvedHost} (cookies: ${this.cookieJar.size})`);
                    return this.resolvedHost;
                }
            }
        }
        catch (e) {
            console.warn(`[EPIC] Jtoken bypass failed: ${e}`);
        }
        this.resolvedHost = null;
        return '';
    }
    static async fetchDocument(url, referer) {
        const headers = {
            'User-Agent': this.UA,
            'Accept': 'text/html,application/xhtml+xml,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            'Connection': 'keep-alive'
        };
        const cookies = this.cookieHeader();
        if (cookies)
            headers['Cookie'] = cookies;
        if (referer)
            headers['Referer'] = referer;
        const response = await fetch(url, { headers, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
        this.harvestCookies(response);
        if (!response.ok)
            throw new Error(`HTTP ${response.status}`);
        return await response.text();
    }
    static absolutize(href, base) {
        try {
            return new url_1.URL(href, base).toString();
        }
        catch {
            return null;
        }
    }
    // 2. MATCH DISCOVERY — pulls every play.php deep link from index/category pages
    static matchLinks(html, base) {
        const found = new Set();
        const patterns = [
            /location\.href\s*=\s*'((?:play\.php|\/play\.php)[^']+)'/gi,
            /href\s*=\s*"((?:play\.php|\/play\.php)[^"]+)"/gi,
            /"((?:play\.php|\/play\.php)[^"']+)"/gi
        ];
        for (const pattern of patterns) {
            let m;
            while ((m = pattern.exec(html)) !== null) {
                const abs = this.absolutize(m[1], base + '/');
                if (abs)
                    found.add(abs);
            }
        }
        return found;
    }
    // 3. PIPED-STREAM PARSER — player2.html style links carry options after '|'
    //    e.g. https://host/live/index.m3u8?s=..&e=..|user-agent=Mozilla|referer=0|origin=...
    static parsePipedStream(raw, pageUrl) {
        const segments = raw.split('|').map((s) => s.trim());
        const url = segments[0]?.replace(/&amp;/g, '&');
        if (!url || !this.isStreamUrl(url))
            return null;
        let userAgent = '';
        let referer = pageUrl;
        let origin = '';
        for (const segment of segments.slice(1)) {
            const eq = segment.indexOf('=');
            if (eq < 0)
                continue;
            const key = segment.slice(0, eq).toLowerCase();
            const value = segment.slice(eq + 1);
            if (key === 'user-agent' && value !== '0')
                userAgent = value;
            else if (key === 'referer')
                referer = (value === '0' || value === '1') ? pageUrl : value;
            else if (key === 'origin')
                origin = value;
        }
        try {
            if (referer)
                referer = new url_1.URL(referer, pageUrl).toString();
        }
        catch {
            referer = pageUrl;
        }
        return { url, title: 'EpicSport Stream', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent, referer };
    }
    static isStreamUrl(url) {
        const value = url.toLowerCase();
        if (!/^https?:\/\//.test(value))
            return false;
        if (/\.(jpg|jpeg|png|gif|css|js|woff2?|ttf|svg)(\?|$)/.test(value))
            return false;
        return /\.m3u8(\?|$)|\.mpd(\?|$)|\.mp4(\?|$)/.test(value);
    }
    // Player-wrapper pages (durbinlive tolive, moviesflixter players, *.html/*.php players)
    // must be RECURSED into, never listed as playable streams.
    static isEmbedUrl(url) {
        const value = url.toLowerCase();
        if (!/^https?:\/\//.test(value))
            return false;
        if (/\.m3u8(\?|$)|\.mpd(\?|$)|\.mp4(\?|$)/.test(value))
            return false;
        if (value.includes('/tolive/play.php?id=') || /\/play\.php\?id=/.test(value))
            return true;
        return /\.html?(\?|$)|\.php(\?|$)/.test(value);
    }
    // 5. EMBED PAYLOAD DECRYPTION — durbinlive-style players hide manifests in
    //    `encrypted = "<base64>"` blobs XOR-ed with `decryptionKey` (default SecureKey123!)
    //    Decrypted payload often also carries clearkey kid/key for DASH playback.
    static decryptEmbedded(html) {
        const empty = { text: '', clearkey: '' };
        try {
            const encrypted = /(?:let|var|const)\s+encrypted\s*=\s*"([^"]{20,})"/.exec(html)?.[1];
            if (!encrypted)
                return empty;
            const key = /(?:let|var|const)\s+decryptionKey\s*=\s*"([^"]+)"/.exec(html)?.[1] || 'SecureKey123!';
            const decoded = Buffer.from(encrypted, 'base64');
            if (decoded.length === 0)
                return empty;
            let output = '';
            for (let i = 0; i < decoded.length; i++)
                output += String.fromCharCode(decoded[i] ^ key.charCodeAt(i % key.length));
            if (!/m3u8|mpd|mp4/i.test(output))
                return empty;
            const kid = /(?:const|let|var)\s+kid\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(output)?.[1] || '';
            const ckey = /(?:const|let|var)\s+key\s*=\s*['"]([a-f0-9]{32})['"]/i.exec(output)?.[1] || '';
            return { text: output, clearkey: kid && ckey ? `${kid}:${ckey}` : '' };
        }
        catch {
            return empty;
        }
    }
    // 6. PLAY-PAGE EXTRACTION — direct streams + embed recursion (awaited) + payload decryption
    static cleanMatchTitle(raw) {
        let title = String(raw || '').replace(/\s+/g, ' ').trim();
        title = title.replace(/\s*[|·:\-–—]\s*(?:epics?ports?(?:\s*(?:me|live|hd|official))*|watch\s*live|live\s*stream(?:ing)?|stream\d*|hd)\s*[\s|·:\-–—]*(?:live|hd|online)?\s*$/i, '');
        title = title.replace(/^(?:watch|stream)\s*[:\-–—]\s*/i, '').trim();
        return title.slice(0, 120);
    }
    static extractFromPage(html, pageUrl, depth, out, pending = [], visited = new Set()) {
        const pageTitle = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html)?.[1] || '';
        const matchTitle = this.cleanMatchTitle(pageTitle);
        const recurseEmbed = (embedUrl, embedDepth) => {
            const clean = embedUrl.replace(/&amp;/g, '&');
            if (!visited.has(clean) && out.size < 25) {
                visited.add(clean);
                pending.push(this.fetchDocument(clean, pageUrl)
                    .then((embedHtml) => this.extractFromPage(embedHtml, clean, embedDepth + 1, out, pending, visited))
                    .catch(() => { }));
            }
        };
        const grab = (raw, clearkey = '') => {
            const entry = this.parsePipedStream(raw, pageUrl);
            if (entry) {
                if (matchTitle && entry.title === 'EpicSport Stream')
                    entry.title = matchTitle;
                if (clearkey && !entry.clearkey)
                    entry.clearkey = clearkey;
                if (!out.has(entry.url))
                    out.set(entry.url, entry);
            }
        };
        const grabOrRecurse = (raw, clearkey = '') => {
            const candidate = raw.replace(/&amp;/g, '&');
            if (this.isEmbedUrl(candidate)) {
                recurseEmbed(candidate, depth);
                return;
            }
            grab(raw, clearkey);
        };
        const scan = (text, clearkey = '') => {
            let m;
            const onclick = /changeIframe\('([^']+)'\)/gi;
            while ((m = onclick.exec(text)) !== null)
                grabOrRecurse(m[1], clearkey);
            const srcAttr = /(?:data-src|src)\s*=\s*["']([^"']+)["']/gi;
            while ((m = srcAttr.exec(text)) !== null)
                grabOrRecurse(m[1], clearkey);
            const rawRegex = /https?:\/\/[^\s"'<>|]+\.m3u8(?:\?[^\s"'<>|]*)?/gi;
            while ((m = rawRegex.exec(text)) !== null)
                grab(m[0], clearkey);
            const dashRegex = /https?:\/\/[^\s"'<>|]+\.mpd(?:\?[^\s"'<>|]*)?/gi;
            while ((m = dashRegex.exec(text)) !== null)
                grab(m[0], clearkey);
            const mp4Regex = /https?:\/\/[^\s"'<>|]+\.mp4(?:\?[^\s"'<>|]*)?/gi;
            while ((m = mp4Regex.exec(text)) !== null)
                grab(m[0], clearkey);
        };
        scan(html);
        const decrypted = this.decryptEmbedded(html);
        if (decrypted.text) {
            scan(decrypted.text, decrypted.clearkey);
            console.log(`[EPIC] Decrypted embed payload from ${new url_1.URL(pageUrl).hostname} (clearkey: ${decrypted.clearkey ? 'yes' : 'no'})`);
        }
        try {
            for (const found of (0, deep_scraper_1.deepHarvest)(html + '\n' + decrypted.text, pageUrl)) {
                if (!this.isStreamUrl(found.url) || out.has(found.url))
                    continue;
                out.set(found.url, { url: found.url, title: matchTitle || 'EpicSport Stream', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent: found.userAgent, referer: found.referer || pageUrl });
            }
        }
        catch (e) {
            console.warn(`[EPIC] deep harvest failed for ${pageUrl}: ${e}`);
        }
        if (depth < 2) {
            const embedRegex = /(?:changeIframe\(|(?:data-src|src)\s*=\s*["'])\s*(https?:\/\/[^"'\s)]+\.(?:html|php)[^"'\s)]*)/gi;
            let m;
            while ((m = embedRegex.exec(html)) !== null)
                recurseEmbed(m[1], depth);
        }
    }
    // 7. FULL PIPELINE — bypass gateway, discover matches, deep-harvest streams
    static async scrape(maxMatches = 12) {
        if (RENDER_CACHE_ONLY)
            return [];
        const results = [];
        const bases = [];
        const gatewayHost = await this.authenticate();
        if (gatewayHost)
            bases.push(gatewayHost);
        bases.push(...this.MIRRORS);
        for (const base of bases) {
            try {
                const targets = new Set();
                for (const category of this.CATEGORY_PATHS) {
                    const pageUrl = category ? `${base}/${category}` : base;
                    try {
                        const html = await this.fetchDocument(pageUrl, base);
                        if (!html || html.length < 500)
                            continue;
                        for (const link of this.matchLinks(html, pageUrl))
                            targets.add(link);
                    }
                    catch (e) {
                        console.log(`[EPIC] Category ${pageUrl} unavailable: ${e}`);
                    }
                }
                if (targets.size === 0)
                    continue;
                console.log(`[EPIC] ${base} -> ${targets.size} match page(s)`);
                const pageList = [...targets].slice(0, maxMatches);
                const harvested = new Map();
                const pending = [];
                await Promise.all(pageList.map(async (playUrl) => {
                    try {
                        const html = await this.fetchDocument(playUrl, base);
                        this.extractFromPage(html, playUrl, 0, harvested, pending);
                    }
                    catch { }
                }));
                while (pending.length > 0) {
                    const current = pending.splice(0, pending.length);
                    await Promise.all(current);
                }
                await new Promise((r) => setTimeout(r, 500));
                for (const entry of harvested.values())
                    results.push(entry);
                if (results.length > 0)
                    break;
            }
            catch (e) {
                console.warn(`[EPIC] Base ${base} failed: ${e}`);
            }
        }
        console.log(`[EPIC] Deep-link harvest complete: ${results.length} stream(s)`);
        const working = await this.validate(results);
        console.log(`[EPIC] Health-check: ${working.length}/${results.length} stream(s) alive`);
        return working;
    }
    // 8. HEALTH-CHECK — probe each unique manifest once per scan so the home rail
    //    only ever lists links that actually play. No per-open connections.
    static async validate(entries) {
        const unique = new Map();
        for (const entry of entries)
            if (!unique.has(entry.url))
                unique.set(entry.url, entry);
        const list = [...unique.values()];
        const alive = [];
        const batch = 6;
        for (let i = 0; i < list.length; i += batch) {
            const checks = await Promise.all(list.slice(i, i + batch).map(async (entry) => ({ entry, ok: await this.probe(entry) })));
            for (const { entry, ok } of checks)
                if (ok)
                    alive.push(entry);
        }
        return alive;
    }
    static async probe(entry) {
        // Referer requirements vary per CDN: some demand the page referer, others
        // reject it and want the stream's own origin (or nothing at all). Try each
        // variant once — a link that plays with ANY of them is alive.
        const origins = (() => { try {
            return [new url_1.URL(entry.url).origin];
        }
        catch {
            return [];
        } })();
        const refererVariants = [...new Set([entry.referer || '', ...origins, ''])].filter((r) => r !== undefined);
        for (const referer of refererVariants) {
            try {
                const headers = { 'User-Agent': entry.userAgent || this.UA, 'Accept': '*/*' };
                if (referer)
                    headers['Referer'] = referer;
                const res = await fetch(entry.url, { headers, redirect: 'follow', signal: AbortSignal.timeout(7000) });
                if (!res.ok)
                    continue;
                const type = (res.headers.get('content-type') || '').toLowerCase();
                if (type.includes('video/') || type.includes('audio/'))
                    return true;
                const head = (await res.text()).slice(0, 800);
                if (/#EXTM3U|#EXT-X|m3u8|\.mpd|<MPD/i.test(head))
                    return true;
            }
            catch {
                continue;
            }
        }
        return false;
    }
}
const EPIC_POOL_KEY = 'epic:pool';
const EPIC_POOL_MAX = 200;
const EPIC_STALE_MS = 15 * 60 * 1000;
let epicPoolMemory = [];
class EpicPool {
    static async load() {
        try {
            const raw = await cacheGet(EPIC_POOL_KEY);
            const parsed = raw ? JSON.parse(raw) : [];
            if (Array.isArray(parsed) && parsed.length)
                epicPoolMemory = parsed;
            return epicPoolMemory;
        }
        catch {
            return epicPoolMemory;
        }
    }
    // Newest-first slice for consumers.
    static async slice(limit = 60) {
        const list = await this.load();
        return list.slice(-limit).reverse();
    }
    static async merge(entries) {
        const now = Date.now();
        const map = new Map();
        for (const entry of await this.load())
            if (entry.url)
                map.set(entry.url, entry);
        for (const entry of entries)
            if (entry.url)
                map.set(entry.url, { ...entry, seen: now });
        let list = [...map.values()];
        // Re-validate everything not seen recently; drop whatever no longer plays.
        // Links someone is actively watching (verified seconds ago via the proxy or
        // the standby probe) are alive by definition — refresh their stamp without
        // spending probe requests on an active viewing session.
        const stale = list.filter((e) => (!e.seen || now - (e.seen || 0) > EPIC_STALE_MS) && !isStreamVerified(e.url));
        for (const e of list) {
            if ((!e.seen || now - (e.seen || 0) > EPIC_STALE_MS) && isStreamVerified(e.url))
                e.seen = now;
        }
        if (stale.length) {
            const alive = new Set((await EpicSportScraper.validate(stale)).map((e) => e.url));
            list = list.filter((e) => (e.seen && now - (e.seen || 0) <= EPIC_STALE_MS) || alive.has(e.url));
            for (const e of list)
                if (!e.seen || now - (e.seen || 0) > EPIC_STALE_MS)
                    e.seen = now;
        }
        list = trimEpicPool(list, now);
        epicPoolMemory = list;
        await cacheSet(EPIC_POOL_KEY, JSON.stringify(list), 7 * 24 * 3600);
        return list.length;
    }
    // Append validated links without re-scanning the whole pool (used by the Link Doctor
    // and the Cloudflare scout ingest).
    static async append(entries) {
        const now = Date.now();
        const map = new Map();
        for (const entry of await this.load())
            if (entry.url)
                map.set(entry.url, entry);
        for (const entry of entries)
            if (entry.url)
                map.set(entry.url, { ...entry, seen: now });
        const list = trimEpicPool([...map.values()], now);
        epicPoolMemory = list;
        await cacheSet(EPIC_POOL_KEY, JSON.stringify(list), 7 * 24 * 3600);
        return list.length;
    }
    // Drop a confirmed-dead URL from the pool immediately.
    static async remove(url) {
        const list = (await this.load()).filter((entry) => entry.url !== url);
        epicPoolMemory = list;
        await cacheSet(EPIC_POOL_KEY, JSON.stringify(list), 7 * 24 * 3600);
    }
}
// Trim the pool to EPIC_POOL_MAX without ever dropping a link someone is
// actively watching (recently seen + verified = playing through the proxy
// right now). Watched entries are pinned regardless of age; the newest
// non-watched entries fill the remaining space. Prevents mid-session
// failover loss while the scout churns fresh links in every 5 minutes.
function trimEpicPool(list, now) {
    const out = [];
    let kept = 0;
    for (let i = list.length - 1; i >= 0; i--) {
        const entry = list[i];
        const watched = Boolean(entry.seen && now - entry.seen <= EPIC_STALE_MS && isStreamVerified(entry.url));
        if (watched || kept < EPIC_POOL_MAX) {
            out.unshift(entry);
            if (!watched)
                kept++;
        }
    }
    return out;
}
async function loadEpicEntries(limit = 60) {
    try {
        return (await EpicPool.slice(limit));
    }
    catch {
        return [];
    }
}
// --- LIVETV SCRAPER (second sports source) ---
// livetv.sx is a public aggregator listing every upcoming/live match worldwide
// (500+ events on one page). Pipeline: allupcomingsports -> eventinfo pages ->
// webplayer2.php player pages -> m3u8/embed extraction + embed recursion.
// Everything found is merged into the same rolling pool as EpicSport, so the
// similarity engine attaches its feeds to ESPN events automatically.
class LivetvScraper {
    static UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
    static INDEX = 'https://livetv.sx/enx/allupcomingsports/';
    static isStreamUrl(url) {
        const value = url.toLowerCase();
        if (!/^https?:\/\//.test(value))
            return false;
        if (/\.(jpg|jpeg|png|gif|css|js|woff2?|ttf|svg)(\?|$)/.test(value))
            return false;
        return /\.m3u8(\?|$)|\.mpd(\?|$)|\.mp4(\?|$)/.test(value);
    }
    static async fetchDocument(url, referer) {
        const headers = {
            'User-Agent': this.UA,
            'Accept': 'text/html,application/xhtml+xml,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            'Connection': 'keep-alive'
        };
        if (referer)
            headers['Referer'] = referer;
        const response = await fetch(url, { headers, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
        if (!response.ok)
            throw new Error(`HTTP ${response.status}`);
        return await response.text();
    }
    // "Afghanistan &ndash; Zimbabwe Live Stream | Test, 14.11.2026 | ... | LiveTV"
    // -> "Afghanistan – Zimbabwe" (team names must survive for similarity matching)
    static cleanEventTitle(raw) {
        let title = String(raw || '').replace(/&ndash;/gi, '\u2013').replace(/&amp;/gi, '&').replace(/\s+/g, ' ').trim();
        title = title.split(/\s\|\s/)[0] || title; // drop "Test, 14.11.2026 | Watch online / LiveTV"
        title = title.replace(/\s*[-–—]\s*Live\s*Stream.*$/i, '').replace(/\s*Live\s*Stream.*$/i, '').trim();
        return title.slice(0, 120);
    }
    // One event page -> { title, player URLs } ; player hrefs are root-relative
    // (/webplayer2.php?...) served by the livetvNNN.me mirror of that event page.
    static parseEventPage(html, pageUrl) {
        const pageTitle = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html)?.[1] || '';
        const title = this.cleanEventTitle(pageTitle) || 'LiveTV Event';
        const players = [];
        const seen = new Set();
        const base = new url_1.URL(pageUrl);
        const mirror = /^https?:\/\/[a-z0-9]*livetv[0-9]+\.me/.exec(pageUrl)?.[0] || `${base.protocol}//livetv916.me`;
        const regex = /(?:href="|webplayer2\.php\?)((?:\/)?webplayer2\.php\?[^"'\s>]+)/gi;
        let m;
        while ((m = regex.exec(html)) !== null) {
            const raw = m[1].startsWith('/') ? m[1] : `/webplayer2.php?${m[1]}`;
            const abs = raw.replace(/&amp;/g, '&');
            if (seen.has(abs))
                continue;
            // youtube = official league channel embeds (not playable by hls.js),
            // acestream = p2p torrents (not playable in a browser) — skip both.
            if (/(?:^|[?&])t=(?:youtube|acestream)&?/i.test(abs))
                continue;
            seen.add(abs);
            try {
                players.push(new url_1.URL(abs, mirror).toString());
            }
            catch { }
        }
        return { title, players };
    }
    // Player page -> streams (direct manifests + one iframe hop for wrappers)
    static async extractFromPlayer(playerUrl, referer, title, out, depth) {
        let html = '';
        try {
            html = await this.fetchDocument(playerUrl, referer);
        }
        catch {
            return;
        }
        const grab = (raw) => {
            let url = raw.replace(/&amp;/g, '&');
            // Protocol-relative manifests (//host/hls/...) live in JSON blobs like
            // window.__p2pPlayer = {"stream":"//..."} — normalize to https.
            if (url.startsWith('//'))
                url = `https:${url}`;
            if (!this.isStreamUrl(url) || out.has(url))
                return;
            out.set(url, { url, title, logo: '', group: 'LiveTV', tvgId: '', country: '', userAgent: this.UA, referer: playerUrl });
        };
        let m;
        const manifest = /(?:https?:)?\/\/[^\s"'<>|]+\.(?:m3u8|mpd|mp4)(?:\?[^\s"'<>|]*)?/gi;
        while ((m = manifest.exec(html)) !== null)
            grab(m[0]);
        const iframes = [];
        const iframeRegex = /<iframe[^>]*(?:data-src|src)\s*=\s*["']([^"']+)["']/gi;
        while ((m = iframeRegex.exec(html)) !== null) {
            let src = m[1].replace(/&amp;/g, '&');
            if (src.startsWith('//'))
                src = `https:${src}`;
            if (!/^https?:\/\//.test(src))
                continue;
            if (/ads?\./i.test(src) || /banner/i.test(src))
                continue;
            iframes.push(src);
        }
        if (depth < 1) {
            for (const iframe of iframes) {
                if (this.isStreamUrl(iframe)) {
                    grab(iframe);
                    continue;
                }
                await this.extractFromPlayer(iframe, playerUrl, title, out, depth + 1).catch(() => { });
            }
        }
    }
    static async scrape(maxEvents = EPIC_SCAN_MAX_MATCHES) {
        if (RENDER_CACHE_ONLY)
            return [];
        try {
            const index = await this.fetchDocument(this.INDEX);
            const ids = new Map();
            const linkRegex = /eventinfo\/(\d+)_[a-z0-9_-]+/gi;
            let m;
            while ((m = linkRegex.exec(index)) !== null) {
                if (ids.has(m[1]))
                    continue;
                ids.set(m[1], `https://livetv.sx/enx/${m[0]}`);
                if (ids.size >= maxEvents)
                    break;
            }
            if (ids.size === 0)
                return [];
            console.log(`[LIVETV] Index -> ${ids.size} event page(s)`);
            const out = new Map();
            const eventList = [...ids.values()];
            const batch = 6;
            for (let i = 0; i < eventList.length; i += batch) {
                await Promise.all(eventList.slice(i, i + batch).map(async (eventUrl) => {
                    try {
                        const eventHtml = await this.fetchDocument(eventUrl, this.INDEX);
                        const { title, players } = this.parseEventPage(eventHtml, eventUrl);
                        // Player hrefs are root-relative; the event page itself names the
                        // serving mirror (livetvNNN.me rotates), fall back to a known one.
                        const mirror = (/https?:\/\/[a-z0-9]*livetv[0-9]+\.me/.exec(eventHtml)?.[0]) || 'https://livetv916.me';
                        for (const player of players.slice(0, 3)) {
                            const abs = player.startsWith('http') ? player.replace(/^https?:\/\/livetv916\.me/, mirror) : new url_1.URL(player, mirror).toString();
                            await this.extractFromPlayer(abs, eventUrl, title, out, 0);
                        }
                    }
                    catch { }
                }));
            }
            const results = [...out.values()];
            console.log(`[LIVETV] Deep-link harvest complete: ${results.length} stream(s)`);
            const working = await EpicSportScraper.validate(results);
            console.log(`[LIVETV] Health-check: ${working.length}/${results.length} stream(s) alive`);
            return working;
        }
        catch (e) {
            console.warn(`[LIVETV] Scan failed: ${e}`);
            return [];
        }
    }
}
function normalizeOverrideKey(value) { return String(value || '').trim().toLowerCase(); }
function loadStreamOverrides() {
    const overrides = {};
    const raw = process.env.STREAM_OVERRIDES;
    if (raw) {
        try {
            Object.assign(overrides, JSON.parse(raw));
        }
        catch (error) {
            console.warn(`[Overrides] Invalid STREAM_OVERRIDES JSON: ${error}`);
        }
    }
    try {
        const file = path_1.default.join(__dirname, 'stream-overrides.json');
        if (fs_1.default.existsSync(file)) {
            Object.assign(overrides, JSON.parse(fs_1.default.readFileSync(file, 'utf8')));
            console.log(`[Overrides] Loaded ${Object.keys(overrides).length} entr(ies) from stream-overrides.json`);
        }
    }
    catch (error) {
        console.warn(`[Overrides] Unable to load stream-overrides.json: ${error}`);
    }
    return overrides;
}
const STREAM_OVERRIDES = loadStreamOverrides();
function applyStreamOverrides(entries) {
    const keys = Object.keys(STREAM_OVERRIDES);
    if (!keys.length)
        return;
    const lookup = new Map(keys.map((key) => [normalizeOverrideKey(key), STREAM_OVERRIDES[key]]));
    let applied = 0;
    for (const entry of entries) {
        for (const candidate of [entry.url, entry.tvgId, entry.tvgId.split('@')[0], entry.title]) {
            const replacement = candidate ? lookup.get(normalizeOverrideKey(candidate)) : undefined;
            if (replacement && /^https?:\/\//i.test(replacement) && replacement !== entry.url) {
                entry.url = replacement;
                applied++;
                break;
            }
        }
    }
    if (applied)
        console.log(`[Overrides] Applied ${applied} stream override(s)`);
}
class ScrapeEngine {
    static playlistCache = new Map();
    static catalogCache = new Map();
    static catalogTTL = CATALOG_TTL_MS;
    static parsePlaylist(content) {
        const entries = [];
        const lines = content.split(/\r?\n/);
        let pending = null;
        for (const rawLine of lines) {
            const line = rawLine.trim();
            if (line.startsWith('#EXTINF:')) {
                const commaIndex = line.lastIndexOf(',');
                const title = commaIndex >= 0 ? line.slice(commaIndex + 1).trim() : 'Live Channel';
                const logo = /tvg-logo="([^"]*)"/.exec(line)?.[1] || '';
                const group = /group-title="([^"]*)"/.exec(line)?.[1] || '';
                const tvgId = /tvg-id="([^"]*)"/.exec(line)?.[1] || '';
                const explicitCountry = /tvg-country="([^"]*)"/.exec(line)?.[1] || '';
                const idCountry = /\.([a-z]{2})@/i.exec(tvgId)?.[1] || '';
                const country = (explicitCountry || idCountry).trim().toLowerCase();
                const userAgent = /http-user-agent="([^"]*)"/.exec(line)?.[1] || '';
                const referer = /http-referrer="([^"]*)"/.exec(line)?.[1] || '';
                pending = { title, logo, group, tvgId, country, userAgent, referer };
            }
            else if (line.startsWith('#EXTVLCOPT:') && pending) {
                const userAgent = /http-user-agent=(.+)$/i.exec(line)?.[1]?.trim();
                const referer = /http-referrer=(.+)$/i.exec(line)?.[1]?.trim();
                if (userAgent)
                    pending.userAgent = userAgent;
                if (referer)
                    pending.referer = referer;
            }
            else if (pending && line && !line.startsWith('#')) {
                entries.push({ ...pending, url: line });
                pending = null;
            }
        }
        return entries;
    }
    static cleanTitle(title) {
        return title.replace(/\s*\[(?:Geo-blocked|Not 24\/7)\]\s*/gi, ' ').replace(/\s*\(\d+[pi]\)\s*$/i, '').replace(/\s+/g, ' ').trim() || 'Live Channel';
    }
    static isPlayable(entry) {
        if (!/^https?:\/\//i.test(entry.url))
            return false;
        if (!/\.m3u8(\?|$)/i.test(entry.url))
            return false;
        if (/\[Geo-blocked\]/i.test(entry.title))
            return false;
        return true;
    }
    static async fetchPlaylist(url, ttlMs = CATALOG_TTL_MS) {
        const cached = this.playlistCache.get(url);
        if (cached && Date.now() - cached.at < ttlMs)
            return cached.entries;
        // RENDER_CACHE_ONLY does NOT block m3u playlist fetches — only JS page scraping.
        try {
            const response = await fetch(url, {
                headers: { 'User-Agent': 'StreamHunt/2.0' },
                signal: AbortSignal.timeout(FETCH_TIMEOUT_MS)
            });
            if (!response.ok)
                throw new Error(`HTTP ${response.status}`);
            const entries = this.parsePlaylist(await response.text());
            this.playlistCache.set(url, { at: Date.now(), entries });
            return entries;
        }
        catch (error) {
            console.warn(`Playlist fetch failed for ${url}: ${error}`);
            return cached?.entries ?? [];
        }
    }
}
class IptvCatalog {
    static snapshot = null;
    static inflight = null;
    static categoryFor(group, title) {
        const value = `${group || ''} ${title || ''}`.toLowerCase();
        if (/\bsport/.test(value))
            return 'SPORTS';
        if (/music|\bradio\b|vevo|\bmtv\b|hits?|\.fm\b/.test(value))
            return 'MUSIC';
        if (/movies?|cinema|films?/.test(value))
            return 'MOVIES';
        if (/series|tv\s*shows?|sitcom|drama|soap/.test(value))
            return 'SERIES';
        if (/\bkids?\b|children|cartoon|animation|baby/.test(value))
            return 'KIDS';
        if (/news|weather|politic/.test(value))
            return 'NEWS';
        if (/documentar|docu|science|histor|discovery|nat\s*geo|nature|wild|animal|educat/.test(value))
            return 'DOCS';
        return 'TV';
    }
    static async load() {
        if (this.snapshot && Date.now() - this.snapshot.at < CATALOG_TTL_MS)
            return this.snapshot.byCategory;
        if (this.inflight)
            return this.inflight;
        this.inflight = this.build().finally(() => { this.inflight = null; });
        return this.inflight;
    }
    static async countryEntries(code) {
        await this.load();
        const key = (code || '').toLowerCase();
        return this.snapshot?.byCountry[key] || [];
    }
    static async listCountries() {
        await this.load();
        const byCountry = this.snapshot?.byCountry || {};
        return Object.entries(byCountry).map(([code, entries]) => ({ code, name: countryName(code), count: entries.length }))
            .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
    }
    static async build() {
        // Always fetch the iptv-org m3u catalog — simple HTTP GET, not heavy JS scraping.
        let entries = await ScrapeEngine.fetchPlaylist('https://iptv-org.github.io/iptv/index.m3u', CATALOG_TTL_MS);
        if (!entries.length) {
            console.warn('Primary catalog unavailable, falling back to category playlists');
            const parts = await Promise.all([
                'https://iptv-org.github.io/iptv/categories/general.m3u',
                'https://iptv-org.github.io/iptv/categories/sports.m3u',
                'https://iptv-org.github.io/iptv/categories/music.m3u'
            ].map((url) => ScrapeEngine.fetchPlaylist(url, CATALOG_TTL_MS)));
            entries = parts.flat();
        }
        applyStreamOverrides(entries);
        const byCategory = { TV: [], SPORTS: [], MUSIC: [], MOVIES: [], SERIES: [], KIDS: [], NEWS: [], DOCS: [] };
        const byCountry = {};
        const seen = new Set();
        for (const entry of entries) {
            if (!ScrapeEngine.isPlayable(entry))
                continue;
            const key = entry.tvgId || entry.url;
            if (seen.has(key))
                continue;
            seen.add(key);
            byCategory[IptvCatalog.categoryFor(entry.group, entry.title)].push(entry);
            if (entry.country && /^[a-z]{2}$/.test(entry.country))
                (byCountry[entry.country] ||= []).push(entry);
        }
        for (const category of Object.keys(byCategory)) {
            if (category === 'SPORTS') {
                byCategory[category].sort((a, b) => { const aOfficial = isOfficialSports(a.title) ? 0 : 1; const bOfficial = isOfficialSports(b.title) ? 0 : 1; if (aOfficial !== bOfficial)
                    return aOfficial - bOfficial; return Number(b.url.startsWith('https')) - Number(a.url.startsWith('https')); });
                continue;
            }
            byCategory[category].sort((a, b) => Number(b.url.startsWith('https')) - Number(a.url.startsWith('https')));
        }
        for (const code of Object.keys(byCountry)) {
            byCountry[code].sort((a, b) => {
                const aOfficial = isOfficialSports(a.title) ? 0 : 1;
                const bOfficial = isOfficialSports(b.title) ? 0 : 1;
                if (aOfficial !== bOfficial)
                    return aOfficial - bOfficial;
                return Number(b.url.startsWith('https')) - Number(a.url.startsWith('https'));
            });
        }
        this.snapshot = { at: Date.now(), byCategory, byCountry };
        console.log(`Catalog loaded: TV=${byCategory.TV.length} SPORTS=${byCategory.SPORTS.length} MUSIC=${byCategory.MUSIC.length} MOVIES=${byCategory.MOVIES.length} SERIES=${byCategory.SERIES.length} KIDS=${byCategory.KIDS.length} NEWS=${byCategory.NEWS.length} DOCS=${byCategory.DOCS.length} countries=${Object.keys(byCountry).length}`);
        return byCategory;
    }
}
const OFFICIAL_SPORTS_NETWORKS = [
    { id: 'tnt', name: 'TNT Sports', patterns: ['tnt sport', 'tntsport', 'tnt'] },
    { id: 'sky', name: 'Sky Sports', patterns: ['sky sport', 'skysport', 'sky sports'] },
    { id: 'espn', name: 'ESPN', patterns: ['espn'] },
    { id: 'bein', name: 'beIN Sports', patterns: ['bein'] },
    { id: 'dazn', name: 'DAZN', patterns: ['dazn'] },
    { id: 'fox', name: 'Fox Sports', patterns: ['fox sport'] },
    { id: 'cbs', name: 'CBS Sports', patterns: ['cbs sport', 'cbs golazo', 'golazo'] },
    { id: 'nbc', name: 'NBC Sports', patterns: ['nbc sport'] },
    { id: 'supersport', name: 'SuperSport', patterns: ['supersport', 'super sport'] },
    { id: 'canal', name: 'Canal+', patterns: ['canal+', 'canal sport', 'canal plus'] },
    { id: 'movistar', name: 'Movistar', patterns: ['movistar'] },
    { id: 'eleven', name: 'Eleven Sports', patterns: ['eleven sport'] },
    { id: 'arena', name: 'Arena Sport', patterns: ['arena sport'] },
    { id: 'sporttv', name: 'Sport TV', patterns: ['sport tv', 'sporttv'] },
    { id: 'premier', name: 'Premier Sports', patterns: ['premier sport'] },
    { id: 'sportsnet', name: 'Sportsnet', patterns: ['sportsnet'] },
    { id: 'tsn', name: 'TSN', patterns: ['tsn'] },
    { id: 'star', name: 'Star Sports', patterns: ['star sport'] },
    { id: 'sony', name: 'Sony Sports', patterns: ['sony sport'] },
    { id: 'willow', name: 'Willow', patterns: ['willow'] },
    { id: 'league', name: 'League Networks', patterns: ['nba tv', 'nfl network', 'mlb network', 'nhl network'] },
    { id: 'golf', name: 'Golf Channel', patterns: ['golf channel'] },
    { id: 'match', name: 'Match TV', patterns: ['match!', 'match tv'] },
    { id: 'viaplay', name: 'Viaplay', patterns: ['viaplay'] },
    { id: 'tudn', name: 'TUDN', patterns: ['tudn'] },
    { id: 'tyc', name: 'TyC Sports', patterns: ['tyc sport'] },
    { id: 'dsports', name: 'DIRECTV Sports', patterns: ['d sports', 'directv sport'] },
    { id: 'paramount', name: 'Paramount+', patterns: ['paramount'] },
    { id: 'peacock', name: 'Peacock', patterns: ['peacock'] },
    { id: 'btsport', name: 'BT Sport', patterns: ['bt sport'] },
    { id: 'setanta', name: 'Setanta Sports', patterns: ['setanta'] },
    { id: 'sportklub', name: 'Sport Klub', patterns: ['sport klub', 'sportklub'] },
    { id: 'maxsport', name: 'Max Sport', patterns: ['max sport'] },
    { id: 'novasport', name: 'Nova Sport', patterns: ['nova sport'] },
    { id: 'vsport', name: 'V Sport', patterns: ['v sport'] },
    { id: 'optus', name: 'Optus Sport', patterns: ['optus sport'] },
    { id: 'ziggo', name: 'Ziggo Sport', patterns: ['ziggo sport'] },
    { id: 'espndeportes', name: 'ESPN Deportes', patterns: ['espn deportes'] },
    { id: 'telemundo', name: 'Telemundo Deportes', patterns: ['telemundo'] },
    { id: 'fifaplus', name: 'FIFA+', patterns: ['fifa+', 'fifa plus'] },
    { id: 'sporting', name: 'Sporting', patterns: ['sporting'] }
];
function matchOfficialNetwork(title) {
    const value = title.toLowerCase();
    // \b guard: 'v sport' must match "V Sport HD" but not "CRTV Sports",
    // 'd sports' must match "D SPORTS" but not "Band Sports", etc.
    return OFFICIAL_SPORTS_NETWORKS.find((network) => network.patterns.some((pattern) => {
        const escaped = pattern.replace(/[.+]/g, '\\$&');
        return new RegExp(`\\b${escaped}`).test(value);
    }));
}
function isOfficialSports(title) { return Boolean(matchOfficialNetwork(title)); }
function collectOfficialSports(entries) {
    const groups = OFFICIAL_SPORTS_NETWORKS.map((network) => ({ id: network.id, name: network.name, channels: [] }));
    const byId = new Map(groups.map((group) => [group.id, group]));
    const seen = new Set();
    for (const entry of entries) {
        if (seen.has(entry.url))
            continue;
        const network = matchOfficialNetwork(entry.title);
        if (!network)
            continue;
        const group = byId.get(network.id);
        if (!group || group.channels.length >= 24)
            continue;
        seen.add(entry.url);
        group.channels.push({ id: `official-${network.id}-${group.channels.length}`, title: ScrapeEngine.cleanTitle(entry.title), thumbnailUrl: entry.logo || '', streamManifestUrl: entry.url, category: 'SPORTS', isLive: true, userAgent: entry.userAgent || '', referer: entry.referer || '' });
    }
    return groups.filter((group) => group.channels.length > 0);
}
const ESPN_LEAGUES = [
    { sport: 'soccer', slug: 'eng.1', label: 'Premier League' }, { sport: 'soccer', slug: 'eng.2', label: 'Championship' },
    { sport: 'soccer', slug: 'sco.1', label: 'Scottish Premiership' }, { sport: 'soccer', slug: 'esp.1', label: 'LaLiga' },
    { sport: 'soccer', slug: 'ita.1', label: 'Serie A' }, { sport: 'soccer', slug: 'ger.1', label: 'Bundesliga' },
    { sport: 'soccer', slug: 'fra.1', label: 'Ligue 1' }, { sport: 'soccer', slug: 'uefa.champions', label: 'Champions League' },
    { sport: 'soccer', slug: 'uefa.europa', label: 'Europa League' }, { sport: 'soccer', slug: 'uefa.nations', label: 'Nations League' },
    { sport: 'soccer', slug: 'usa.1', label: 'MLS' }, { sport: 'soccer', slug: 'mex.1', label: 'Liga MX' },
    { sport: 'soccer', slug: 'bra.1', label: 'Brasileirao' }, { sport: 'soccer', slug: 'arg.1', label: 'Argentine Primera' },
    { sport: 'soccer', slug: 'por.1', label: 'Primeira Liga' }, { sport: 'soccer', slug: 'ned.1', label: 'Eredivisie' },
    { sport: 'soccer', slug: 'tur.1', label: 'Super Lig' }, { sport: 'soccer', slug: 'ind.1', label: 'Indian Super League' },
    { sport: 'soccer', slug: 'aus.1', label: 'A-League' }, { sport: 'soccer', slug: 'jpn.1', label: 'J1 League' },
    { sport: 'soccer', slug: 'kor.1', label: 'K League' }, { sport: 'basketball', slug: 'nba', label: 'NBA' },
    { sport: 'basketball', slug: 'wnba', label: 'WNBA' }, { sport: 'basketball', slug: 'mens-college-basketball', label: 'NCAA Basketball' },
    { sport: 'football', slug: 'nfl', label: 'NFL' }, { sport: 'football', slug: 'college-football', label: 'NCAA Football' },
    { sport: 'baseball', slug: 'mlb', label: 'MLB' }, { sport: 'hockey', slug: 'nhl', label: 'NHL' },
    { sport: 'mma', slug: 'ufc', label: 'UFC' }, { sport: 'tennis', slug: 'atp', label: 'ATP Tour' },
    { sport: 'tennis', slug: 'wta', label: 'WTA Tour' }, { sport: 'racing', slug: 'f1', label: 'Formula 1' },
    { sport: 'golf', slug: 'pga', label: 'PGA Tour' }, { sport: 'rugby', slug: '244293', label: 'Rugby Championship' },
    { sport: 'rugby', slug: '180659', label: 'Six Nations' }, { sport: 'rugby', slug: '271937', label: 'Champions Cup' },
    { sport: 'rugby', slug: '267979', label: 'Premiership Rugby' }, { sport: 'rugby', slug: '270557', label: 'United Rugby Championship' },
    { sport: 'rugby', slug: '242041', label: 'Super Rugby Pacific' }, { sport: 'rugby', slug: '289262', label: 'Major League Rugby' },
    { sport: 'rugby', slug: '289234', label: 'International Rugby' }, { sport: 'cricket', slug: '8039', label: 'Cricket World Cup' }
];
const SPORTS_CACHE_TTL = Number(process.env.SPORTS_CACHE_TTL_MS || 60000);
const GENERIC_WORDS = new Set(['vs', 'v', 'the', 'of', 'a', 'and', 'league', 'cup', 'live', 'game', 'sports', 'sport', 'tv', 'network', 'channel', 'hd', 'sd', 'uhd', 'plus', 'en', 'espanol', 'de', 'la', 'net']);
function normalizeText(value) { return String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim(); }
function channelNumber(value) {
    const cleaned = normalizeText(value).replace(/\b\d{3,4}p\b/g, ' ').replace(/\b(uhd|fhd|hd|sd|4k|8k)\b/g, ' ');
    const tokens = cleaned.split(' ').filter(Boolean);
    for (let index = tokens.length - 1; index >= 0; index--) {
        const match = tokens[index].match(/(\d{1,2})$/);
        if (match)
            return match[1];
    }
    return '';
}
function tokenize(value) { return normalizeText(value).split(' ').filter(Boolean); }
function brandOf(value) { const tokens = tokenize(value).filter((token) => !GENERIC_WORDS.has(token)); return tokens[0] || ''; }
function teamFromCompetitor(competitor) { return { name: competitor?.team?.displayName || 'TBD', shortName: competitor?.team?.abbreviation || '', logo: competitor?.team?.logo || '', score: competitor?.score ?? '', winner: Boolean(competitor?.winner) }; }
// --- SIMILARITY ENGINE ---
// Grades how well a stream source title matches an event so *any* source
// (known networks or unknown scraped pages) can be attached to the right match:
//   both teams exact      -> 100+
//   one team + competition -> 60+
//   competition only      -> 25 (filler, used only when an event has no servers)
const LEAGUE_ALIASES = [
    [/\bepl\b|english premier/, 'premier league'],
    [/\bucl\b|champions/, 'champions league'],
    [/\buel\b|europa/, 'europa league'],
    [/la liga|laliga|spanish/, 'laliga'],
    [/serie a/, 'serie a'],
    [/bundesliga|german/, 'bundesliga'],
    [/ligue 1|french/, 'ligue 1'],
    [/eredivisie|dutch/, 'eredivisie'],
    [/brasileir/, 'brasileirao'],
    [/\bmls\b|major league soccer/, 'mls'],
    [/\bnba\b/, 'nba'],
    [/\bwnba\b/, 'wnba'],
    [/\bnfl\b/, 'nfl'],
    [/\bmlb\b/, 'mlb'],
    [/\bnhl\b/, 'nhl'],
    [/\bufc\b/, 'ufc'],
    [/\batp\b/, 'atp'],
    [/\bwta\b/, 'wta'],
    [/\bf1\b|formula/, 'formula 1'],
    [/cricket|odi|t20/, 'cricket'],
    [/world cup/, 'world cup'],
    [/super lig|turkish/, 'super lig'],
    [/scottish/, 'scottish premiership']
];
function teamMatchScore(text, team) {
    if (!team)
        return 0;
    const full = normalizeText(team.name || '');
    const short = normalizeText(team.shortName || '');
    if (!full && !short)
        return 0;
    if (full && text.includes(full))
        return 10;
    // Abbreviations must match as whole tokens only — ESPN 3-letter codes
    // ('BAT', 'PAR', 'ILL') must never prefix-match unrelated words.
    const hasToken = (needle) => new RegExp(`\\b${needle}\\b`).test(text);
    if (short && short.length >= 3 && hasToken(short))
        return 7;
    const words = full.split(' ').filter((w) => w.length > 3 && !GENERIC_WORDS.has(w));
    if (words.length) {
        const hits = words.filter((w) => text.includes(w)).length;
        if (hits === words.length)
            return 9;
        if (hits >= 2)
            return 6;
        if (hits === 1)
            return 3;
    }
    return 0;
}
// Detect the sport a source title belongs to so competition-only fillers
// never attach a cricket page to a football event (football==soccer).
// Soccer and (American) football must be distinct: NFL event must not
// accept a soccer channel and vice versa. Unknown -> '' (generic feed,
// allowed as network-coverage fallback).
function sportContext(text) {
    const value = normalizeText(text);
    if (/cricket|odi|t20/.test(value))
        return 'cricket';
    if (/\bdarts\b/.test(value))
        return 'darts';
    if (/snooker|billiard/.test(value))
        return 'cue';
    if (/\bnfl\b|american football|college football/.test(value))
        return 'americanfootball';
    if (/\bfootball\b|\bsoccer\b|laliga|serie a|bundesliga|ligue 1|premier league|eredivisie|brasileir|\bepl\b|\bmls\b/.test(value))
        return 'football';
    if (/basketball|\bnba\b|\bwnba\b|ncaa/.test(value))
        return 'basketball';
    if (/rugby|six nations|champions cup/.test(value))
        return 'rugby';
    if (/\bmlb\b|baseball/.test(value))
        return 'baseball';
    if (/\bnhl\b|ice hockey|hockey/.test(value))
        return 'icehockey';
    if (/mma|\bufc\b|fight|boxing|combat|wrestling|wwe/.test(value))
        return 'mma';
    if (/tennis|\batp\b|\bwta\b/.test(value))
        return 'tennis';
    if (/golf|pga/.test(value))
        return 'golf';
    if (/\bf1\b|formula|motogp|nascar|racing/.test(value))
        return 'racing';
    if (/cycling|velo|tour de france/.test(value))
        return 'cycling';
    if (/volleyball/.test(value))
        return 'volleyball';
    if (/handball/.test(value))
        return 'handball';
    return '';
}
// ESPN event sport -> sportContext value it is allowed to accept.
const EVENT_SPORT_CONTEXT = {
    soccer: 'football',
    football: 'americanfootball',
    basketball: 'basketball',
    baseball: 'baseball',
    hockey: 'icehockey',
    mma: 'mma',
    tennis: 'tennis',
    racing: 'racing',
    golf: 'golf',
    rugby: 'rugby',
    cricket: 'cricket'
};
function leagueMatchScore(text, event) {
    const league = normalizeText(event.league);
    if (league && text.includes(league))
        return 8;
    for (const [alias, name] of LEAGUE_ALIASES) {
        if (alias.test(text) && (league.includes(name) || (league.length >= 6 && name.includes(league))))
            return 6;
    }
    const tokens = league.split(' ').filter((t) => t.length > 2 && !GENERIC_WORDS.has(t));
    if (tokens.length && tokens.some((t) => text.includes(t)))
        return 4;
    const sport = normalizeText(event.sport);
    if (sport && sport.length > 2 && text.includes(sport))
        return 3;
    return 0;
}
function epicEventScore(title, event) {
    const text = normalizeText(title);
    if (!text || text.length < 4)
        return 0;
    const home = teamMatchScore(text, event.homeTeam);
    const away = teamMatchScore(text, event.awayTeam);
    const league = leagueMatchScore(text, event);
    // Match only when both teams are identified, or at least one team + the league
    if (home > 0 && away > 0)
        return 100 + home + away;
    if (Math.max(home, away) > 0 && league > 0)
        return 60 + Math.max(home, away) + league;
    // Never leak unrelated matches just because of generic league/competition names
    return 0;
}
// FIXTURE GUARDS — a scraped feed whose page title names a DIFFERENT fixture
// must never be attached to the card. Three failure modes made cards show one
// match while the player aired another:
//   1. youth/women/reserve sides of the same club ("Arsenal Women", "U21")
//   2. highlights/replays of old matches between the same clubs
//   3. a different competition between the same two clubs (FA Cup vs league)
function fixtureMismatch(title, event) {
    const text = normalizeText(title);
    if (!text)
        return true;
    const eventText = normalizeText(`${event.homeTeam.name} ${event.awayTeam.name} ${event.league}`);
    const junior = /\b(women|womens|ladies|femenil|femenino|feminino|u1[6-9]|u2[0-3]|under 2[0-3]|reserves|academy|youth|b team|second team)\b/;
    if (junior.test(text) && !junior.test(eventText))
        return true;
    if (/\b(highlights?|replays?|extended|full match|condensed)\b/.test(text))
        return true;
    return false;
}
// Competition contradiction: only when BOTH the stream title and the event
// league name a specific competition and the two differ (e.g. stream says
// "Champions League" while the card is a Premier League fixture).
function competitionContradiction(title, event) {
    const text = normalizeText(title);
    const league = normalizeText(event.league);
    const aliasHits = (value) => LEAGUE_ALIASES.filter(([alias]) => alias.test(value)).map(([, name]) => name);
    const titleComps = aliasHits(text);
    const eventComps = aliasHits(league);
    if (!titleComps.length || !eventComps.length)
        return false;
    return !titleComps.some((name) => eventComps.includes(name));
}
const MISSING_LIVE_CACHE_KEY = 'sports:missing_live';
const MISSING_LIVE_SCOUT_COOLDOWN_MS = 30_000;
let lastMissingLive = [];
let lastMissingLiveNotifyAt = 0;
/** Collect ongoing live matches that currently have no attached streams. */
function collectMissingLiveMatches(events) {
    const out = [];
    for (const event of events) {
        if (!event || event.state !== 'in')
            continue;
        // A card with only unverified links still needs another scout pass, but keep
        // those links attached so the frontend can expose them per match.
        if (Array.isArray(event.streams) && event.streams.some((stream) => stream && stream.verified !== false && Boolean(stream.streamManifestUrl || stream.url)))
            continue;
        out.push({
            id: event.id,
            name: event.name,
            shortName: event.shortName,
            sport: event.sport,
            league: event.league,
            leagueSlug: event.leagueSlug,
            home: event.homeTeam?.name || '',
            away: event.awayTeam?.name || '',
            broadcasts: Array.isArray(event.broadcasts) ? event.broadcasts : [],
            espnUrl: event.espnUrl || '',
            status: event.status || '',
            startTime: event.startTime || '',
        });
        if (out.length >= 25)
            break;
    }
    return out;
}
/**
 * Record live matches missing streams and wake the external scout so it can
 * hunt for streams matching those live fixtures.
 */
async function notifyScoutMissingLive(events, source) {
    const missing = collectMissingLiveMatches(events);
    lastMissingLive = missing;
    try {
        void cacheSet(MISSING_LIVE_CACHE_KEY, JSON.stringify(missing), 300);
    }
    catch { }
    if (!missing.length)
        return missing;
    const now = Date.now();
    if (now - lastMissingLiveNotifyAt < MISSING_LIVE_SCOUT_COOLDOWN_MS)
        return missing;
    const secret = String(process.env.SCOUT_SECRET || process.env.WORKER_SECRET || '').trim();
    const scoutUrls = [...new Set([
            String(process.env.SCOUT_URL || 'https://streamhunt-scout.curlwet.workers.dev/run').trim(),
            String(process.env.FOOTBALL_SCOUT_URL || 'https://streamhunt-football.simiyumacdonald1.workers.dev/run').trim(),
        ].filter(Boolean))];
    if (!scoutUrls.length || !secret)
        return missing;
    lastMissingLiveNotifyAt = now;
    console.log(`[SCOUT] ${missing.length} live match(es) have no verified stream (${source}) — notifying ${scoutUrls.length} scraper(s)`);
    for (const scoutUrl of scoutUrls) {
        void fetch(scoutUrl, {
            method: 'POST',
            headers: {
                'x-worker-secret': secret,
                'content-type': 'application/json',
                'user-agent': 'streamhunt-backend-missing-live/1.0',
            },
            body: JSON.stringify({
                reason: 'missing_live',
                source,
                count: missing.length,
                missing,
            }),
            signal: AbortSignal.timeout(15_000),
        }).catch((err) => {
            console.warn(`[SCOUT] Missing-live notify failed: ${err}`);
        });
    }
    return missing;
}
// Multi-server watch options: attach EpicSport deep-linked streams to the events
// they belong to (graded similarity — team names, abbreviations, league aliases),
// so one match exposes several servers, including from unknown scraped sources.
async function mergeEpicServers(events) {
    if (!events.length)
        return;
    let epicEntries = [];
    try {
        epicEntries = await loadEpicEntries(60);
        if (!epicEntries.length) {
            void EpicSportScraper.scrape(EPIC_SCAN_MAX_MATCHES)
                .then((found) => { if (found.length)
                return EpicPool.merge(found); })
                .catch(() => { });
        }
    }
    catch {
        return;
    }
    if (!epicEntries.length)
        return;
    let added = 0;
    for (const event of events) {
        for (const [index, entry] of epicEntries.entries()) {
            if (!entry.url || isStreamDead(entry.url) || isQuarantined(entry.url))
                continue;
            if (event.streams.some((s) => s.streamManifestUrl === entry.url))
                continue;
            // Card honesty: attach scraped feeds ONLY when the page title names the exact
            // fixture on the card — both teams present, no junior/replay variant, and no
            // different competition between the same clubs.
            if (fixtureMismatch(entry.title, event) || competitionContradiction(entry.title, event))
                continue;
            const score = epicEventScore(entry.title, event);
            // Require BOTH teams verified (100+). One-team+league matches (60+) attached
            // other fixtures of the same club — the "card says A, stream shows B" bug.
            const minScore = 100;
            if (score < minScore)
                continue;
            event.streams.push({ id: `${event.id}-epic-${index}`, title: entry.title || 'EpicSport Server', thumbnailUrl: '', streamManifestUrl: entry.url, userAgent: entry.userAgent || '', referer: entry.referer || '', server: 'Epic', verified: true });
            added++;
        }
        if (event.streams.length > 1)
            event.streams.sort((a, b) => Number((b.server || '') === 'Epic') - Number((a.server || '') === 'Epic'));
    }
    if (added)
        console.log(`[Sports] Attached ${added} EpicSport server option(s) to events by similarity match`);
}
// =====================================================
// SPORTHUNT SPORTS STREAMING PLATFORM REGISTRY
// =====================================================
const PLATFORMS = [
    // EpicSport Family
    { name: 'epicsport', base: 'https://epicsport.me', path: '', pattern: /play\.php\?id=/, generic: true },
    { name: 'epicsport-live', base: 'https://epicsport.live', path: '', pattern: /play\.php\?id=/, generic: true },
    { name: 'epicsport-hd', base: 'https://epicsport-hd.com', path: '', pattern: /play\.php\?id=/, generic: true },
    // SportRime
    { name: 'sportrime', base: 'https://www.sportrime.tv', path: '', pattern: /\/embed-[^.]+\.html/, generic: true },
    // VIPLeague
    { name: 'vipleague', base: 'https://www.vipleague.im', path: 'watch', pattern: /\/watch\//, generic: true },
    { name: 'vipleague-live', base: 'https://vipleaguelive.com', path: '', pattern: /\/live\//, generic: true },
    // SportSurge
    { name: 'sportsurge', base: 'https://sportsurge.net', path: 'games', pattern: /\/games\/.+/, generic: true },
    { name: 'sportsurge-clone', base: 'https://sportsurge.gg', path: 'games', pattern: /\/games\/.+/, generic: true },
    // Cricket and Soccer
    { name: 'cricfree', base: 'https://www.cricfree.cc', path: 'cricket', pattern: /\/cricket\//, generic: true },
    { name: 'cricfree-soccer', base: 'https://www.cricfree.cc', path: 'soccer', pattern: /\/soccer\//, generic: true },
    // StreamEast
    { name: 'streameast', base: 'https://streameast.us', path: '', pattern: /\/live\//, generic: true },
    { name: 'streameast-clone', base: 'https://www.streameast.co', path: '', pattern: /\/live\//, generic: true },
    // 1TimeStream
    { name: '1times', base: 'https://www.1times.tv', path: '', pattern: /\/live\//, generic: true },
    // FirstRow Sports
    { name: 'firstrow', base: 'https://www.firstrowsports.tv', path: '', pattern: /\/watch\//, generic: true },
    // Livesport
    { name: 'livesport', base: 'https://www.livesport.tv', path: '', pattern: /\/tv\//, generic: true },
    // MeWatch
    { name: 'mewatch', base: 'https://mewatch.asia', path: 'live', pattern: /\/live\//, generic: true },
    // HotStar
    { name: 'hotstar', base: 'https://www.hotstar.com', path: 'in/sports/cricket', pattern: /\/in\/sports\//, generic: true },
    // Sporty
    { name: 'sporty', base: 'https://sportytrader.com', path: 'live', pattern: /\/live\//, generic: true },
    // Bet365
    { name: 'bet365', base: 'https://www.bet365.com', path: 'sport', pattern: /\/sport\/.+/, generic: true },
    // YouTube Sports
    { name: 'youtube-sports', base: 'https://www.youtube.com', path: 'hashtag/sports', pattern: /\/watch\?/, generic: true },
    // Generic fallbacks
    { name: 'generic-sports', base: 'https://www.sport-tv-stream.net', path: '', pattern: /\/tv\//, generic: true },
    { name: 'generic-bet', base: 'https://www.bet365.com', path: 'sport', pattern: /\/sport\/.+/, generic: true },
    { name: 'generic-vip', base: 'https://www.vipleague.tv', path: '', pattern: /\/watch\//, generic: true }
];
// Identify which registered platform owns a URL.
function findSportsPlatform(rawUrl) {
    try {
        const url = new url_1.URL(rawUrl);
        return PLATFORMS.find(platform => {
            const base = new url_1.URL(platform.base);
            return (url.hostname.toLowerCase() === base.hostname.toLowerCase() &&
                platform.pattern.test(url.pathname + url.search));
        }) || null;
    }
    catch {
        return null;
    }
}
// Validate and classify publicly accessible HTTPS source URLs.
function classifySportsSource(rawUrl) {
    const platform = findSportsPlatform(rawUrl);
    if (!platform)
        return null;
    return {
        platform: platform.name,
        url: rawUrl,
        generic: platform.generic,
        type: /\.m3u8(?:$|\?)/i.test(rawUrl)
            ? 'hls'
            : /\.mpd(?:$|\?)/i.test(rawUrl)
                ? 'dash'
                : 'embed'
    };
}
class SportsFinder {
    static cache = new Map();
    static normalizeEvent(raw, league) {
        const competition = raw?.competitions?.[0] || {};
        const competitors = competition.competitors || [];
        const home = competitors.find((item) => item.homeAway === 'home') || competitors[0];
        const away = competitors.find((item) => item.homeAway === 'away') || competitors[1];
        const status = competition.status?.type || raw?.status?.type || {};
        const broadcasts = Array.from(new Set([...(competition.broadcasts || []).flatMap((item) => item.names || []), ...(competition.geoBroadcasts || []).map((item) => item.media?.shortName).filter(Boolean)]));
        const state = ['pre', 'in', 'post'].includes(status.state) ? status.state : 'pre';
        const espnLink = (raw?.links || []).find((link) => link.href)?.href || `https://www.espn.com/${league.slug}`;
        return { id: String(raw?.id || `${league.slug}-${raw?.date || Date.now()}`), sport: league.sport, league: league.label, leagueSlug: league.slug, name: raw?.name || `${home?.team?.displayName || 'TBD'} vs ${away?.team?.displayName || 'TBD'}`, shortName: raw?.shortName || '', homeTeam: teamFromCompetitor(home), awayTeam: teamFromCompetitor(away), state, status: status.shortDetail || status.detail || 'Scheduled', startTime: raw?.date || competition.date || '', venue: competition.venue?.fullName || raw?.venue?.fullName || '', broadcasts, espnUrl: espnLink, streams: [], streamMatch: 'none' };
    }
    static async fetchLeague(league, dateSuffix) {
        const url = `https://site.api.espn.com/apis/site/v2/sports/${league.sport}/${league.slug}/scoreboard${dateSuffix}`;
        const response = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
        if (!response.ok)
            throw new Error(`HTTP ${response.status}`);
        const json = await response.json();
        return (json.events || []).map((event) => SportsFinder.normalizeEvent(event, league));
    }
    static async getEvents(date, forceLive = false) {
        const normalizedDate = date && /^\d{8}$/.test(date) ? date : '';
        const cacheKey = normalizedDate || 'today';
        const cached = this.cache.get(cacheKey);
        if (!forceLive && cached && Date.now() - cached.at < SPORTS_CACHE_TTL)
            return cached.events;
        if (RENDER_CACHE_ONLY && !forceLive) {
            const raw = await cacheGet(`warm:sports_events:${cacheKey}`);
            const events = raw ? JSON.parse(raw) : [];
            if (events.length) {
                this.cache.set(cacheKey, { at: Date.now(), events });
                return events;
            }
            // No cached sports data — fall through to ESPN API fetch (simple HTTP, not JS scraping).
        }
        const dateSuffix = normalizedDate ? `?dates=${normalizedDate}` : '';
        const results = await Promise.allSettled(ESPN_LEAGUES.map((league) => SportsFinder.fetchLeague(league, dateSuffix)));
        const events = [];
        const seen = new Set();
        for (const result of results) {
            if (result.status !== 'fulfilled')
                continue;
            for (const event of result.value) {
                if (seen.has(event.id))
                    continue;
                seen.add(event.id);
                events.push(event);
            }
        }
        const stateOrder = { in: 0, pre: 1, post: 2 };
        events.sort((a, b) => { const byState = stateOrder[a.state] - stateOrder[b.state]; if (byState !== 0)
            return byState; return a.startTime.localeCompare(b.startTime); });
        this.cache.set(cacheKey, { at: Date.now(), events });
        return events;
    }
    static matchesQuery(event, query) {
        const tokens = tokenize(query).filter((token) => token !== 'vs' && token !== 'v');
        if (!tokens.length)
            return true;
        const words = tokenize([event.name, event.homeTeam.name, event.homeTeam.shortName, event.awayTeam.name, event.awayTeam.shortName, event.league, event.broadcasts.join(' ')].join(' '));
        return tokens.every((token) => words.some((word) => word === token || word.startsWith(token)));
    }
    static async attachStreams(events) {
        const catalog = await IptvCatalog.load();
        const pool = [...catalog.SPORTS.map((entry) => ({ entry, sports: true })), ...catalog.TV.map((entry) => ({ entry, sports: false }))];
        const index = pool.map(({ entry, sports }) => {
            const text = normalizeText(`${entry.title} ${entry.group || ''}`);
            const network = matchOfficialNetwork(entry.title) || matchOfficialNetwork(entry.group || '');
            return { entry, text, network: network?.id || '', sports: sports || /sport/.test(text), https: entry.url.startsWith('https') };
        });
        const leagueTokensFor = (league) => tokenize(league).filter((token) => token.length > 1 && !GENERIC_WORDS.has(token));
        const enriched = events.map((event) => {
            const brands = Array.from(new Set(event.broadcasts.map(brandOf).filter(Boolean)));
            // Resolve the event's broadcast names to catalog network ids. ESPN often
            // writes short names ("Fox", "USA Net") that don't hit a full pattern, so
            // fall back to matching the brand token against network ids/patterns.
            const preferredNetworks = new Set();
            for (const name of event.broadcasts) {
                const id = matchOfficialNetwork(name)?.id;
                if (id) {
                    preferredNetworks.add(id);
                    continue;
                }
                const brand = brandOf(name);
                if (!brand)
                    continue;
                const brandHit = OFFICIAL_SPORTS_NETWORKS.find((n) => n.id === brand || n.patterns.some((p) => normalizeText(p).split(' ')[0] === brand));
                if (brandHit)
                    preferredNetworks.add(brandHit.id);
            }
            const leagueTokens = leagueTokensFor(event.league);
            const broadcastNames = event.broadcasts.map((name) => normalizeText(name)).filter(Boolean);
            const broadcastNumbers = event.broadcasts.map(channelNumber).filter(Boolean);
            const eventContext = EVENT_SPORT_CONTEXT[event.sport] || '';
            let scored = index.map(({ entry, text, network, sports, https }) => {
                const entryTitle = normalizeText(ScrapeEngine.cleanTitle(entry.title));
                // Cross-sport guard: a channel that is clearly airing a different sport
                // (e.g. "DAZN Darts" on an NBA card) must never be attached — this is what
                // made team-vs-team cards play unrelated content.
                const entryContext = sportContext(text);
                if (entryContext && eventContext && entryContext !== eventContext)
                    return { entry, score: 0, tier: 0 };
                // News channels (Fox Sports News, Sky Sports News, ...) air studio talk,
                // never the fixture — attaching them guaranteed a wrong-match player.
                if (/\bnews\b/.test(entryTitle))
                    return { entry, score: 0, tier: 0 };
                let score = 0;
                if (network && preferredNetworks.has(network))
                    score += 100;
                if (entryTitle && broadcastNames.includes(entryTitle))
                    score += 200;
                if (sports && brands.some((brand) => text.includes(brand)))
                    score += 40;
                if (sports && broadcastNames.some((name) => text.includes(name)))
                    score += 30;
                if (sports && leagueTokens.some((token) => text.includes(token)))
                    score += 25;
                if (entryContext && entryContext === eventContext)
                    score += 40;
                if (sports) {
                    const entryNumber = channelNumber(entry.title);
                    // A channel number that does not match the broadcast number = a channel
                    // airing a different programme (Sky Sports Football vs Main Event).
                    if (broadcastNumbers.length && entryNumber && !broadcastNumbers.includes(entryNumber))
                        return { entry, score: 0, tier: 0 };
                    else if (broadcastNumbers.length && !entryNumber)
                        score -= 25;
                }
                if (score > 0 && https)
                    score += 2;
                if (score > 0 && entry.logo)
                    score += 1;
                // Tier ordering: exact broadcast-name hits first, then sport-relevant
                // channels, then generic network feeds (brand-only matches).
                const tier = entryTitle && broadcastNames.includes(entryTitle) ? 3 : entryContext ? 2 : 1;
                return { entry, score, tier };
            }).filter((item) => item.score > 0).sort((a, b) => (b.tier - a.tier) || (b.score - a.score));
            for (const { entry } of scored.slice(0, 24))
                enqueueStreamProbe(entry.url);
            // Resilience: never drop a stream just because the background probe has not
            // finished yet — only drop confirmed-dead ones. The player's fallback chain
            // and the dead-stream cache handle the rest, so every event always shows servers.
            scored = scored.filter(({ entry }) => !isStreamDead(entry.url));
            let mode = 'none';
            // Max score, NOT scored[0]: the list is sorted tier-first, so the head can
            // be a weaker tier-2 item while the strongest broadcaster hit sits lower.
            const bestScore = scored.reduce((max, item) => Math.max(max, item.score), 0);
            // Verified broadcaster channels ONLY. League-only matches (score 30-99)
            // attached generic sports channels that air whatever is live — a different
            // match than the card promised. If the event's own broadcast networks
            // (from ESPN) are not in the catalog, the card shows "No stream yet"
            // instead of a wrong match.
            // BUT: For live matches (state === 'in'), lower the threshold to 50 so they
            // at least get some streams attached, even if not perfect broadcaster matches.
            const isLiveMatch = event.state === 'in';
            const threshold = isLiveMatch ? 50 : 100;
            if (bestScore >= threshold) {
                mode = 'broadcaster';
                // Mode applies to EVERY attached stream, not just the best one: channels
                // with weaker evidence (context-only scores like "Sky Sports NFL" on an
                // NCAA card) air different fixtures and must not ride along.
                scored = scored.filter((item) => item.score >= threshold);
            }
            else {
                scored = [];
            }
            const streams = [];
            const seen = new Set();
            // Cap channels per network so one brand (e.g. every DAZN regional feed)
            // cannot flood a card with lookalike options — leave room for others.
            const MAX_PER_NETWORK = 3;
            const networkCount = new Map();
            for (const { entry, tier } of scored) {
                if (seen.has(entry.url))
                    continue;
                const entryNetwork = matchOfficialNetwork(ScrapeEngine.cleanTitle(entry.title))?.id || matchOfficialNetwork(entry.group || '')?.id || '';
                if (entryNetwork) {
                    const count = networkCount.get(entryNetwork) || 0;
                    if (count >= MAX_PER_NETWORK)
                        continue;
                    networkCount.set(entryNetwork, count + 1);
                }
                seen.add(entry.url);
                const channelTitle = ScrapeEngine.cleanTitle(entry.title);
                // verified: the channel title exactly equals a broadcast name from ESPN
                // (tier 3) — the strongest signal the channel is airing THIS match.
                // Network-variant feeds keep verified:false so the player warns honestly.
                streams.push({ id: `${event.id}-stream-${streams.length}`, title: channelTitle, thumbnailUrl: entry.logo || '', streamManifestUrl: entry.url, userAgent: entry.userAgent || '', referer: entry.referer || '', server: matchOfficialNetwork(channelTitle)?.name || 'IPTV', verified: tier === 3 });
                if (streams.length >= 16)
                    break;
            }
            streams.sort((a, b) => Number(isStreamDead(a.streamManifestUrl)) - Number(isStreamDead(b.streamManifestUrl)));
            return { ...event, streams, streamMatch: streams.length ? mode : 'none' };
        });
        await mergeEpicServers(enriched);
        return enriched;
    }
}
class IptvCatalogProvider {
    id;
    category;
    limit;
    constructor(id, category, limit) {
        this.id = id;
        this.category = category;
        this.limit = limit;
    }
    async fetch() {
        const catalog = await IptvCatalog.load();
        const entries = catalog[this.category] || [];
        return entries.slice(0, this.limit).map((entry, index) => ({
            id: `${this.id}-${index}`,
            category: this.category,
            title: ScrapeEngine.cleanTitle(entry.title),
            description: `${entry.group || this.category} • Live`,
            thumbnailUrl: entry.logo || '',
            streamManifestUrl: entry.url,
            isLive: true,
            country: entry.country || '',
            countryName: countryName(entry.country || ''),
            userAgent: entry.userAgent || '',
            referer: entry.referer || ''
        }));
    }
}
async function getAllLiveSections() {
    const cacheKey = `live_sections_v6_categories_${STREAMS_PER_CATEGORY}`;
    const warmKey = `warm:live_sections_v6_${STREAMS_PER_CATEGORY}`;
    const cached = await cacheGet(cacheKey);
    if (cached) {
        try {
            return visibleLiveSections(JSON.parse(cached));
        }
        catch (e) {
            console.warn(`Invalid cached payload, rebuilding: ${e}`);
        }
    }
    // Durable warm copy (long TTL): after a restart/spin-down the fresh cache is
    // gone — serve the last known-good payload instantly and refresh underneath.
    const warm = await cacheGet(warmKey);
    if (warm) {
        try {
            const sections = visibleLiveSections(JSON.parse(warm));
            if (await acquireWarmLock('live_sections', 300)) {
                void getAllLiveSectionsFresh(warmKey).catch((e) => console.warn(`Background section rebuild failed: ${e}`));
            }
            return sections;
        }
        catch (e) {
            console.warn(`Invalid warm payload, rebuilding: ${e}`);
        }
    }
    // No warm cache found — build fresh from iptv-org m3u (simple HTTP, allowed on Render).
    return getAllLiveSectionsFresh(warmKey);
}
async function getAllLiveSectionsFresh(warmKey) {
    const cacheKey = `live_sections_v6_categories_${STREAMS_PER_CATEGORY}`;
    const providers = [
        new IptvCatalogProvider('tv', 'TV', STREAMS_PER_CATEGORY),
        new IptvCatalogProvider('sports', 'SPORTS', STREAMS_PER_CATEGORY),
        new IptvCatalogProvider('music', 'MUSIC', STREAMS_PER_CATEGORY),
        new IptvCatalogProvider('movies', 'MOVIES', 60),
        new IptvCatalogProvider('series', 'SERIES', 60),
        new IptvCatalogProvider('kids', 'KIDS', 40),
        new IptvCatalogProvider('news', 'NEWS', 60),
        new IptvCatalogProvider('docs', 'DOCS', 40)
    ];
    const results = await Promise.allSettled(providers.map((provider) => { console.log(`Fetching from ${provider.id}...`); return provider.fetch(); }));
    const sections = [];
    results.forEach((result, index) => {
        if (result.status === 'fulfilled') {
            sections.push(...result.value);
        }
        else {
            console.error(`Provider ${providers[index].id} failed: ${result.reason}`);
        }
    });
    const sectionsJson = JSON.stringify(sections);
    await cacheSet(cacheKey, sectionsJson, SECTION_CACHE_TTL);
    // Persist a long-lived warm copy so restarts/spin-downs boot hot.
    await cacheSet(warmKey, sectionsJson, 6 * 3600);
    return visibleLiveSections(sections);
}
// --- TCP SOCKET ENGINE (NEW) ---
class TcpSocketEngine {
    static tcpServer = null;
    static clients = new Set();
    static async start() {
        if (this.tcpServer)
            return;
        this.tcpServer = net_1.default.createServer((socket) => {
            console.log('[TCP] New client connected');
            this.clients.add(socket);
            socket.on('data', (chunk) => {
                try {
                    const msg = chunk.toString().trim();
                    if (msg === 'GET SPORTS') {
                        this.broadcastSports();
                    }
                    else if (msg === 'GET LIVE') {
                        this.broadcastLive();
                    }
                    else {
                        socket.write(JSON.stringify({ status: 'ready', commands: ['GET LIVE', 'GET SPORTS'] }));
                    }
                }
                catch (e) {
                    console.error('[TCP] Data parse error', e);
                }
            });
            socket.on('error', (err) => {
                console.error('[TCP] Client error:', err);
            });
            socket.on('end', () => {
                console.log('[TCP] Client disconnected');
                this.clients.delete(socket);
            });
        });
        // A TCP bind failure (e.g. port reserved by the host platform) must never
        // take down the HTTP server — log it and keep the TCP engine disabled.
        this.tcpServer.on('error', (err) => {
            console.error(`[TCP] Engine disabled: ${err.message}`);
            this.tcpServer = null;
            this.clients.clear();
        });
        this.tcpServer.listen(TCP_PORT, '0.0.0.0', () => {
            console.log(`[TCP] StreamHunt TCP Engine listening on port ${TCP_PORT}`);
        });
    }
    static async broadcastLive() {
        try {
            const sections = await getAllLiveSections();
            const payload = JSON.stringify({ type: 'live-sections', data: sections });
            for (const client of this.clients) {
                client.write(`${payload}\n`);
            }
        }
        catch (e) {
            console.error('[TCP] Broadcast failed:', e);
        }
    }
    static async broadcastSports() {
        try {
            const events = await SportsFinder.getEvents();
            const payload = JSON.stringify({ type: 'sports-events', data: events });
            for (const client of this.clients) {
                client.write(`${payload}\n`);
            }
        }
        catch (e) {
            console.error('[TCP] Broadcast failed:', e);
        }
    }
}
// --- PROXY ATTEMPT UTILS ---
const PROXY_USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Mobile/15E148 Safari/604.1',
    'VLC/3.0.20 LibVLC/3.0.20',
    'Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36'
];
// --- DEAD STREAM CACHE ---
// Only permanent upstream failures (404/410/451) are cached, so UA-gated streams
// that merely returned 403 are still retried normally on the next request.
const DEAD_STREAM_TTL_MS = Number(process.env.DEAD_STREAM_TTL_MS || 5 * 60 * 1000);
// A stream the user is actively watching (verified seconds ago) that suddenly
// 404s is usually a token rotation or CDN blip — if it dies for the full TTL,
// the session dies with it. Recently-verified streams get a short TTL instead.
const DEAD_STREAM_SESSION_TTL_MS = Number(process.env.DEAD_STREAM_SESSION_TTL_MS || 30 * 1000);
const deadStreams = new Map();
const verifiedStreams = new Map();
const streamProbeQueue = [];
const queuedStreamProbes = new Set();
const STREAM_PROBE_CONCURRENCY = Number(process.env.STREAM_PROBE_CONCURRENCY || 6);
const STREAM_PROBE_TIMEOUT_MS = Number(process.env.STREAM_PROBE_TIMEOUT_MS || 7000);
let activeStreamProbes = 0;
function shouldCacheDead(status) { return status === 404 || status === 410 || status === 451; }
function markStreamDead(url, status, reason) {
    if (!shouldCacheDead(status))
        return;
    verifiedStreams.delete(url);
    if (deadStreams.size > 2000) {
        const now = Date.now();
        for (const [key, value] of deadStreams)
            if (now - value.at > DEAD_STREAM_TTL_MS)
                deadStreams.delete(key);
        if (deadStreams.size > 4000)
            deadStreams.clear();
    }
    const verifiedAt = verifiedStreams.get(url);
    const activeSession = Boolean(verifiedAt && Date.now() - verifiedAt < 2 * 60 * 1000);
    deadStreams.set(url, { at: Date.now(), status, reason, ttl: activeSession ? DEAD_STREAM_SESSION_TTL_MS : undefined });
}
function markStreamAlive(url) { if (deadStreams.delete(url))
    console.log(`[Health] Stream recovered: ${url}`); }
function markStreamVerified(url) {
    markStreamAlive(url);
    if (verifiedStreams.size > 10000) {
        const cutoff = Date.now() - DEAD_STREAM_TTL_MS;
        for (const [key, at] of verifiedStreams)
            if (at < cutoff)
                verifiedStreams.delete(key);
    }
    verifiedStreams.set(url, Date.now());
}
function deadStreamState(url) {
    const state = deadStreams.get(url);
    if (!state)
        return null;
    if (Date.now() - state.at > (state.ttl || DEAD_STREAM_TTL_MS)) {
        deadStreams.delete(url);
        return null;
    }
    return state;
}
function isStreamDead(url) { return Boolean(deadStreamState(url)); }
function isStreamVerified(url) {
    const checkedAt = verifiedStreams.get(url);
    if (!checkedAt)
        return false;
    if (Date.now() - checkedAt > DEAD_STREAM_TTL_MS) {
        verifiedStreams.delete(url);
        return false;
    }
    return !isStreamDead(url);
}
async function probeStream(url) {
    try {
        const response = await fetch(url, {
            method: 'GET',
            headers: {
                'user-agent': 'Mozilla/5.0 (compatible; StreamHuntHealth/1.0)',
                accept: 'application/vnd.apple.mpegurl, application/x-mpegURL, */*',
                range: 'bytes=0-2047'
            },
            signal: AbortSignal.timeout(STREAM_PROBE_TIMEOUT_MS)
        });
        if (shouldCacheDead(response.status)) {
            markStreamDead(url, response.status, 'background-probe');
            await response.body?.cancel().catch(() => undefined);
            return;
        }
        if (!response.ok) {
            await response.body?.cancel().catch(() => undefined);
            return;
        }
        const reader = response.body?.getReader();
        if (!reader)
            return;
        const { value } = await reader.read();
        await reader.cancel().catch(() => undefined);
        const sample = new TextDecoder().decode(value || new Uint8Array()).replace(/^\uFEFF/, '').trimStart();
        const contentType = response.headers.get('content-type') || '';
        if (sample.startsWith('#EXTM3U') || /mpegurl|m3u8/i.test(contentType))
            markStreamVerified(url);
    }
    catch {
        // Timeouts and transient network failures stay unverified and are retried later.
    }
}
function enqueueStreamProbe(url) {
    if (RENDER_CACHE_ONLY)
        return;
    if (!/^https?:\/\//i.test(url) || isStreamDead(url) || isStreamVerified(url) || queuedStreamProbes.has(url))
        return;
    queuedStreamProbes.add(url);
    streamProbeQueue.push(url);
    drainStreamProbeQueue();
}
function drainStreamProbeQueue() {
    while (activeStreamProbes < STREAM_PROBE_CONCURRENCY && streamProbeQueue.length) {
        const url = streamProbeQueue.shift();
        activeStreamProbes++;
        void probeStream(url).finally(() => {
            activeStreamProbes--;
            queuedStreamProbes.delete(url);
            drainStreamProbeQueue();
        });
    }
}
async function scanCatalogInBackground() {
    // Under heavy viewer load the box serves video first — catalog probing waits.
    if (proxyInflight >= PROXY_LOAD_SHED)
        return;
    const catalog = await IptvCatalog.load();
    const candidates = [
        ...catalog.TV.slice(0, STREAMS_PER_CATEGORY),
        ...catalog.SPORTS.slice(0, STREAMS_PER_CATEGORY),
        ...catalog.MUSIC.slice(0, STREAMS_PER_CATEGORY)
    ];
    for (const entry of candidates)
        enqueueStreamProbe(entry.url);
}
function visibleLiveSections(sections) {
    if (RENDER_CACHE_ONLY)
        return sections.filter((section) => section.streamManifestUrl && !isStreamDead(section.streamManifestUrl) && !isQuarantined(section.streamManifestUrl));
    for (const section of sections)
        enqueueStreamProbe(section.streamManifestUrl);
    return sections.filter((section) => isStreamVerified(section.streamManifestUrl));
}
function proxyHeaders(attempt, range) {
    const headers = {
        'user-agent': attempt.userAgent,
        'accept': '*/*',
        'accept-language': 'en-US,en;q=0.9',
        'cache-control': 'no-cache'
    };
    if (attempt.referer) {
        headers.referer = attempt.referer;
        try {
            headers.origin = new url_1.URL(attempt.referer).origin;
        }
        catch { }
    }
    if (range)
        headers.range = range;
    return headers;
}
function requestBuffer(url, headers, redirects = 5) {
    return new Promise((resolve, reject) => {
        let target;
        try {
            target = new url_1.URL(url);
        }
        catch {
            reject(new Error('Invalid proxy target'));
            return;
        }
        const lib = target.protocol === 'https:' ? https_1.default : http_1.default;
        const request = lib.request(target, { method: 'GET', headers, rejectUnauthorized: false, timeout: STREAM_PROXY_TIMEOUT_MS }, (response) => {
            const status = response.statusCode || 0;
            const location = response.headers.location;
            if (status >= 300 && status < 400 && location && redirects > 0) {
                response.resume();
                requestBuffer(new url_1.URL(location, target).toString(), headers, redirects - 1).then(resolve).catch(reject);
                return;
            }
            const chunks = [];
            let size = 0;
            response.on('data', (chunk) => { size += chunk.length; if (size <= MAX_PROXY_BYTES)
                chunks.push(chunk); });
            response.on('end', () => { resolve({ status, headers: response.headers, body: Buffer.concat(chunks), finalUrl: target.toString() }); });
            response.on('error', reject);
        });
        request.on('timeout', () => request.destroy(new Error('Upstream timeout')));
        request.on('error', reject);
        request.end();
    });
}
function proxyAttempts(target, ref, userAgent) {
    const preferred = userAgent || PROXY_USER_AGENTS[0];
    const list = [{ referer: ref || `${target.origin}/`, userAgent: preferred }, { referer: 'https://iptv-org.github.io/', userAgent: PROXY_USER_AGENTS[1] }, { referer: '', userAgent: PROXY_USER_AGENTS[1] }, { referer: `${target.origin}/`, userAgent: PROXY_USER_AGENTS[2] }, { referer: '', userAgent: PROXY_USER_AGENTS[3] }];
    if (ref && ref !== `${target.origin}/`) {
        list.push({ referer: ref, userAgent: PROXY_USER_AGENTS[1] });
    }
    if (userAgent && userAgent !== PROXY_USER_AGENTS[1]) {
        list.push({ referer: '', userAgent });
    }
    const seen = new Set();
    return list.filter((attempt) => { const key = `${attempt.referer}\n${attempt.userAgent}`; if (seen.has(key))
        return false; seen.add(key); return true; }).slice(0, 6);
}
async function fetchInsecure(target, ref, userAgent, range) {
    const candidates = proxyAttempts(target, ref, userAgent).map((attempt) => ({ attempt, url: target.toString() }));
    const alternate = new url_1.URL(target.toString());
    alternate.protocol = target.protocol === 'https:' ? 'http:' : 'https:';
    candidates.push({ attempt: proxyAttempts(target, ref, userAgent)[0], url: alternate.toString() });
    for (const { attempt, url } of candidates) {
        try {
            const result = await requestBuffer(url, proxyHeaders(attempt, range));
            if (result.status >= 200 && result.status < 400)
                return result;
        }
        catch (error) {
            console.log(`Insecure proxy attempt failed for ${url}: ${error}`);
        }
    }
    return null;
}
// --- HLS PLAYLIST REWRITER ---
const HLS_URI_ATTRIBUTE = /(URI=")([^"]*)(")/g;
function proxifyHlsUri(uri, baseUrl, userAgent, referer) {
    const value = (uri || '').trim();
    if (!value)
        return uri;
    if (/^(data|blob|about):/i.test(value))
        return uri;
    if (value.startsWith('/api/v1/proxy?'))
        return uri;
    try {
        const absolute = new url_1.URL(value, baseUrl).toString();
        const params = new URLSearchParams({ url: absolute, ref: referer || baseUrl });
        if (userAgent)
            params.set('ua', userAgent);
        return `/api/v1/proxy?${params.toString()}`;
    }
    catch {
        return uri;
    }
}
function rewriteHlsPlaylist(content, baseUrl, userAgent, referer) {
    const lines = content.split(/\r?\n/);
    const rewritten = lines.map((line) => {
        const trimmed = line.trim();
        if (!trimmed)
            return line;
        if (trimmed.startsWith('#'))
            return line.replace(HLS_URI_ATTRIBUTE, (_match, prefix, uri, suffix) => `${prefix}${proxifyHlsUri(uri, baseUrl, userAgent, referer)}${suffix}`);
        return proxifyHlsUri(trimmed, baseUrl, userAgent, referer);
    });
    return rewritten.join('\n');
}
const DOCTOR_LOG_KEY = 'link:doctor:log';
const DOCTOR_LOG_MAX = 60;
const DOCTOR_REPORTS_KEY = 'link:reports';
const DOCTOR_INTERVAL_MS = Number(process.env.DOCTOR_INTERVAL_MS || 90 * 1000);
const DOCTOR_MAX_REPAIRS = 6;
const DOCTOR_SWEEP_SIZE = 12;
const POLICE_KEY = 'police:quarantine';
const POLICE_MAX = 500;
const POLICE_TREAT_COOLDOWN_MS = Number(process.env.POLICE_TREAT_COOLDOWN_MS || 2 * 60 * 1000);
const POLICE_MAX_ATTEMPTS = Number(process.env.POLICE_MAX_ATTEMPTS || 8);
const POLICE_COLD_COOLDOWN_MS = Number(process.env.POLICE_COLD_COOLDOWN_MS || 10 * 60 * 1000);
let doctorLog = [];
let doctorLogLoaded = false;
let doctorBusy = false;
let policeLoaded = false;
const policeQuarantine = new Map();
const doctorCounters = { reported: 0, fixed: 0, restored: 0, pruned: 0, scans: 0 };
function doctorLogAdd(kind, url, note) {
    doctorLog.unshift({ at: new Date().toISOString(), kind, url, note });
    if (doctorLog.length > DOCTOR_LOG_MAX)
        doctorLog.length = DOCTOR_LOG_MAX;
    void cacheSet(DOCTOR_LOG_KEY, JSON.stringify(doctorLog), 7 * 24 * 3600);
}
async function doctorLoadLog() {
    if (doctorLogLoaded)
        return;
    doctorLogLoaded = true;
    const raw = await cacheGet(DOCTOR_LOG_KEY);
    if (raw) {
        try {
            const parsed = JSON.parse(raw);
            if (Array.isArray(parsed))
                doctorLog = parsed;
        }
        catch { }
    }
}
async function probePlayable(url, referer, userAgent) {
    try {
        const headers = { 'user-agent': userAgent || PROXY_USER_AGENTS[0], accept: '*/*' };
        if (referer) {
            headers.referer = referer;
            try {
                headers.origin = new url_1.URL(referer).origin;
            }
            catch { }
        }
        const res = await fetch(url, { headers, redirect: 'follow', signal: AbortSignal.timeout(7000) });
        if (!res.ok)
            return false;
        const type = (res.headers.get('content-type') || '').toLowerCase();
        if (/video|audio|mpegurl/i.test(type))
            return true;
        const head = (await res.text()).slice(0, 800);
        return /#EXTM3U|#EXT-X|\.m3u8|\.mpd|<MPD/i.test(head);
    }
    catch {
        return false;
    }
}
async function repairStream(url, referer, userAgent) {
    let target;
    try {
        target = new url_1.URL(url);
    }
    catch {
        return null;
    }
    const ref = referer || `${target.origin}/`;
    const ua = userAgent || PROXY_USER_AGENTS[0];
    for (const attempt of proxyAttempts(target, ref, ua)) {
        if (await probePlayable(url, attempt.referer, attempt.userAgent))
            return { fixed: url, referer: attempt.referer, userAgent: attempt.userAgent };
    }
    const flipped = new url_1.URL(url);
    flipped.protocol = target.protocol === 'https:' ? 'http:' : 'https:';
    if (await probePlayable(flipped.toString(), ref, ua))
        return { fixed: flipped.toString(), referer: ref, userAgent: ua };
    // Player/embed pages can be re-decoded for a fresh manifest instead of dying.
    if (!/\.(m3u8|mpd|mp4|ts)(\?|$)/i.test(url)) {
        try {
            const res = await fetch(url, { headers: { 'user-agent': ua, accept: 'text/html,application/xhtml+xml,*/*;q=0.8' }, redirect: 'follow', signal: AbortSignal.timeout(12000) });
            const html = await res.text();
            const pageUrl = res.url || url;
            const found = (0, deep_scraper_1.deepHarvest)(html, pageUrl).filter((s) => ['hls', 'dash', 'mp4'].includes(s.kind));
            for (const stream of found) {
                const streamRef = stream.referer || pageUrl;
                if (await probePlayable(stream.url, streamRef, stream.userAgent || ''))
                    return { fixed: stream.url, referer: streamRef, userAgent: stream.userAgent || '' };
            }
        }
        catch { }
    }
    return null;
}
// --- POLICE ---
function isQuarantined(url) { return policeQuarantine.has(url); }
async function policeSave() {
    await cacheSet(POLICE_KEY, JSON.stringify([...policeQuarantine.values()]), 7 * 24 * 3600);
}
async function policeLoad() {
    if (policeLoaded)
        return;
    policeLoaded = true;
    const raw = await cacheGet(POLICE_KEY);
    if (raw) {
        try {
            const parsed = JSON.parse(raw);
            if (Array.isArray(parsed))
                for (const entry of parsed)
                    if (entry && entry.url)
                        policeQuarantine.set(entry.url, entry);
        }
        catch { }
    }
}
// TAKE DOWN: hide a failing link from every feed until it is verified working again.
async function policeAdd(url, reason, meta = {}) {
    const existing = policeQuarantine.get(url);
    const now = Date.now();
    const entry = existing || { url, reason, referer: meta.referer || '', ua: meta.ua || '', title: meta.title || '', at: now, attempts: 0, lastTry: 0 };
    if (existing)
        entry.reason = reason;
    policeQuarantine.delete(url);
    policeQuarantine.set(url, entry);
    while (policeQuarantine.size > POLICE_MAX)
        policeQuarantine.delete(policeQuarantine.keys().next().value);
    deadStreams.set(url, { at: now, status: 410, reason: `police:${reason}` });
    verifiedStreams.delete(url);
    await policeSave();
    await purgeFeedCaches();
}
// BRING BACK: verified working -> out of quarantine, re-verified, epic links re-pooled.
async function policeRelease(url, note) {
    const entry = policeQuarantine.get(url);
    policeQuarantine.delete(url);
    deadStreams.delete(url);
    verifiedStreams.set(url, Date.now());
    if (entry && (/epic/i.test(entry.referer || '') || /epic/i.test(entry.title || ''))) {
        await EpicPool.append([{ url, title: entry.title || 'EpicSport Live', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent: entry.ua, referer: entry.referer || 'https://epicsport.live/' }]);
    }
    await policeSave();
    await purgeFeedCaches();
    doctorCounters.restored++;
    doctorLogAdd('recovered', url, note);
    console.log(`[Police] RESTORED ${url} — ${note}`);
}
// Purge cached feeds so quarantine/restore takes effect immediately.
async function purgeFeedCaches() {
    if (!redisReady)
        return;
    try {
        const keys = [...await redis.keys('empire:*'), ...await redis.keys('live_sections_v6_*')];
        if (keys.length)
            await redis.del(...keys);
    }
    catch { }
}
async function runLinkDoctor() {
    if (doctorBusy)
        return;
    doctorBusy = true;
    try {
        await doctorLoadLog();
        await policeLoad();
        // 1) Drain client reports -> Police takes each link down.
        let reports = [];
        if (redisReady) {
            try {
                const raw = await redis.lrange(DOCTOR_REPORTS_KEY, 0, -1);
                if (raw.length) {
                    await redis.del(DOCTOR_REPORTS_KEY);
                    reports = raw.map((r) => { try {
                        return JSON.parse(r);
                    }
                    catch {
                        return null;
                    } }).filter(Boolean);
                }
            }
            catch { }
        }
        const seen = new Set();
        const fresh = reports.filter((r) => r.url && /^https?:\/\//i.test(r.url) && !seen.has(r.url) && seen.add(r.url));
        for (const report of fresh) {
            const alreadyTakenDown = isQuarantined(report.url);
            await policeAdd(report.url, 'client-report', { referer: report.referer, ua: report.ua, title: report.title });
            if (alreadyTakenDown)
                continue;
            doctorCounters.reported++;
            doctorLogAdd('reported', report.url, report.title || 'client reported dead — taken down');
        }
        // 2) Treat quarantined links: repair ladder, restore on success, keep hidden on failure.
        const now = Date.now();
        const due = [...policeQuarantine.values()].filter((q) => {
            const idle = now - (q.lastTry || 0);
            return q.attempts < POLICE_MAX_ATTEMPTS ? idle > POLICE_TREAT_COOLDOWN_MS : idle > POLICE_COLD_COOLDOWN_MS;
        }).slice(0, DOCTOR_MAX_REPAIRS);
        for (const q of due) {
            q.lastTry = now;
            const fix = await repairStream(q.url, q.referer, q.ua);
            if (fix && fix.fixed !== q.url) {
                await EpicPool.append([{ url: fix.fixed, title: q.title || 'Repaired Stream', logo: '', group: 'EpicSport', tvgId: '', country: '', userAgent: fix.userAgent, referer: fix.referer }]);
                q.attempts += 1;
                doctorCounters.fixed++;
                doctorLogAdd('fixed', q.url, `repaired -> ${fix.fixed.slice(0, 140)}`);
                console.log(`[Doctor] REPAIRED ${q.url} -> ${fix.fixed}`);
                await policeSave();
            }
            else if (fix) {
                await policeRelease(q.url, 'verified working again after header/protocol retry');
            }
            else {
                q.attempts += 1;
                doctorCounters.pruned++;
                if (q.attempts === POLICE_MAX_ATTEMPTS)
                    doctorLogAdd('pruned', q.url, `unrepairable after ${q.attempts} treatments — stays hidden, rechecked periodically`);
                await policeSave();
            }
        }
        // 3) Pool sweep: silently rotted links get quarantined (hidden but restorable).
        // Links verified moments ago are being watched right now — sweeping them
        // would only poke a live session; skip and let the next cycle handle them.
        const pool = await EpicPool.load();
        const sweep = pool.slice(-DOCTOR_SWEEP_SIZE).filter((e) => !isStreamVerified(e.url));
        if (sweep.length) {
            const alive = new Set((await EpicSportScraper.validate(sweep)).map((e) => e.url));
            for (const entry of sweep) {
                if (alive.has(entry.url) || policeQuarantine.has(entry.url))
                    continue;
                await EpicPool.remove(entry.url);
                await policeAdd(entry.url, 'pool-sweep', { referer: entry.referer, ua: entry.userAgent, title: entry.title });
                doctorLogAdd('pruned', entry.url, 'pool sweep found it dead — quarantined');
            }
            const rotting = sweep.length - alive.size;
            if (rotting > 0)
                console.log(`[Police] sweep quarantined ${rotting}/${sweep.length} pool link(s)`);
        }
        doctorCounters.scans++;
    }
    catch (e) {
        console.warn(`[Doctor] cycle failed: ${e}`);
    }
    finally {
        doctorBusy = false;
    }
}
// --- FASTIFY SERVER ---
const fastify = (0, fastify_1.default)({ logger: true });
// Security headers. HSTS is only honored by browsers over HTTPS, so plain
// HTTP / LAN usage is unaffected; over Render it forces HTTPS-only browsers.
fastify.addHook('onSend', async (_request, reply) => {
    reply.header('strict-transport-security', 'max-age=31536000; includeSubDomains');
    reply.header('referrer-policy', 'strict-origin-when-cross-origin');
    reply.header('x-content-type-options', 'nosniff');
});
// Rate limiting + growth stats: applied to /api/* only (static files and the
// proxy's own health checks stay untouched). Limits are generous — a viewer
// browsing rails/browsing matches produces well under 120 req/min.
fastify.addHook('onRequest', async (request, reply) => {
    const url = request.raw.url || '';
    if (!url.startsWith('/api/'))
        return;
    // Concurrency gauge for load shedding: how many proxy streams are live.
    if (url.startsWith('/api/v1/proxy'))
        proxyInflight++;
    void recordVisit((request.headers['x-sh-visitor'] || '').slice(0, 64));
    const ip = (request.headers['x-forwarded-for'] || '').split(',')[0].trim() || request.ip || '';
    const limit = url.startsWith('/api/v1/proxy') ? 240 : 120;
    if (!(await rateLimit(ip, limit))) {
        reply.code(429).header('retry-after', '60').send({ status: 'error', message: 'Too many requests — slow down' });
    }
});
fastify.addHook('onResponse', async (request) => {
    const url = request.raw.url || '';
    if (url.startsWith('/api/v1/proxy') && proxyInflight > 0)
        proxyInflight--;
});
fastify.register(static_1.default, { root: FRONTEND_DIR, prefix: '/' });
// 0a. Warm (QStash/external keep-alive target) — answers fast, triggers cold
// cache rebuilds in the background. Render free tier sleeps after 15 idle
// minutes; this endpoint both counts as activity and re-warms data so the
// first real visitor never waits for a scrape.
fastify.get('/api/v1/warm', async (_request, reply) => {
    const jobs = [];
    void (async () => {
        if (await acquireWarmLock('sports_events', 15)) {
            jobs.push('sports');
            void (async () => {
                try {
                    const fresh = await SportsFinder.getEvents(undefined, true);
                    const enriched = await SportsFinder.attachStreams(fresh);
                    const json = JSON.stringify(enriched);
                    memorySet(`mem:sports_events:today`, json);
                    void cacheSet('warm:sports_events:today', json, 30 * 60);
                    void notifyScoutMissingLive(enriched, 'warm');
                    await (0, supabase_1.syncEvents)(enriched);
                }
                catch (e) {
                    console.warn(`[Warm] sports failed: ${e}`);
                }
            })();
        }
        const memSections = memoryGet(`mem:live_sections:${STREAMS_PER_CATEGORY}`);
        const freshSections = await cacheGet(`live_sections_v6_categories_${STREAMS_PER_CATEGORY}`);
        if (!memSections && !freshSections && await acquireWarmLock('live_sections', 300)) {
            jobs.push('sections');
            void getAllLiveSections().catch((e) => console.warn(`[Warm] sections failed: ${e}`));
        }
        if ((0, supabase_1.supabaseEnabled)() && await acquireWarmLock('supabase_snapshots', 60)) {
            jobs.push('snapshots');
            void fastify.inject({ method: 'GET', url: '/api/v1/countries' }).catch(() => { });
            void fastify.inject({ method: 'GET', url: '/api/v1/empire?limit=600' }).catch(() => { });
        }
    })();
    return { status: 'success', timestamp: new Date().toISOString(), warmed: jobs.length ? jobs : 'hot' };
});
// 0b. Growth stats — daily requests + unique visitors from Redis (the
// one-person investor dashboard).
fastify.get('/api/v1/stats', async (_request, reply) => {
    try {
        const stats = await readStats();
        return { status: 'success', timestamp: new Date().toISOString(), ...stats };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Unable to read stats' });
    }
});
// 0c. Ad metrics — fill/miss counters so monetization is observable. The
// frontend watchdog reports 4s after every mount; Redis keeps the tallies.
fastify.post('/api/v1/ad-metric', async (request, reply) => {
    const body = (request.body || {});
    const event = body.event === 'miss' ? 'miss' : 'fill';
    if (redisReady) {
        try {
            const key = `stats:ads_${event}:${statsDayKey()}`;
            const hits = await redis.incr(key);
            if (hits === 1)
                await redis.expire(key, 30 * 24 * 3600);
        }
        catch { }
    }
    return { status: 'success' };
});
// 1. Countries
let lastSupabaseCountriesSync = 0;
fastify.get('/api/v1/countries', async (_request, reply) => {
    try {
        const countries = await IptvCatalog.listCountries();
        if ((0, supabase_1.supabaseEnabled)() && Date.now() - lastSupabaseCountriesSync > 120_000) {
            lastSupabaseCountriesSync = Date.now();
            void (0, supabase_1.saveSnapshot)('countries', countries);
        }
        return { status: 'success', timestamp: new Date().toISOString(), count: countries.length, data: countries };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Unable to load countries' });
    }
});
// 2. Live Sections (Standard)
fastify.get('/api/v1/live-sections', async (request, reply) => {
    try {
        const { category, limit, offset, country } = request.query;
        let sections;
        const countryKey = (country || '').trim().toLowerCase();
        if (countryKey && countryKey !== 'all') {
            const entries = await IptvCatalog.countryEntries(countryKey);
            for (const entry of entries.slice(0, STREAMS_PER_CATEGORY))
                enqueueStreamProbe(entry.url);
            sections = entries.filter((entry) => isStreamVerified(entry.url)).map((entry, index) => {
                const category = IptvCatalog.categoryFor(entry.group || '', entry.title);
                return { id: `country-${countryKey}-${index}`, category, title: ScrapeEngine.cleanTitle(entry.title), description: `${entry.group || category} • Live`, thumbnailUrl: entry.logo || '', streamManifestUrl: entry.url, isLive: true, country: countryKey, countryName: countryName(countryKey), userAgent: entry.userAgent || '', referer: entry.referer || '' };
            });
        }
        else {
            const memKey = `mem:live_sections:${STREAMS_PER_CATEGORY}`;
            const memHit = memoryGet(memKey);
            if (memHit) {
                sections = JSON.parse(memHit);
            }
            else {
                sections = await getAllLiveSections();
                memorySet(memKey, JSON.stringify(sections));
            }
        }
        let filtered = category ? sections.filter((section) => section.category === category.toUpperCase()) : sections;
        const start = Math.max(0, Number.parseInt(offset || '0', 10) || 0);
        const take = Number.parseInt(limit || '', 10);
        if (start > 0)
            filtered = filtered.slice(start);
        if (Number.isFinite(take) && take > 0)
            filtered = filtered.slice(0, take);
        return { status: 'success', timestamp: new Date().toISOString(), country: countryKey || 'all', count: filtered.length, total: sections.length, data: filtered };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Internal Server Error' });
    }
});
// 3. Sports Events
// Registered sports platforms exposed to Cloudflare discovery.
fastify.get('/api/v1/sports/sources', async (_request, reply) => {
    try {
        const platforms = PLATFORMS.map((platform) => ({
            name: platform.name,
            base: platform.base,
            path: platform.path,
            pattern: platform.pattern.source,
            generic: platform.generic,
        }));
        return reply.send({
            status: 'success',
            timestamp: new Date().toISOString(),
            count: platforms.length,
            platforms,
        });
    }
    catch (error) {
        console.error('[SportsSources] Registry error:', error);
        return reply.code(500).send({
            status: 'error',
            message: 'Unable to load sports source registry',
        });
    }
});
let lastSupabaseSportsSync = 0;
// Called after every scout ingest and every warm cycle: clients now read the
// edge (Supabase) instead of this route, so freshness stamps must be pushed
// from the write side, not lazily on a viewer's request.
async function refreshSupabaseEvents() {
    try {
        const fresh = await SportsFinder.getEvents(undefined, true);
        const enriched = await SportsFinder.attachStreams(fresh);
        const json = JSON.stringify(enriched);
        memorySet('mem:sports_events:today', json);
        void cacheSet('warm:sports_events:today', json, 30 * 60);
        await (0, supabase_1.syncEvents)(enriched);
    }
    catch (error) {
        console.warn(`[Supabase] event sync failed: ${error}`);
    }
}
fastify.get('/api/v1/sports/events', async (request, reply) => {
    try {
        const { q, sport, league, state, date, limit, network, broadcaster } = request.query;
        const eventsMemKey = `mem:sports_events:${(date && /^\d{8}$/.test(date)) ? date : 'today'}`;
        const warmEventsKey = `warm:sports_events:${(date && /^\d{8}$/.test(date)) ? date : 'today'}`;
        let events;
        try {
            const memHit = memoryGet(eventsMemKey);
            if (memHit) {
                events = JSON.parse(memHit);
            }
            else {
                // Durable warm layer: after a restart/spin-down, serve the last scraped
                // events from Upstash Redis (30 min) instead of re-scraping ESPN + the
                // 10k-channel catalog on the first visitor's request.
                const redisHit = await cacheGet(warmEventsKey);
                if (redisHit) {
                    events = JSON.parse(redisHit);
                    memorySet(eventsMemKey, redisHit);
                }
                else {
                    events = await SportsFinder.getEvents(date);
                    events = await SportsFinder.attachStreams(events);
                    if (events.length || !RENDER_CACHE_ONLY) {
                        const fresh = JSON.stringify(events);
                        memorySet(eventsMemKey, fresh);
                        void cacheSet(warmEventsKey, fresh, 30 * 60);
                    }
                }
            }
        }
        catch (error) {
            const stale = memoryGet(eventsMemKey, true) || await cacheGet(warmEventsKey);
            if (stale) {
                events = JSON.parse(stale);
                console.warn(`[MemoryCache] sports events scrape failed — serving stale: ${error}`);
            }
            else
                throw error;
        }
        if (sport) {
            const value = sport.toLowerCase();
            events = events.filter((event) => event.sport.toLowerCase() === value || event.leagueSlug.toLowerCase().includes(value));
        }
        if (league) {
            const value = league.toLowerCase();
            events = events.filter((event) => event.leagueSlug.toLowerCase() === value || event.league.toLowerCase().includes(value));
        }
        if (q) {
            events = events.filter((event) => SportsFinder.matchesQuery(event, q));
        }
        if (state && state !== 'all') {
            const wanted = state === 'live' ? 'in' : state === 'upcoming' ? 'pre' : 'post';
            events = events.filter((event) => event.state === wanted);
        }
        else if (!state) {
            events = events.filter((event) => event.state !== 'post');
        }
        const networkKey = (network || broadcaster || '').trim().toLowerCase();
        if (networkKey && networkKey !== 'all') {
            events = events.filter((event) => {
                if (event.broadcasts.some((name) => { const match = matchOfficialNetwork(name); return (match && (match.id === networkKey || match.name.toLowerCase().includes(networkKey))) || name.toLowerCase().includes(networkKey); }))
                    return true;
                return event.streams.some((stream) => { const match = matchOfficialNetwork(stream.title); return Boolean(match && (match.id === networkKey || match.name.toLowerCase().includes(networkKey))); });
            });
        }
        const take = Number.parseInt(limit || '', 10);
        if (Number.isFinite(take) && take > 0)
            events = events.slice(0, take);
        // Phase D2: demote chronically stalling sources to the end of each match's
        // server list (drives both the primary pick and the client's failover order).
        try {
            for (const event of events) {
                if (Array.isArray(event.streams) && event.streams.length > 1) {
                    event.streams = await demoteUnhealthyStreams(event.streams);
                }
            }
        }
        catch (error) {
            console.log(`[Health] demotion skipped: ${error}`);
        }
        // Push the freshest copy to Supabase so the edge can serve it instantly.
        // Debounced: a busy viewer must not turn every poll into a write.
        if ((0, supabase_1.supabaseEnabled)() && Date.now() - lastSupabaseSportsSync > 10_000) {
            lastSupabaseSportsSync = Date.now();
            void (0, supabase_1.syncEvents)(events);
        }
        if (!q && !sport && !league && (!state || state === 'all' || state === 'live')) {
            void notifyScoutMissingLive(events, 'events');
        }
        return { status: 'success', timestamp: new Date().toISOString(), count: events.length, data: events };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Unable to load sports events' });
    }
});
// 3b. Live matches currently missing streams (for external scrapers / diagnostics)
fastify.get('/api/v1/sports/missing-live', async (_request, reply) => {
    try {
        let missing = lastMissingLive;
        if (!missing.length) {
            const cached = await cacheGet(MISSING_LIVE_CACHE_KEY);
            if (cached) {
                try {
                    missing = JSON.parse(cached);
                }
                catch { }
            }
        }
        if (!missing.length) {
            const eventsRaw = memoryGet('mem:sports_events:today') || await cacheGet('warm:sports_events:today');
            if (eventsRaw) {
                try {
                    const parsed = JSON.parse(eventsRaw);
                    if (Array.isArray(parsed))
                        missing = collectMissingLiveMatches(parsed);
                }
                catch { }
            }
        }
        return { status: 'success', timestamp: new Date().toISOString(), count: missing.length, data: missing };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Unable to load missing live matches' });
    }
});
// 4. Official Sports Channels
fastify.get('/api/v1/sports/channels', async (request, reply) => {
    try {
        const { network, limit } = request.query;
        const catalog = await IptvCatalog.load();
        let networks = collectOfficialSports(catalog.SPORTS).map((group) => ({
            ...group,
            channels: group.channels.filter((channel) => {
                enqueueStreamProbe(channel.streamManifestUrl);
                return !isStreamDead(channel.streamManifestUrl) && !isQuarantined(channel.streamManifestUrl);
            })
        })).filter((group) => group.channels.length > 0);
        if (network) {
            const value = network.toLowerCase();
            networks = networks.filter((group) => group.id === value || group.name.toLowerCase().includes(value));
        }
        const take = Number.parseInt(limit || '', 10);
        if (Number.isFinite(take) && take > 0) {
            networks = networks.map((group) => ({ ...group, channels: group.channels.slice(0, take) }));
        }
        return { status: 'success', timestamp: new Date().toISOString(), count: networks.reduce((total, group) => total + group.channels.length, 0), networks: networks.map((group) => ({ id: group.id, name: group.name, count: group.channels.length })), data: networks };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Unable to load official sports channels' });
    }
});
// 5. STREAM PROXY (ENHANCED WITH SMART RESOLVER)
// --- STREAM-THROUGH HELPERS ---
// Read a response fully with a hard byte cap (playlists/text — small by design).
function readIncomingFully(stream, maxBytes = MAX_PROXY_BYTES) {
    return new Promise((resolve, reject) => {
        const chunks = [];
        let size = 0;
        stream.on('data', (chunk) => {
            size += chunk.length;
            if (size > maxBytes) {
                stream.destroy();
                reject(new Error(`Response exceeds ${maxBytes} bytes`));
                return;
            }
            chunks.push(chunk);
        });
        stream.on('end', () => resolve(Buffer.concat(chunks)));
        stream.on('error', reject);
        stream.on('aborted', () => reject(new Error('Upstream aborted mid-response')));
    });
}
// Hijack the reply and pipe the upstream socket straight to the client.
// Fastify skips its onSend/onResponse hooks for hijacked replies, so the
// proxy-inflight load gauge is decremented here instead (onRequest incremented).
function proxyStreamToRaw(reply, stream, status, headers) {
    reply.hijack();
    const raw = reply.raw;
    raw.statusCode = status;
    for (const [name, value] of Object.entries(headers)) {
        try {
            raw.setHeader(name, value);
        }
        catch { }
    }
    let cleaned = false;
    const cleanup = () => {
        if (cleaned)
            return;
        cleaned = true;
        if (proxyInflight > 0)
            proxyInflight--;
        if (!stream.readableEnded) {
            try {
                stream.destroy();
            }
            catch { }
        }
    };
    raw.on('close', cleanup);
    raw.on('finish', cleanup);
    stream.on('error', () => { try {
        raw.end();
    }
    catch { } });
    stream.pipe(raw);
}
fastify.options('/api/v1/proxy', async (_request, reply) => {
    reply.header('access-control-allow-origin', '*').header('access-control-allow-methods', 'GET,HEAD,OPTIONS').header('access-control-allow-headers', 'range,content-type,accept').code(204).send();
});
fastify.get('/api/v1/proxy', async (request, reply) => {
    const { url, ref, ua } = request.query;
    if (!url)
        return reply.code(400).send({ status: 'error', message: 'Missing url parameter' });
    let target;
    try {
        target = new url_1.URL(url);
    }
    catch {
        return reply.code(400).send({ status: 'error', message: 'Invalid url parameter' });
    }
    if (target.protocol !== 'http:' && target.protocol !== 'https:')
        return reply.code(400).send({ status: 'error', message: 'Unsupported protocol' });
    const cachedDead = deadStreamState(url);
    if (cachedDead) {
        reply.header('access-control-allow-origin', '*').header('cache-control', 'no-cache').header('x-stream-health', 'dead');
        return reply.code(cachedDead.status).send({ status: 'error', message: 'Source unavailable (cached)', cached: true, upstreamStatus: cachedDead.status });
    }
    const range = request.headers.range;
    // 1. ATTEMPT SMART RESOLVER (The Bypass)
    if (url.includes('espn.com') || url.includes('skysports.com') || url.includes('dazn.com') || url.includes('paramountplus.com') || url.includes('peacocktv.com') || url.includes('sky.com') || url.includes('foxsports.com') || url.includes('beinsports.com') || url.includes('tnt.com') || url.includes('cbs.com') || url.includes('nbcsports.com')) {
        try {
            const sourceUrl = ref || '';
            const result = await SmartStreamResolver.resolveStreamResponse(url, sourceUrl);
            if (result.status < 200 || result.status >= 400) {
                result.stream.destroy();
                throw new Error(`Smart resolver upstream ${result.status}`);
            }
            markStreamVerified(url);
            const contentType = String(result.headers['content-type'] || '');
            const finalUrl = result.finalUrl;
            const isPlaylist = /mpegurl|m3u8/i.test(contentType) || /\.m3u8(\?|$)/i.test(url) || /\.m3u8(\?|$)/i.test(finalUrl);
            const textLike = /^text\//i.test(contentType);
            if (isPlaylist || textLike) {
                // Playlists (tiny text, must be rewritten) and text/* responses are read
                // fully; everything else streams through untouched.
                const buffer = await readIncomingFully(result.stream);
                const head = buffer.toString('utf8', 0, 16).replace(/^\uFEFF/, '');
                reply.header('access-control-allow-origin', '*').header('cache-control', 'no-cache');
                if (isPlaylist || head.startsWith('#EXTM3U')) {
                    reply.header('content-type', 'application/vnd.apple.mpegurl');
                    return reply.send(rewriteHlsPlaylist(buffer.toString('utf8'), finalUrl, ua, ref || finalUrl));
                }
                reply.header('content-type', contentType || 'application/octet-stream');
                if (result.status === 206)
                    reply.code(206);
                return reply.send(buffer);
            }
            // Segments/media: STREAM-THROUGH. Bytes are piped to the viewer as they
            // arrive from upstream instead of buffering whole segments in RAM —
            // first-byte latency tracks upstream TTFB, memory stays flat under load,
            // and slow sources no longer stall the entire server.
            const passthrough = {
                'access-control-allow-origin': '*',
                'access-control-expose-headers': 'content-length,content-range,accept-ranges',
                'cache-control': 'no-cache',
                'content-type': contentType || 'application/octet-stream'
            };
            for (const header of ['content-range', 'accept-ranges', 'etag', 'last-modified', 'content-length']) {
                const value = result.headers[header];
                if (typeof value === 'string')
                    passthrough[header] = value;
            }
            return proxyStreamToRaw(reply, result.stream, result.status, passthrough);
        }
        catch (error) {
            console.log(`Smart resolver failed: ${error}`);
        }
    }
    // 2. STANDARD PROXY (Fallback)
    const attempts = proxyAttempts(target, ref || '', ua || '');
    let response = null;
    let lastStatus = 502;
    for (const attempt of attempts) {
        try {
            const fetched = await fetch(target, { redirect: 'follow', signal: AbortSignal.timeout(STREAM_PROXY_TIMEOUT_MS), headers: proxyHeaders(attempt, range) });
            if (fetched.ok) {
                response = fetched;
                break;
            }
            lastStatus = fetched.status;
            if (fetched.status === 404 || fetched.status === 410)
                break;
        }
        catch (error) {
            console.log(`Proxy attempt failed: ${error}`);
        }
    }
    if (!response) {
        const fallback = await fetchInsecure(target, ref || '', ua || '', range);
        if (fallback) {
            try {
                markStreamVerified(url);
                const contentType = String(fallback.headers['content-type'] || '');
                const finalUrl = fallback.finalUrl;
                const head = fallback.body.toString('utf8', 0, 16).replace(/^\uFEFF/, '');
                const isPlaylist = /mpegurl|m3u8/i.test(contentType) || /\.m3u8(\?|$)/i.test(url) || /\.m3u8(\?|$)/i.test(finalUrl) || head.startsWith('#EXTM3U');
                reply.header('access-control-allow-origin', '*').header('cache-control', 'no-cache');
                if (isPlaylist) {
                    reply.header('content-type', 'application/vnd.apple.mpegurl');
                    return reply.send(rewriteHlsPlaylist(fallback.body.toString('utf8'), finalUrl, ua, ref || finalUrl));
                }
                for (const header of ['content-range', 'accept-ranges', 'etag', 'last-modified']) {
                    const value = fallback.headers[header];
                    if (typeof value === 'string')
                        reply.header(header, value);
                }
                reply.header('content-type', contentType || 'application/octet-stream');
                if (fallback.status === 206)
                    reply.code(206);
                return reply.send(fallback.body);
            }
            catch (error) {
                console.log(`Fallback proxy failed: ${error}`);
            }
        }
        markStreamDead(url, lastStatus, 'upstream');
        return reply.code(lastStatus >= 400 && lastStatus < 600 ? lastStatus : 502).send({ status: 'error', message: shouldCacheDead(lastStatus) ? 'Source unavailable (cached for retry window)' : 'Upstream fetch failed', cached: shouldCacheDead(lastStatus) });
    }
    try {
        markStreamVerified(url);
        const contentType = response.headers.get('content-type') || '';
        const finalUrl = response.url || target.toString();
        const looksPlaylist = /mpegurl|m3u8/i.test(contentType) || /\.m3u8(\?|$)/i.test(url) || /\.m3u8(\?|$)/i.test(finalUrl);
        reply.header('access-control-allow-origin', '*').header('access-control-expose-headers', 'content-length,content-range,accept-ranges').header('cache-control', 'no-cache');
        if (looksPlaylist || /^text\//i.test(contentType)) {
            const buffer = Buffer.from(await response.arrayBuffer());
            const head = buffer.toString('utf8', 0, 16).replace(/^\uFEFF/, '');
            if (looksPlaylist || head.startsWith('#EXTM3U')) {
                reply.header('content-type', 'application/vnd.apple.mpegurl');
                return reply.send(rewriteHlsPlaylist(buffer.toString('utf8'), finalUrl, ua, ref || finalUrl));
            }
            reply.header('content-type', contentType || 'application/octet-stream');
            return reply.send(buffer);
        }
        const passthroughHeaders = ['content-length', 'content-range', 'accept-ranges', 'etag', 'last-modified'];
        for (const header of passthroughHeaders) {
            const value = response.headers.get(header);
            if (value)
                reply.header(header, value);
        }
        reply.header('content-type', contentType || 'application/octet-stream');
        if (response.status === 206)
            reply.code(206);
        if (!response.body) {
            return reply.send(Buffer.from(await response.arrayBuffer()));
        }
        return reply.send(stream_1.Readable.fromWeb(response.body));
    }
    catch (error) {
        console.log(`Proxy failed: ${error}`);
        return reply.code(502).send({ status: 'error', message: 'Upstream fetch failed' });
    }
});
// 5b. STANDBY PROBE — the failover fuel pump.
// While a stream plays, the CLIENT quietly checks ONE backup source per minute
// through this endpoint, so the moment the playing link dies it can jump to an
// alternative that was verified seconds ago. One tiny request per minute per
// viewer — no scraping, no pool revalidation, no server overload.
fastify.get('/api/v1/probe', async (request, reply) => {
    const { url, ref, ua } = request.query;
    if (!url || !/^https?:\/\//i.test(url))
        return reply.code(400).send({ status: 'error', message: 'Invalid or missing url' });
    if (!(await rateLimit(request.ip, 40)))
        return reply.code(429).send({ status: 'error', message: 'Too many probes' });
    // A link someone is actively watching is alive by definition — never probe it.
    if (isStreamVerified(url)) {
        markStreamVerified(url);
        return { status: 'success', alive: true, cached: true, url };
    }
    let alive = false;
    try {
        const headers = { 'User-Agent': ua || PROXY_USER_AGENTS[0], 'Accept': '*/*' };
        if (ref)
            headers['Referer'] = ref;
        const res = await fetch(url, { headers, redirect: 'follow', signal: AbortSignal.timeout(7000) });
        if (res.ok) {
            const type = (res.headers.get('content-type') || '').toLowerCase();
            if (type.includes('video/') || type.includes('audio/')) {
                alive = true;
            }
            else {
                const head = (await res.text()).slice(0, 800);
                alive = /#EXTM3U|#EXT-X|m3u8|\.mpd|<MPD/i.test(head);
            }
        }
        await res.body?.cancel().catch(() => undefined);
    }
    catch {
        alive = false;
    }
    if (alive)
        markStreamVerified(url);
    // A failed probe never marks the link dead — that is one sample, not a verdict.
    return { status: 'success', alive, url };
});
// 5c. STREAM HEALTH (inspect / clear the dead-stream cache)
fastify.get('/api/v1/stream-health', async () => {
    const now = Date.now();
    const dead = [...deadStreams.entries()]
        .filter(([, state]) => now - state.at <= DEAD_STREAM_TTL_MS)
        .map(([, state]) => ({ upstreamStatus: state.status, ageSeconds: Math.round((now - state.at) / 1000), expiresInSeconds: Math.max(0, Math.round((DEAD_STREAM_TTL_MS - (now - state.at)) / 1000)) }));
    return { status: 'success', timestamp: new Date().toISOString(), ttlSeconds: Math.round(DEAD_STREAM_TTL_MS / 1000), count: dead.length, checking: queuedStreamProbes.size, verified: [...verifiedStreams.keys()].filter(isStreamVerified).length, dead };
});
fastify.delete('/api/v1/stream-health', async () => {
    const cleared = deadStreams.size;
    deadStreams.clear();
    return { status: 'success', cleared };
});
// 5c. STREAM POLICE ENDPOINTS — clients report failing links (taken down instantly);
// diagnostics shows the quarantine + doctor log.
// --- SOURCE HEALTH (Phase D2: client stall telemetry -> source ordering) ---
// The frontend piggybacks per-source playback stats on /api/v1/stream-report
// (stalls, gaps, errors, route switches). Chronically stalling sources get a
// decaying fault score and are DEMOTED to the end of each match's server list
// so healthy links are tried first — sources are never removed.
const SRC_HEALTH_KEY = 'sh:src:health';
const SRC_HEALTH_TTL_MS = Number(process.env.SRC_HEALTH_TTL_MS || 24 * 3600 * 1000);
const SRC_HEALTH_DEMOTE_SCORE = Number(process.env.SRC_HEALTH_DEMOTE_SCORE || 4);
const SRC_HEALTH_MAX = 4000;
const srcHealthMem = new Map();
let srcHealthLoaded = false;
function healthFaultScore(stats) {
    if (!stats || typeof stats !== 'object')
        return 0;
    const s = stats;
    const n = (key) => { const value = Number(s[key]); return Number.isFinite(value) && value > 0 ? value : 0; };
    const raw = n('stalls') + n('gaps') * 0.5 + n('nonFatal') * 0.25 + n('netFatal') * 2 + n('mediaFatal') * 2 + n('switches') * 0.5;
    return Math.min(12, Math.round(raw * 100) / 100);
}
async function healthRecord(url, score) {
    if (!url || score <= 0)
        return;
    const now = Date.now();
    const prev = srcHealthMem.get(url);
    const carried = prev && now - prev.t < SRC_HEALTH_TTL_MS ? prev.f : 0;
    const next = { f: Math.min(12, Math.round((carried + score) * 100) / 100), t: now };
    srcHealthMem.set(url, next);
    if (redisReady) {
        try {
            await redis.hset(SRC_HEALTH_KEY, url, JSON.stringify(next));
            await redis.expire(SRC_HEALTH_KEY, 7 * 24 * 3600);
            if (Math.random() < 0.05) {
                const len = await redis.hlen(SRC_HEALTH_KEY);
                if (len > SRC_HEALTH_MAX) {
                    const stale = await redis.hkeys(SRC_HEALTH_KEY);
                    for (const key of stale.slice(0, len - SRC_HEALTH_MAX))
                        await redis.hdel(SRC_HEALTH_KEY, key).catch(() => undefined);
                }
            }
        }
        catch { }
    }
}
async function healthLoadOnce() {
    if (srcHealthLoaded)
        return;
    srcHealthLoaded = true;
    if (!redisReady)
        return;
    try {
        const all = await redis.hgetall(SRC_HEALTH_KEY);
        const now = Date.now();
        for (const [url, value] of Object.entries(all || {})) {
            try {
                const parsed = JSON.parse(value);
                if (parsed && typeof parsed.f === 'number' && typeof parsed.t === 'number' && now - parsed.t < SRC_HEALTH_TTL_MS)
                    srcHealthMem.set(url, parsed);
            }
            catch { }
        }
    }
    catch { }
}
async function healthScores(urls) {
    await healthLoadOnce();
    const now = Date.now();
    const scores = new Map();
    const missing = [];
    for (const url of urls) {
        const entry = srcHealthMem.get(url);
        if (entry)
            scores.set(url, entry.f * Math.max(0, 1 - (now - entry.t) / SRC_HEALTH_TTL_MS));
        else
            missing.push(url);
    }
    if (missing.length && redisReady) {
        try {
            for (let i = 0; i < missing.length; i += 256) {
                const batch = missing.slice(i, i + 256);
                const values = await redis.hmget(SRC_HEALTH_KEY, ...batch);
                batch.forEach((url, index) => {
                    const rawValue = values[index];
                    if (!rawValue)
                        return;
                    try {
                        const parsed = JSON.parse(rawValue);
                        if (parsed && typeof parsed.f === 'number' && typeof parsed.t === 'number' && now - parsed.t < SRC_HEALTH_TTL_MS) {
                            srcHealthMem.set(url, parsed);
                            scores.set(url, parsed.f * Math.max(0, 1 - (now - parsed.t) / SRC_HEALTH_TTL_MS));
                        }
                    }
                    catch { }
                });
            }
        }
        catch { }
    }
    return scores;
}
// Demote chronically stalling sources to the END of the server list — healthy
// order preserved, demoted relative order preserved, nothing removed.
async function demoteUnhealthyStreams(streams) {
    if (!streams || streams.length < 2)
        return streams;
    const urls = [...new Set(streams.map((stream) => stream.streamManifestUrl).filter(Boolean))];
    if (urls.length < 2)
        return streams;
    const scores = await healthScores(urls);
    const demoted = new Set(streams.filter((stream) => (scores.get(stream.streamManifestUrl || '') || 0) >= SRC_HEALTH_DEMOTE_SCORE));
    if (!demoted.size || demoted.size === streams.length)
        return streams;
    return [...streams.filter((stream) => !demoted.has(stream)), ...streams.filter((stream) => demoted.has(stream))];
}
fastify.post('/api/v1/stream-report', async (request, reply) => {
    const body = (request.body || {});
    if (!body.url || !/^https?:\/\//i.test(body.url))
        return reply.code(400).send({ status: 'error', message: 'Invalid or missing url' });
    const faultScore = healthFaultScore(body.stats);
    if (faultScore > 0)
        await healthRecord(body.url, faultScore);
    void (0, supabase_1.recordHealth)(body.url, 'client-report', { referer: body.referer || '', ua: body.ua || '', title: body.title || '', stats: body.stats || null, faultScore });
    await policeLoad();
    await policeAdd(body.url, 'client-report', { referer: body.referer, ua: body.ua, title: body.title });
    doctorCounters.reported++;
    if (redisReady) {
        try {
            await redis.lpush(DOCTOR_REPORTS_KEY, JSON.stringify({ url: body.url, referer: body.referer || '', ua: body.ua || '', title: body.title || '', stats: body.stats || null, faultScore, at: Date.now() }));
            await redis.ltrim(DOCTOR_REPORTS_KEY, 0, 199);
            await redis.expire(DOCTOR_REPORTS_KEY, 7 * 24 * 3600);
        }
        catch { }
    }
    void runLinkDoctor();
    return { status: 'success', queued: true, message: 'Link taken down for treatment' };
});
fastify.get('/api/v1/diagnostics', async () => {
    await doctorLoadLog();
    await policeLoad();
    const now = Date.now();
    return {
        status: 'success',
        timestamp: new Date().toISOString(),
        uptimeSeconds: Math.round(process.uptime()),
        pool: { size: (await EpicPool.load()).length, max: EPIC_POOL_MAX },
        dead: { count: [...deadStreams.keys()].filter((u) => deadStreamState(u)).length, ttlSeconds: Math.round(DEAD_STREAM_TTL_MS / 1000) },
        police: {
            quarantined: policeQuarantine.size,
            max: POLICE_MAX,
            entries: [...policeQuarantine.values()].slice(0, 30).map((q) => ({ url: q.url, reason: q.reason, attempts: q.attempts, ageSeconds: Math.round((now - q.at) / 1000) }))
        },
        health: {
            tracked: srcHealthMem.size,
            demoteThreshold: SRC_HEALTH_DEMOTE_SCORE,
            ttlMs: SRC_HEALTH_TTL_MS,
            worst: [...srcHealthMem.entries()].sort((a, b) => b[1].f - a[1].f).slice(0, 10).map(([url, state]) => ({ url: url.slice(0, 120), score: state.f, ageSeconds: Math.round((now - state.t) / 1000) }))
        },
        counters: doctorCounters,
        log: doctorLog
    };
});
// 6. BRUTAL FORCE ENDPOINT (Enhanced)
fastify.get('/api/v1/brutal-scan', async (request, reply) => {
    try {
        if (RENDER_CACHE_ONLY)
            return { status: 'success', source: 'redis', count: 0, data: [] };
        const { category, limit } = request.query;
        console.log('[BRUTAL] Starting brute force scan...');
        const catalog = await IptvCatalog.load();
        const allEntries = [...catalog.SPORTS, ...catalog.TV];
        const targetEntries = category
            ? allEntries.filter((entry) => {
                const group = (entry.group || '').toLowerCase();
                if (category === 'SPORTS')
                    return group.includes('sport');
                if (category === 'MUSIC')
                    return group.includes('music');
                return true;
            })
            : allEntries;
        const take = Number.parseInt(limit || '', 10);
        const slices = targetEntries.slice(0, take);
        const results = [];
        for (let i = 0; i < slices.length; i++) {
            const entry = slices[i];
            try {
                const extraStreams = await BrutalScraper.scrapeBrutal(entry.url);
                const shadowStreams = await ShadowNetwork.fetchShadowData(entry.url);
                if (extraStreams.length > 0 || shadowStreams.length > 0) {
                    shadowStreams.forEach((stream) => {
                        results.push({
                            id: `shadow-${Date.now()}-${i}-${Math.random().toString(36).substr(2, 9)}`,
                            category: 'TV',
                            title: `${ScrapeEngine.cleanTitle(entry.title)} [Shadow Mirror]`,
                            description: `Shadow Network Find: ${stream.title}`,
                            thumbnailUrl: entry.logo || '',
                            streamManifestUrl: stream.url,
                            isLive: true,
                            country: entry.country || '',
                            countryName: countryName(entry.country || ''),
                            userAgent: stream.userAgent || '',
                            referer: stream.referer || ''
                        });
                    });
                    extraStreams.forEach((stream) => {
                        results.push({
                            id: `brutal-${Date.now()}-${i}-${extraStreams.indexOf(stream)}`,
                            category: 'TV',
                            title: `${ScrapeEngine.cleanTitle(entry.title)} [Scraped]`,
                            description: `Brute Force Find: ${stream.title}`,
                            thumbnailUrl: entry.logo || '',
                            streamManifestUrl: stream.url,
                            isLive: true,
                            country: entry.country || '',
                            countryName: countryName(entry.country || ''),
                            userAgent: stream.userAgent || '',
                            referer: stream.referer || ''
                        });
                    });
                }
                if (!results.some(r => r.streamManifestUrl === entry.url)) {
                    results.push({
                        id: `original-${i}`,
                        category: category === 'SPORTS' ? 'SPORTS' : 'TV',
                        title: ScrapeEngine.cleanTitle(entry.title),
                        description: `${entry.group || category} • Live`,
                        thumbnailUrl: entry.logo || '',
                        streamManifestUrl: entry.url,
                        isLive: true,
                        country: entry.country || '',
                        countryName: countryName(entry.country || ''),
                        userAgent: entry.userAgent || '',
                        referer: entry.referer || ''
                    });
                }
            }
            catch (error) {
                console.warn(`Failed to process ${entry.url}: ${error}`);
                if (!results.some(r => r.streamManifestUrl === entry.url)) {
                    results.push({
                        id: `fallback-${i}`,
                        category: category === 'SPORTS' ? 'SPORTS' : 'TV',
                        title: ScrapeEngine.cleanTitle(entry.title),
                        description: `${entry.group || category} • Live`,
                        thumbnailUrl: entry.logo || '',
                        streamManifestUrl: entry.url,
                        isLive: true,
                        country: entry.country || '',
                        countryName: countryName(entry.country || ''),
                        userAgent: entry.userAgent || '',
                        referer: entry.referer || ''
                    });
                }
            }
        }
        console.log(`[BRUTAL] Scan complete. Found ${results.length} sections.`);
        const visibleResults = visibleLiveSections(results);
        return { status: 'success', timestamp: new Date().toISOString(), count: visibleResults.length, data: visibleResults };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Brute force scan failed' });
    }
});
// 7. EPICSPORT DEEP-LINK ENDPOINT (Jtoken bypass + mirror network)
const describeEpic = (entry) => {
    let kind = 'Embed';
    try {
        const host = new url_1.URL(entry.url).hostname;
        if (/\.m3u8(\?|$)/i.test(entry.url))
            kind = 'HLS';
        else if (/\.mpd(\?|$)/i.test(entry.url))
            kind = 'DASH';
        else if (/\.mp4(\?|$)/i.test(entry.url))
            kind = 'MP4';
        return `EpicSport • ${kind} • ${host}${entry.clearkey ? ' • ClearKey ready' : ''}`;
    }
    catch {
        return 'EpicSport • Stream';
    }
};
fastify.get('/api/v1/epic-scan', async (request, reply) => {
    try {
        const { limit, refresh } = request.query;
        const maxMatches = Math.max(1, Math.min(60, Number.parseInt(limit || String(EPIC_SCAN_MAX_MATCHES), 10) || EPIC_SCAN_MAX_MATCHES));
        const renderEpic = (data, source) => ({ status: 'success', source, timestamp: new Date().toISOString(), count: data.length, data: data.map((entry, index) => ({
                id: `epic-${index}`,
                category: 'SPORTS',
                title: entry.title || 'EpicSport Live',
                description: describeEpic(entry),
                thumbnailUrl: entry.logo || '',
                streamManifestUrl: `/api/v1/proxy?url=${encodeURIComponent(entry.url)}&ref=${encodeURIComponent(entry.referer || 'https://epicsport.live/')}&ua=${encodeURIComponent(entry.userAgent || '')}`,
                isLive: true,
                country: entry.country || '',
                countryName: countryName(entry.country || ''),
                userAgent: entry.userAgent || '',
                referer: entry.referer || ''
            })) });
        if (!refresh) {
            const pooled = (await loadEpicEntries(maxMatches * 3)).filter((entry) => !isQuarantined(entry.url) && !isStreamDead(entry.url));
            if (pooled.length > 0)
                return renderEpic(pooled.slice(0, maxMatches), 'pool');
        }
        const entries = await EpicSportScraper.scrape(maxMatches);
        if (entries.length > 0)
            await EpicPool.merge(entries);
        return renderEpic(entries, 'live');
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'EpicSport scan failed' });
    }
});
// 7c. SCOUT INGEST — the Cloudflare scout worker (worker/) scrapes + decrypts
//     EpicSport streams off-Render and posts the healthy links here. Render
//     only merges (cheap) and stamps epic:worker_ts so its own scrape cycle
//     can stand down while the scout keeps the pool fresh.
// Authorized sports-source ingestion. Separate from the EpicSport pool.
fastify.post('/api/v1/sports/ingest', async (request, reply) => {
    const secret = process.env.WORKER_SECRET || '';
    if (!secret) {
        return reply.code(503).send({
            status: 'error',
            message: 'Worker ingest not configured'
        });
    }
    const provided = String(request.headers['x-worker-secret'] || '');
    if (provided !== secret) {
        return reply.code(401).send({ status: 'error', message: 'Unauthorized' });
    }
    const body = (request.body || {});
    const incoming = Array.isArray(body.entries) ? body.entries.slice(0, 50) : [];
    const accepted = [];
    for (const item of incoming) {
        if (!item || typeof item.url !== 'string')
            continue;
        let parsed;
        try {
            parsed = new url_1.URL(item.url);
        }
        catch {
            continue;
        }
        if (parsed.protocol !== 'https:')
            continue;
        const platform = findSportsPlatform(item.url);
        if (!platform)
            continue;
        // Registry membership does not grant permission to extract or relay streams.
        // Only authorized public listings and broadcaster sources can be activated.
        const record = {
            id: Buffer.from(item.url).toString('base64url').slice(0, 80),
            url: item.url,
            title: String(item.title || 'Sports source').slice(0, 180),
            eventId: String(item.eventId || '').slice(0, 120),
            sport: String(item.sport || '').slice(0, 60),
            league: String(item.league || '').slice(0, 100),
            source: platform.name,
            status: 'needs_authorization',
            updatedAt: new Date().toISOString()
        };
        accepted.push(record);
    }
    const key = 'sports:source_registry:v1';
    let existing = [];
    try {
        const stored = await redis.get(key);
        if (stored) {
            const parsed = JSON.parse(stored);
            if (Array.isArray(parsed))
                existing = parsed;
        }
        const byUrl = new Map(existing.map((item) => [item.url, item]));
        for (const item of accepted)
            byUrl.set(item.url, item);
        const records = Array.from(byUrl.values()).slice(-500);
        await redis.set(key, JSON.stringify(records), 'EX', 24 * 60 * 60);
        return {
            status: 'success',
            received: incoming.length,
            accepted: accepted.length,
            stored: records.length,
            expirySeconds: 86400,
            message: 'Sources registered. Authorization is required before activation.'
        };
    }
    catch (error) {
        request.log.error(error, 'Sports source ingestion failed');
        return reply.code(500).send({
            status: 'error',
            message: 'Unable to store sports sources'
        });
    }
});
fastify.post('/api/v1/epic/ingest', async (request, reply) => {
    const secret = process.env.WORKER_SECRET || '';
    if (!secret)
        return reply.code(503).send({ status: 'error', message: 'Worker ingest not configured' });
    const provided = String(request.headers['x-worker-secret'] || '');
    if (provided !== secret)
        return reply.code(401).send({ status: 'error', message: 'Unauthorized' });
    const body = (request.body || {});
    const incoming = Array.isArray(body.entries) ? body.entries.slice(0, 120) : [];
    const streamPattern = /\.m3u8(\?|$)|\.mpd(\?|$)|\.mp4(\?|$)/i;
    const clean = incoming.filter((e) => e && typeof e.url === 'string' && /^https?:\/\//.test(e.url) && streamPattern.test(e.url));
    if (!clean.length)
        return reply.code(400).send({ status: 'error', message: 'No valid entries' });
    const normalized = clean.map((e) => ({
        url: e.url,
        title: e.title || 'EpicSport Stream',
        logo: e.logo || '',
        group: 'EpicSport',
        tvgId: e.tvgId || '',
        country: e.country || '',
        userAgent: e.userAgent || '',
        referer: e.referer || '',
        clearkey: e.clearkey || ''
    }));
    // Cloudflare has already probed these links before posting them. In Render's
    // cache-only mode, trust that fresh authenticated result over a stale local
    // death mark that could hide a working link from the frontend.
    if (RENDER_CACHE_ONLY)
        for (const entry of normalized)
            markStreamVerified(entry.url);
    const size = await EpicPool.append(normalized);
    await cacheSet('epic:worker_ts', String(Date.now()), 30 * 60);
    MEMORY_CACHE.delete('mem:empire:ALL:all:-:600:auto');
    if (redisReady) {
        try {
            await redis.del('empire:ALL:all:-:600:auto');
        }
        catch { }
    }
    lastSupabaseEmpireSync = 0;
    const cachedEventsRaw = memoryGet('mem:sports_events:today') || await cacheGet('warm:sports_events:today');
    let missingLiveAfterIngest = lastMissingLive;
    const fastEventSync = cachedEventsRaw ? (async () => {
        try {
            const events = JSON.parse(cachedEventsRaw);
            if (Array.isArray(events) && events.length) {
                await mergeEpicServers(events);
                const json = JSON.stringify(events);
                memorySet('mem:sports_events:today', json);
                void cacheSet('warm:sports_events:today', json, 30 * 60);
                missingLiveAfterIngest = collectMissingLiveMatches(events);
                lastMissingLive = missingLiveAfterIngest;
                void cacheSet(MISSING_LIVE_CACHE_KEY, JSON.stringify(missingLiveAfterIngest), 300);
                await (0, supabase_1.syncEvents)(events);
                return;
            }
        }
        catch { }
        void refreshSupabaseEvents();
    })() : (void refreshSupabaseEvents(), Promise.resolve());
    await Promise.allSettled([
        (0, supabase_1.syncStreams)(normalized),
        fastEventSync,
        (0, supabase_1.recordScrape)({ scraped: incoming.length, alive: normalized.length, added: normalized.length, pool_size: size })
    ]);
    void fastify.inject({ method: 'GET', url: '/api/v1/empire?limit=600' }).catch(() => { });
    console.log(`[SCOUT] Ingested ${normalized.length} link(s) -> pool ${size} (missing live: ${missingLiveAfterIngest.length})`);
    // Teach the scout what the pool already knows so it never re-scrapes a
    // page whose links are still fresh — only expired/dead/new pages.
    const pool = await EpicPool.load();
    const known = pool.slice(-120).map((e) => ({ r: e.referer || '', s: e.seen || 0, d: isStreamDead(e.url) }));
    return { status: 'success', added: normalized.length, poolSize: size, known, missingLive: missingLiveAfterIngest };
});
// 7b. DEEP-SCAN ENDPOINT — multi-layer deobfuscation against any public page:
//     fetches the page, runs fixpoint decoding (base64/XOR/percent/packer/etc.),
//     returns every stream found with its decoding chain + proxy-ready URL.
fastify.get('/api/v1/deep-scan', async (request, reply) => {
    try {
        const { url, limit, refresh } = request.query;
        if (!url || !/^https?:\/\//i.test(url))
            return reply.code(400).send({ status: 'error', message: 'Missing or invalid url parameter' });
        const take = Math.max(1, Math.min(300, Number.parseInt(limit || '100', 10) || 100));
        const cacheKey = `deepscan:${url}`;
        if (!refresh) {
            const cached = await cacheGet(cacheKey);
            if (cached) {
                try {
                    const parsed = JSON.parse(cached);
                    if (Array.isArray(parsed) && parsed.length > 0) {
                        return { status: 'success', source: 'cache', timestamp: new Date().toISOString(), count: Math.min(parsed.length, take), url, data: parsed.slice(0, take).map((s, i) => ({ ...s, id: `deep-${i}`, proxiedUrl: `/api/v1/proxy?url=${encodeURIComponent(s.url)}&ref=${encodeURIComponent(s.referer || url)}&ua=${encodeURIComponent(s.userAgent || '')}` })) };
                    }
                }
                catch { }
            }
        }
        console.log(`[DEEP] Scanning ${url}`);
        const response = await fetch(url, {
            headers: { 'user-agent': PROXY_USER_AGENTS[0], 'accept': 'text/html,application/xhtml+xml,*/*;q=0.8', 'accept-language': 'en-US,en;q=0.9' },
            signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
            redirect: 'follow'
        });
        const html = await response.text();
        const finalUrl = response.url || url;
        const streams = (0, deep_scraper_1.deepHarvest)(html, finalUrl);
        for (const stream of streams)
            if (stream.kind === 'hls')
                enqueueStreamProbe(stream.url);
        if (streams.length > 0)
            await cacheSet(cacheKey, JSON.stringify(streams), 600);
        console.log(`[DEEP] ${finalUrl} -> ${streams.length} stream(s)`);
        return { status: 'success', source: 'live', timestamp: new Date().toISOString(), count: Math.min(streams.length, take), url: finalUrl, data: streams.slice(0, take).map((s, i) => ({ ...s, id: `deep-${i}`, proxiedUrl: `/api/v1/proxy?url=${encodeURIComponent(s.url)}&ref=${encodeURIComponent(s.referer || finalUrl)}&ua=${encodeURIComponent(s.userAgent || '')}` })) };
    }
    catch (error) {
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Deep scan failed' });
    }
});
// 8. EMPIRE ENGINE — one unified feed for the whole app:
//    Channels (TV) + Sports (catalog + EpicSport decrypted deep-links) + Music + Live.
//    Filters dead streams, supports search/country/category/limit. Proxy-ready URLs.
let lastSupabaseEmpireSync = 0;
function maybeSyncEmpireSnapshot(wanted, countryKey, query, epicMode, data) {
    if (wanted === 'ALL' && !countryKey && !query && epicMode !== 'live' && (0, supabase_1.supabaseEnabled)() && Date.now() - lastSupabaseEmpireSync > 120_000) {
        lastSupabaseEmpireSync = Date.now();
        void (0, supabase_1.saveSnapshot)('empire', data);
    }
}
fastify.get('/api/v1/empire', async (request, reply) => {
    try {
        const { category, country, q, limit, epic } = request.query;
        const wanted = (category || 'ALL').trim().toUpperCase();
        const countryKey = (country || '').trim().toLowerCase();
        const take = Number.parseInt(limit || '600', 10) || 600;
        const query = (q || '').trim().toLowerCase();
        const epicMode = (epic || 'auto').toLowerCase(); // auto=cache, live=force rescan, off=skip
        const cacheKey = `empire:${wanted}:${countryKey || 'all'}:${query || '-'}:${take}:${epicMode}`;
        const empireMemKey = `mem:${cacheKey}`;
        if (epicMode !== 'live') {
            const memHit = memoryGet(empireMemKey);
            if (memHit) {
                try {
                    const parsed = JSON.parse(memHit);
                    if (Array.isArray(parsed) && parsed.length) {
                        maybeSyncEmpireSnapshot(wanted, countryKey, query, epicMode, parsed);
                        return { status: 'success', source: 'mem-cache', timestamp: new Date().toISOString(), count: parsed.length, data: parsed };
                    }
                }
                catch { }
            }
            const cached = await cacheGet(cacheKey);
            if (cached) {
                try {
                    const parsed = JSON.parse(cached);
                    if (Array.isArray(parsed) && parsed.length) {
                        maybeSyncEmpireSnapshot(wanted, countryKey, query, epicMode, parsed);
                        return { status: 'success', source: 'cache', timestamp: new Date().toISOString(), count: parsed.length, data: parsed };
                    }
                }
                catch { }
            }
        }
        const parts = [];
        // --- Catalog channels (TV / SPORTS / MUSIC / MOVIES / SERIES / KIDS / NEWS / DOCS) ---
        const catalog = await IptvCatalog.load();
        const CHANNEL_CATEGORIES = ['TV', 'SPORTS', 'MUSIC', 'MOVIES', 'SERIES', 'KIDS', 'NEWS', 'DOCS'];
        const wantChannels = wanted === 'ALL' || wanted === 'LIVE' || CHANNEL_CATEGORIES.includes(wanted);
        if (wantChannels) {
            let entries = [];
            if (countryKey && countryKey !== 'all') {
                entries = await IptvCatalog.countryEntries(countryKey);
            }
            else if (CHANNEL_CATEGORIES.includes(wanted)) {
                entries = catalog[wanted] || [];
            }
            else {
                entries = [...catalog.SPORTS, ...catalog.TV, ...catalog.MUSIC, ...catalog.MOVIES, ...catalog.SERIES, ...catalog.KIDS, ...catalog.NEWS, ...catalog.DOCS];
            }
            const epicBudget = (wanted === 'ALL' || wanted === 'SPORTS' || wanted === 'LIVE') ? 15 : 0;
            const perCategoryCap = wanted === 'ALL' || wanted === 'LIVE' ? Math.ceil(Math.max(take - epicBudget, 0) / CHANNEL_CATEGORIES.length) : Math.max(take - epicBudget, 0);
            const seen = new Set();
            const addedByCat = { TV: 0, SPORTS: 0, MUSIC: 0, MOVIES: 0, SERIES: 0, KIDS: 0, NEWS: 0, DOCS: 0 };
            for (const entry of entries) {
                const cat = IptvCatalog.categoryFor(entry.group || '', entry.title);
                if (CHANNEL_CATEGORIES.includes(wanted) && cat !== wanted)
                    continue;
                if (addedByCat[cat] >= perCategoryCap) {
                    if (CHANNEL_CATEGORIES.every((key) => addedByCat[key] >= perCategoryCap))
                        break;
                    continue;
                }
                if (!ScrapeEngine.isPlayable(entry) || seen.has(entry.url))
                    continue;
                seen.add(entry.url);
                if (query && !`${entry.title} ${entry.group}`.toLowerCase().includes(query))
                    continue;
                if (isStreamDead(entry.url) || isQuarantined(entry.url))
                    continue;
                const sportsNetwork = cat === 'SPORTS' ? matchOfficialNetwork(entry.title) : undefined;
                parts.push({
                    id: `empire-ch-${seen.size}`,
                    category: cat,
                    title: ScrapeEngine.cleanTitle(entry.title),
                    description: `${sportsNetwork?.name || entry.group || cat} • Live${sportsNetwork ? '' : ''}`,
                    thumbnailUrl: entry.logo || '',
                    streamManifestUrl: entry.url,
                    isLive: true,
                    country: countryKey || entry.country || '',
                    countryName: countryName(countryKey || entry.country || ''),
                    userAgent: entry.userAgent || '',
                    referer: entry.referer || ''
                });
                addedByCat[cat]++;
                enqueueStreamProbe(entry.url);
            }
        }
        // --- EpicSport decrypted deep-links (Sports) ---
        // Epic is one source among many (TNT, Sky, ESPN, beIN, DAZN, ...): if the scan
        // cache is empty, trigger it in the background and serve the catalog channels
        // right away instead of blocking the whole feed on the EpicSport bypass.
        if (wanted === 'ALL' || wanted === 'SPORTS' || wanted === 'LIVE') {
            try {
                let epicEntries = [];
                if (epicMode === 'off') {
                    epicEntries = await loadEpicEntries(60);
                }
                else {
                    if (epicMode === 'auto')
                        epicEntries = await loadEpicEntries(60);
                    if (!epicEntries.length) {
                        void EpicSportScraper.scrape(EPIC_SCAN_MAX_MATCHES)
                            .then((found) => { if (found.length)
                            return EpicPool.merge(found); })
                            .catch(() => { });
                        console.log('[Empire] EpicSport pool empty — scanning in background, catalog channels served now');
                    }
                }
                for (const [index, entry] of epicEntries.entries()) {
                    if (!entry.url || isStreamDead(entry.url) || isQuarantined(entry.url))
                        continue;
                    const label = /play\.php\?id=|tolive\//i.test(entry.url) ? 'Player Link' : /\.mpd(\?|$)/i.test(entry.url) ? 'Decrypted DASH' : /\.m3u8(\?|$)/i.test(entry.url) ? 'Decrypted HLS' : 'Stream';
                    // Keep the fixture name from the source page in the description — the player's
                    // dynamic search uses title+description, so without it a match card can never
                    // find (or reject) the right fixture in this pool.
                    const matchName = entry.title && entry.title !== 'EpicSport Stream' ? entry.title : '';
                    parts.push({
                        id: `empire-epic-${index}`,
                        category: 'SPORTS',
                        title: `EpicSport ${label} ${index + 1}`,
                        description: `${label} • ${(() => { try {
                            return new url_1.URL(entry.url).hostname;
                        }
                        catch {
                            return 'epicsport';
                        } })()}${entry.clearkey ? ' • ClearKey ready' : ''}${matchName ? ` • ${matchName}` : ''}`,
                        thumbnailUrl: '',
                        streamManifestUrl: entry.url,
                        isLive: true,
                        country: '',
                        countryName: '',
                        userAgent: entry.userAgent || '',
                        referer: entry.referer || 'https://epicsport.live/'
                    });
                }
            }
            catch (e) {
                console.warn(`[Empire] EpicSport merge failed: ${e}`);
            }
        }
        const dedup = new Map();
        for (const section of parts) {
            if (!dedup.has(section.streamManifestUrl))
                dedup.set(section.streamManifestUrl, section);
        }
        const data = [...dedup.values()].slice(0, take);
        await cacheSet(cacheKey, JSON.stringify(data), 120);
        memorySet(empireMemKey, JSON.stringify(data));
        maybeSyncEmpireSnapshot(wanted, countryKey, query, epicMode, data);
        return { status: 'success', source: 'live', timestamp: new Date().toISOString(), count: data.length, data };
    }
    catch (error) {
        const stale = epicMode !== 'live' ? memoryGet(empireMemKey, true) : null;
        if (stale) {
            try {
                const parsed = JSON.parse(stale);
                if (Array.isArray(parsed) && parsed.length) {
                    console.warn(`[MemoryCache] empire rebuild failed — serving stale: ${error}`);
                    return { status: 'success', source: 'stale-cache', timestamp: new Date().toISOString(), count: parsed.length, data: parsed };
                }
            }
            catch { }
        }
        console.error(error);
        reply.code(500).send({ status: 'error', message: 'Empire feed failed' });
    }
});
// Start Server
const start = async () => {
    // Avoid starting listeners when this module is imported by another file.
    if (require.main !== module)
        return;
    try {
        TcpSocketEngine.start().catch((e) => console.warn(`[TCP] Engine skipped: ${e}`));
        // Always connect to Upstash Redis at startup (lazyConnect=true requires explicit connect).
        redis.connect().catch((e) => console.warn(`[Redis] Initial connect failed: ${e}`));
        await fastify.listen({ port: PORT, host: '0.0.0.0' });
        console.log(`StreamHunt v5+ (TCP + Brutal) aggregation backend running`);
        console.log(`HTTP: ${PORT}, TCP: ${TCP_PORT}`);
        // Keep-alive: self-ping so hosted free tiers (Render) never idle-sleep.
        const externalUrl = process.env.RENDER_EXTERNAL_URL;
        if (externalUrl) {
            setInterval(() => {
                fetch(externalUrl).catch(() => { });
            }, 10 * 60 * 1000).unref();
            console.log(`Keep-alive enabled: ${externalUrl}`);
        }
        if (RENDER_CACHE_ONLY) {
            // CF scout owns scraping. Render reads Upstash for warm cache (catalog + epic pool).
            console.log('[Mode] Render cache-read + CF scout: loading catalog & pool from Upstash Redis...');
            getAllLiveSections().catch((error) => console.warn(`Cache warmup failed: ${error}`));
            if ((0, supabase_1.supabaseEnabled)()) {
                void refreshSupabaseEvents();
                setTimeout(() => {
                    void fastify.inject({ method: 'GET', url: '/api/v1/countries' }).catch(() => { });
                    void fastify.inject({ method: 'GET', url: '/api/v1/empire?limit=600' }).catch(() => { });
                }, 12_000).unref();
            }
            else {
                SportsFinder.getEvents().catch((error) => console.warn(`Sports warmup failed: ${error}`));
            }
            const poolRefresh = setInterval(() => {
                EpicPool.load().catch((e) => console.warn(`[EPIC] Pool refresh failed: ${e}`));
            }, 5 * 60 * 1000);
            poolRefresh.unref();
            void runLinkDoctor();
            const doctorTimer2 = setInterval(() => { void runLinkDoctor(); }, DOCTOR_INTERVAL_MS);
            doctorTimer2.unref();
            console.log('[Mode] RENDER_CACHE_ONLY — scraping disabled, Redis reads active');
        }
        else {
            getAllLiveSections().catch((error) => console.warn(`Cache warmup failed: ${error}`));
            SportsFinder.getEvents().catch((error) => console.warn(`Sports warmup failed: ${error}`));
            scanCatalogInBackground().catch((error) => console.warn(`Background stream scan failed: ${error}`));
            const streamScanTimer = setInterval(() => {
                scanCatalogInBackground().catch((error) => console.warn(`Background stream scan failed: ${error}`));
            }, Math.max(30000, Math.floor(DEAD_STREAM_TTL_MS / 2)));
            streamScanTimer.unref();
            // Non-stop EpicSport harvester: every cycle scrapes, health-checks, and MERGES
            // the results into the rolling pool — links accumulate, stale ones get pruned.
            const epicCycle = async () => {
                try {
                    if (proxyInflight >= PROXY_LOAD_SHED) {
                        console.log(`[EPIC] Shed: ${proxyInflight} stream(s) in flight — skipping scan cycle`);
                        return;
                    }
                    // Scout stand-down: if the Cloudflare scout refreshed the pool recently,
                    // Render skips its own scrape and saves the CPU for serving viewers.
                    const workerStamp = Number.parseInt((await cacheGet('epic:worker_ts')) || '0', 10);
                    if (workerStamp && Date.now() - workerStamp < 20 * 60 * 1000) {
                        if (lastMissingLive.length > 0) {
                            const eventsRaw = memoryGet('mem:sports_events:today') || await cacheGet('warm:sports_events:today');
                            if (eventsRaw) {
                                try {
                                    void notifyScoutMissingLive(JSON.parse(eventsRaw), 'epicCycle');
                                }
                                catch { }
                            }
                        }
                        console.log('[EPIC] Scout refreshed the pool recently — skipping Render scrape');
                        return;
                    }
                    const found = await EpicSportScraper.scrape(EPIC_SCAN_MAX_MATCHES);
                    if (found.length) {
                        const size = await EpicPool.merge(found);
                        console.log(`[EPIC] Pool merged -> ${size} healthy link(s)`);
                    }
                    else {
                        await EpicPool.merge([]);
                        console.log('[EPIC] Scan empty; pool revalidated');
                    }
                }
                catch (e) {
                    console.warn(`[EPIC] Warm cycle failed: ${e}`);
                }
            };
            void epicCycle();
            const epicWarmTimer = setInterval(epicCycle, 5 * 60 * 1000);
            epicWarmTimer.unref();
            // Second sports source: livetv.sx. Every 10 min, staggered 2.5 min from the
            // EpicSport cycle so the two scans never overlap on the 512 MB instance.
            const livetvCycle = async () => {
                try {
                    if (proxyInflight >= PROXY_LOAD_SHED) {
                        console.log(`[LIVETV] Shed: ${proxyInflight} stream(s) in flight — skipping scan cycle`);
                        return;
                    }
                    const found = await LivetvScraper.scrape(Math.max(EPIC_SCAN_MAX_MATCHES, 60));
                    if (found.length) {
                        const size = await EpicPool.merge(found);
                        console.log(`[LIVETV] Pool merged -> ${size} healthy link(s)`);
                    }
                }
                catch (e) {
                    console.warn(`[LIVETV] Warm cycle failed: ${e}`);
                }
            };
            const livetvWarmTimer = setInterval(livetvCycle, 10 * 60 * 1000);
            livetvWarmTimer.unref();
            const livetvKick = setTimeout(() => { void livetvCycle(); }, 150 * 1000);
            livetvKick.unref();
            // Link Doctor: drains client reports, repairs/prunes links, sweeps the pool.
            void runLinkDoctor();
            const doctorTimer = setInterval(() => { void runLinkDoctor(); }, DOCTOR_INTERVAL_MS);
            doctorTimer.unref();
            console.log(`Link Doctor armed: every ${Math.round(DOCTOR_INTERVAL_MS / 1000)}s`);
        }
    }
    catch (err) {
        console.error(err);
        process.exit(1);
    }
};
start();
