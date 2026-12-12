"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.runDecoders = runDecoders;
exports.deepDecode = deepDecode;
exports.unwrapRedirect = unwrapRedirect;
exports.stripTracking = stripTracking;
exports.classifyStream = classifyStream;
exports.deepHarvest = deepHarvest;
const MAX_DECODE_INPUT = 400_000;
const MAX_DECODE_OUTPUT = 400_000;
const TRAILING = ',.;:!?"\'>';
const URL_SWEEP = /(?:https?:\/\/|(?<![\w:])\/\/)[^\s"'<>\\`)\]}|]+/gi;
const URL_PIPED = /(?:https?:\/\/|(?<![\w:])\/\/)[^\s"'<>\\`)\]}|]+(?:\|[^\s"'<>\\`)\]}|]+)*/gi;
const RELATIVE_MEDIA_RE = /(?<=['"\s(=])[\w./\-]+\.(?:m3u8|mpd|mp4|webm)(?:\?[\w.\-&=]*)?/gi;
const B64_CHUNK_RE = /(?:atob\(\s*|["'])([A-Za-z0-9+/_-]{24,}={0,2})(?:\s*\)|["'])/g;
const B64_BARE_RE = /(?<![A-Za-z0-9+/=_-])[A-Za-z0-9+/_-]{40,}={0,2}(?![A-Za-z0-9+/=_-])/g;
const DATA_URI_RE = /data:[\w.+-]+\/[\w.+-]+;base64,([A-Za-z0-9+/=_-]+)/g;
const HEX_BLOB_RE = /\b[0-9a-fA-F]{32,}\b/g;
const PACKER_RE = /eval\(function\(p,a,c,k,e,[dr]\)\{[\s\S]*?\}\(\s*(['"])([\s\S]*?)\1\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*(['"])([\s\S]*?)\5\.split\(\s*(['"])\\?\|\7/g;
const TRACKING_PARAMS = new Set([
    'utm_source', 'utm_medium', 'utm_campaign', 'utm_term', 'utm_content', 'fbclid',
    'gclid', 'dclid', 'msclkid', 'mc_cid', 'mc_eid', 'igshid', 'yclid', '_ga', 'ref_src'
]);
function matchAll(re, s) {
    const out = [];
    const rx = new RegExp(re.source, re.flags.includes('g') ? re.flags : re.flags + 'g');
    let m;
    while ((m = rx.exec(s)) !== null) {
        out.push(m);
        if (m.index === rx.lastIndex)
            rx.lastIndex++;
        if (out.length >= 500)
            break;
    }
    return out;
}
function printableRatio(buf) {
    if (!buf.length)
        return 0;
    let ok = 0;
    for (let i = 0; i < buf.length; i++) {
        const b = buf[i];
        if ((b >= 32 && b < 127) || b === 9 || b === 10 || b === 13)
            ok++;
    }
    return ok / buf.length;
}
function tryB64(s) {
    try {
        const normalized = s.replace(/-/g, '+').replace(/_/g, '/').replace(/=+$/, '');
        const padded = normalized + '='.repeat((4 - (normalized.length % 4)) % 4);
        const buf = Buffer.from(padded, 'base64');
        return buf.length ? buf : null;
    }
    catch {
        return null;
    }
}
function xorBuf(buf, key) {
    const out = Buffer.alloc(buf.length);
    if (typeof key === 'number') {
        for (let i = 0; i < buf.length; i++)
            out[i] = buf[i] ^ key;
        return out;
    }
    for (let i = 0; i < buf.length; i++)
        out[i] = buf[i] ^ key.charCodeAt(i % key.length);
    return out;
}
function decodeEntities(s) {
    return s
        .replace(/&#x([0-9a-fA-F]+);/g, (_m, h) => String.fromCharCode(parseInt(h, 16)))
        .replace(/&#(\d+);/g, (_m, d) => String.fromCharCode(parseInt(d, 10)))
        .replace(/&quot;/g, '"').replace(/&#39;/g, "'")
        .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
}
function unescapeCompat(s) {
    return s
        .replace(/%u([0-9a-fA-F]{4})/g, (_m, h) => String.fromCharCode(parseInt(h, 16)))
        .replace(/%([0-9a-fA-F]{2})/g, (_m, h) => String.fromCharCode(parseInt(h, 16)));
}
function safeDecodeURIComponent(s) {
    try {
        return decodeURIComponent(s);
    }
    catch {
        return unescapeCompat(s);
    }
}
function rot13(s) {
    return s.replace(/[a-zA-Z]/g, (c) => {
        const base = c <= 'Z' ? 65 : 97;
        return String.fromCharCode(((c.charCodeAt(0) - base + 13) % 26) + base);
    });
}
function unpackPacker(payload, base, count, words) {
    const enc = (n) => {
        if (n === 0)
            return '0';
        let out = '';
        while (n > 0) {
            const r = n % base;
            out = (r > 35 ? String.fromCharCode(r + 29) : r.toString(36)) + out;
            n = Math.floor(n / base);
        }
        return out;
    };
    let out = payload;
    for (let i = Math.min(count, words.length) - 1; i >= 0; i--) {
        if (!words[i])
            continue;
        out = out.replace(new RegExp(`\\b${enc(i)}\\b`, 'g'), () => words[i]);
    }
    return out;
}
function runDecoders(input) {
    const out = [];
    const push = (method, text) => {
        if (!text || text === input || text.length < 8 || text.length > MAX_DECODE_OUTPUT)
            return;
        const urlish = /https?:\/\/|%3a%2f%2f/i.test(text);
        if (text.length > 4000 && !urlish)
            return;
        out.push({ method, text });
    };
    const decodeB64 = (method, raw) => {
        const buf = tryB64(raw);
        if (!buf || printableRatio(buf) < 0.75)
            return;
        push(method, buf.toString('utf8'));
        if (buf.length <= 4096) {
            for (let key = 1; key < 256; key++) {
                const x = xorBuf(buf, key);
                if (printableRatio(x) < 0.7)
                    continue;
                const t = x.toString('utf8');
                if (/https?:\/\/|m3u8|mpd/i.test(t))
                    push(`${method}>xor-0x${key.toString(16).padStart(2, '0')}`, t);
            }
        }
    };
    for (const m of matchAll(B64_CHUNK_RE, input).slice(0, 24))
        if (m[1].length >= 12)
            decodeB64('base64', m[1]);
    for (const m of matchAll(B64_BARE_RE, input).slice(0, 12))
        decodeB64('base64-bare', m[0]);
    for (const m of matchAll(DATA_URI_RE, input).slice(0, 12))
        decodeB64('data-uri', m[1]);
    const encMatch = /(?:let|var|const)\s+encrypted\s*=\s*"([^"]{20,})"/.exec(input);
    if (encMatch) {
        const key = /(?:let|var|const)\s+decryptionKey\s*=\s*"([^"]+)"/.exec(input)?.[1] || 'SecureKey123!';
        const buf = tryB64(encMatch[1]);
        if (buf && buf.length <= 65536)
            push('key-xor', xorBuf(buf, key).toString('latin1'));
    }
    for (const m of matchAll(HEX_BLOB_RE, input).slice(0, 8)) {
        const hex = m[0];
        if (hex.length % 2)
            continue;
        const buf = Buffer.from(hex, 'hex');
        if (!buf.length || buf.length > 8192)
            continue;
        if (printableRatio(buf) > 0.75)
            push('hex-blob', buf.toString('utf8'));
        if (buf.length <= 4096) {
            for (let key = 1; key < 256; key++) {
                const x = xorBuf(buf, key);
                if (printableRatio(x) < 0.7)
                    continue;
                const t = x.toString('utf8');
                if (/https?:\/\/|m3u8|mpd/i.test(t))
                    push(`hex-blob>xor-0x${key.toString(16).padStart(2, '0')}`, t);
            }
        }
    }
    if (/%[0-9a-fA-F]{2}/.test(input)) {
        push('percent', safeDecodeURIComponent(input));
        push('unescape', unescapeCompat(input));
    }
    for (const m of matchAll(/(?:unescape|decodeURIComponent)\(\s*(['"])([\s\S]*?)\1\s*\)/g, input)) {
        push('unescape-call', safeDecodeURIComponent(m[2]));
    }
    for (const m of matchAll(/https?%3A%2F%2F[^\s"'<>\\`)\]}]+/gi, input)) {
        push('percent-path', safeDecodeURIComponent(m[0]));
    }
    if (/(?:\\x[0-9a-fA-F]{2}){6,}/.test(input)) {
        const decoded = input.replace(/(?:\\x[0-9a-fA-F]{2}){6,}/g, (run) => (run.replace(/\\x/g, '').match(/.{2}/g) || []).map((h) => String.fromCharCode(parseInt(h, 16))).join(''));
        push('hex-escape', decoded);
    }
    if (/(?:\\u[0-9a-fA-F]{4}){4,}/.test(input)) {
        const decoded = input.replace(/(?:\\u[0-9a-fA-F]{4}){4,}/g, (run) => (run.replace(/\\u/g, '').match(/.{4}/g) || []).map((h) => String.fromCharCode(parseInt(h, 16))).join(''));
        push('unicode-escape', decoded);
    }
    if (/\\\//.test(input) || /\\u002[fF]/.test(input)) {
        push('json-escape', input.replace(/\\u002[fF]/gi, '/').replace(/\\\//g, '/'));
    }
    for (const m of matchAll(/String\.fromCharCode\(\s*((?:\d{1,3}\s*,\s*){6,}\d{1,3})\s*\)/g, input)) {
        try {
            push('fromcharcode', m[1].split(',').map((n) => String.fromCharCode(parseInt(n.trim(), 10))).join(''));
        }
        catch { /* skip */ }
    }
    const rev = input.split('').reverse().join('');
    if (/https?:\/\//.test(rev))
        push('reverse', rev);
    push('rot13', rot13(input));
    const joined = input.replace(/(['"])\s*\+\s*\1/g, '');
    if (joined !== input)
        push('js-concat', joined);
    if (/&#/.test(input))
        push('html-entities', decodeEntities(input));
    for (const m of matchAll(PACKER_RE, input)) {
        try {
            push('packer', unpackPacker(m[2], parseInt(m[3], 10), parseInt(m[4], 10), m[6].split('|')));
        }
        catch { /* skip */ }
    }
    return out;
}
function stripCandidate(raw) {
    let u = raw.trim();
    while (u && TRAILING.includes(u[u.length - 1]))
        u = u.slice(0, -1);
    return u;
}
function sweepUrls(text) {
    const urls = [];
    const seen = new Set();
    for (const rx of [URL_PIPED, URL_SWEEP, RELATIVE_MEDIA_RE]) {
        for (const m of matchAll(rx, text)) {
            const stripped = stripCandidate(m[0]);
            if (stripped && !seen.has(stripped)) {
                seen.add(stripped);
                urls.push(stripped);
            }
            if (urls.length >= 400)
                return urls;
        }
    }
    return urls;
}
function deepDecode(input, maxLayers = 5, maxNodes = 48) {
    const found = new Map();
    const record = (text, chain) => {
        for (const raw of sweepUrls(text)) {
            const set = found.get(raw) || new Set();
            set.add(chain);
            found.set(raw, set);
        }
    };
    const seen = new Set();
    const queue = [{ text: input, chain: 'raw', depth: 0 }];
    seen.add(`${input.length}:${input.slice(0, 150)}`);
    let processed = 0;
    while (queue.length && processed < maxNodes) {
        const { text, chain, depth } = queue.shift();
        processed++;
        record(text, chain);
        if (depth >= maxLayers || text.length > MAX_DECODE_INPUT)
            continue;
        for (const { method, text: output } of runDecoders(text)) {
            const childChain = chain === 'raw' ? method : `${chain}>${method}`;
            record(output, childChain);
            const key = `${output.length}:${output.slice(0, 150)}`;
            if (seen.has(key))
                continue;
            seen.add(key);
            queue.push({ text: output, chain: childChain, depth: depth + 1 });
        }
    }
    return [...found.entries()].map(([url, chains]) => ({ url, chains: [...chains] }));
}
const TRACKED_HOST_HINTS = new Set(['google.com', 'youtube.com', 'lm.facebook.com', 'facebook.com', 'instagram.com']);
function unwrapRedirect(url, depth = 0) {
    if (depth > 3)
        return url;
    let p;
    try {
        p = new URL(url);
    }
    catch {
        return url;
    }
    const host = p.hostname.toLowerCase().replace(/^www\./, '');
    const q = p.searchParams;
    const candidates = [];
    if (p.search.startsWith('?http'))
        candidates.push(decodeURIComponent(p.search.slice(1)));
    if (TRACKED_HOST_HINTS.has(host)) {
        for (const key of ['q', 'url', 'u', 'dest', 'destination']) {
            const value = q.get(key);
            if (value)
                candidates.push(value);
        }
    }
    if (host === 'bing.com' && (q.get('u') || '').startsWith('a1')) {
        candidates.push(tryB64(q.get('u').slice(2))?.toString('utf8') || '');
    }
    if (host.endsWith('safelinks.protection.outlook.com') && q.get('url'))
        candidates.push(q.get('url'));
    for (const cand of candidates) {
        let dec = cand.replace(/&amp;/g, '&');
        if (!/^https?:\/\//i.test(dec)) {
            const b = tryB64(dec)?.toString('utf8') || '';
            if (/^https?:\/\//i.test(b))
                dec = b;
        }
        if (/^https?:\/\//i.test(dec) && dec !== url)
            return unwrapRedirect(dec, depth + 1);
    }
    return url;
}
function stripTracking(url) {
    try {
        const p = new URL(url);
        const all = [...p.searchParams.entries()];
        const kept = all.filter(([k]) => !TRACKING_PARAMS.has(k.toLowerCase()));
        if (kept.length === all.length)
            return url;
        p.search = kept.length ? `?${new URLSearchParams(kept).toString()}` : '';
        return p.toString();
    }
    catch {
        return url;
    }
}
function absolutize(u, base) {
    try {
        return new URL(u, base).toString();
    }
    catch {
        return null;
    }
}
function classifyStream(url) {
    const low = url.toLowerCase();
    if (/\.m3u8(\?|$)/.test(low))
        return 'hls';
    if (/\.mpd(\?|$)/.test(low))
        return 'dash';
    if (/\.mp4(\?|$)/.test(low))
        return 'mp4';
    if (/\/play\.php\?id=|\/tolive\//.test(low))
        return 'player';
    if (/\.(webm|mkv|flv)(\?|$)/.test(low))
        return 'file';
    if (/\.(ts|m4s|mp3|m4a|aac)(\?|$)/.test(low))
        return 'segment';
    return '';
}
function normalizeHarvestUrl(raw, base) {
    let u = raw.replace(/&amp;/g, '&').trim();
    if (!u || u.length > 2048 || /^(javascript|mailto|tel|data|blob|about):/i.test(u))
        return null;
    if (/%25[0-9a-fA-F]{2}/.test(u))
        return null;
    if (u.startsWith('//'))
        u = 'https:' + u;
    const abs = absolutize(u, base);
    if (!abs || !/^https?:\/\//i.test(abs))
        return null;
    const unwrapped = stripTracking(unwrapRedirect(abs));
    if (/\/\/(www\.)?(google|bing|lm\.facebook|facebook|instagram)\./i.test(unwrapped) && /[?&](q|u|url|dest|destination)=/i.test(unwrapped))
        return null;
    return unwrapped;
}
function normalizeCandidate(raw, base) {
    let first = raw.replace(/&amp;/g, '&').trim();
    if (/^https?%3A%2F%2F/i.test(first))
        first = safeDecodeURIComponent(first);
    const segments = first.split('|').map((s) => s.trim()).filter(Boolean);
    if (!segments.length)
        return null;
    let userAgent = '';
    let referer = '';
    for (const seg of segments.slice(1)) {
        const eq = seg.indexOf('=');
        if (eq < 0)
            continue;
        const key = seg.slice(0, eq).toLowerCase();
        const value = seg.slice(eq + 1);
        if (key === 'user-agent' && value && value !== '0')
            userAgent = value;
        else if (key === 'referer')
            referer = value === '0' || value === '1' ? '' : value;
        else if (key === 'origin' && !referer)
            referer = value;
    }
    const url = normalizeHarvestUrl(segments[0], base);
    if (!url)
        return null;
    return { url, userAgent, referer: referer ? absolutize(referer, base) || referer : '' };
}
function deepHarvest(input, pageUrl, opts = {}) {
    const results = new Map();
    for (const { url: raw, chains: allChains } of deepDecode(input, opts.maxLayers ?? 5, opts.maxNodes ?? 48)) {
        const candidate = normalizeCandidate(raw, pageUrl);
        if (!candidate)
            continue;
        const kind = classifyStream(candidate.url);
        if (!kind)
            continue;
        const chains = allChains.slice(0, 16);
        const entry = {
            url: candidate.url,
            kind,
            chain: chains[0] || 'raw',
            chains,
            userAgent: candidate.userAgent,
            referer: candidate.referer
        };
        const existing = results.get(candidate.url);
        if (existing) {
            existing.chains = [...new Set([...existing.chains, ...entry.chains])];
            existing.userAgent = existing.userAgent || entry.userAgent;
            existing.referer = existing.referer || entry.referer;
        }
        else {
            results.set(candidate.url, entry);
        }
    }
    return [...results.values()];
}
