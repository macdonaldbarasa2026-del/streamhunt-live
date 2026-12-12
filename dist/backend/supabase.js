"use strict";
// Supabase bridge (PostgREST over fetch — no new dependency).
// Render remains the player/proxy server; this module only pushes the data the
// Cloudflare edge serves fresh: matches, their streams, health and snapshots.
// Uses the publishable anon key + a write-token-guarded RPC (see schema.sql).
// All credentials come from env; when unset every call is a safe no-op.
Object.defineProperty(exports, "__esModule", { value: true });
exports.supabaseEnabled = supabaseEnabled;
exports.syncEvents = syncEvents;
exports.syncStreams = syncStreams;
exports.recordHealth = recordHealth;
exports.saveSnapshot = saveSnapshot;
exports.recordScrape = recordScrape;
function baseUrl() {
    return String(process.env.SUPABASE_URL || '').replace(/\/+$/, '');
}
function publicKey() {
    return String(process.env.SUPABASE_ANON_KEY || process.env.SUPABASE_SERVICE_ROLE_KEY || '');
}
function token() {
    return String(process.env.SUPABASE_WRITE_TOKEN || '');
}
function supabaseEnabled() {
    return Boolean(baseUrl() && publicKey() && token());
}
async function rpc(fn, args) {
    if (!supabaseEnabled())
        return false;
    try {
        const response = await fetch(`${baseUrl()}/rest/v1/rpc/${fn}`, {
            method: 'POST',
            headers: {
                apikey: publicKey(),
                Authorization: `Bearer ${publicKey()}`,
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({ p_token: token(), ...args }),
            signal: AbortSignal.timeout(8000)
        });
        if (!response.ok) {
            console.warn(`[Supabase] ${fn} -> ${response.status} ${(await response.text()).slice(0, 200)}`);
            return false;
        }
        return true;
    }
    catch (error) {
        console.warn(`[Supabase] ${fn} failed: ${error}`);
        return false;
    }
}
// ESPN fixtures + their fresh streams. updated_at / last_seen are the freshness
// contract the edge RPC filters on.
async function syncEvents(events) {
    const matches = [];
    const streams = [];
    const links = [];
    const now = new Date().toISOString();
    const seen = new Set();
    for (const event of events) {
        matches.push({
            id: String(event.id),
            sport: String(event.sport || ''),
            league: String(event.league || ''),
            league_slug: String(event.leagueSlug || ''),
            name: String(event.name || ''),
            short_name: String(event.shortName || ''),
            home: event.homeTeam || {},
            away: event.awayTeam || {},
            state: String(event.state || 'pre'),
            status: String(event.status || ''),
            start_time: String(event.startTime || ''),
            venue: String(event.venue || ''),
            broadcasts: Array.isArray(event.broadcasts) ? event.broadcasts : [],
            espn_url: String(event.espnUrl || ''),
            stream_match: String(event.streamMatch || 'none')
        });
        for (const stream of (Array.isArray(event.streams) ? event.streams : [])) {
            const url = String(stream.streamManifestUrl || '');
            if (!/^https?:\/\//i.test(url))
                continue;
            if (!seen.has(url)) {
                seen.add(url);
                streams.push({
                    url,
                    title: String(stream.title || ''),
                    logo: String(stream.thumbnailUrl || ''),
                    user_agent: String(stream.userAgent || ''),
                    referer: String(stream.referer || ''),
                    source: 'catalog'
                });
            }
            links.push({
                match_id: String(event.id),
                stream_url: url,
                stream_id: String(stream.id || ''),
                title: String(stream.title || ''),
                thumbnail_url: String(stream.thumbnailUrl || ''),
                server: String(stream.server || ''),
                verified: Boolean(stream.verified),
                score: Number(stream.verified) * 2 + (String(stream.server || '').length > 0 ? 1 : 0)
            });
        }
    }
    return rpc('sh_sync_events', { p_matches: matches, p_streams: streams, p_links: links });
}
// Scraped links from the Cloudflare scout ingest.
async function syncStreams(entries, source = 'epic') {
    const now = new Date().toISOString();
    const rows = entries.map((entry) => ({
        url: String(entry.url || ''),
        title: String(entry.title || ''),
        logo: String(entry.logo || ''),
        grp: String(entry.group || ''),
        country: String(entry.country || ''),
        user_agent: String(entry.userAgent || ''),
        referer: String(entry.referer || ''),
        clearkey: String(entry.clearkey || ''),
        source,
        verified: true,
        last_seen: now,
        verified_at: now
    })).filter((row) => /^https?:\/\//i.test(String(row.url)));
    if (!rows.length)
        return false;
    return rpc('sh_upsert_streams', { p_rows: rows });
}
// Long-term archive: playback problems survive restarts and Redis expiry.
async function recordHealth(url, event, detail = {}) {
    return rpc('sh_record_health', { p_url: url, p_event: event, p_detail: detail });
}
// Long-term archive of whole feed payloads (empire, countries).
async function saveSnapshot(kind, payload) {
    return rpc('sh_save_snapshot', { p_kind: kind, p_payload: payload });
}
async function recordScrape(detail) {
    return rpc('sh_record_scrape', { p_detail: detail });
}
