//streamhunt v4.1-football
// Football matches only. No channel catalogue, no other genres.
// Every link must prove it belongs to the match (team-token attribution on the
// page it came from) and survive the probe before it is allowed into the pool.
// Live matches are filled to MIN_STREAMS_PER_MATCH distinct hosts by escalating
// through the player-route matrix, sibling mirrors and embed recursion.
//
// INGEST CONTRACT (unchanged):
//   POST env.RENDER_INGEST_URL  header x-worker-secret  body {entries:[entry]}
//   entry = {url,title,logo,group,tvgId,country,userAgent,referer,clearkey}
//
// READ API (new, bearer/x-api-key/x-worker-secret):
//   GET  /api/health                      no auth
//   GET  /api/status
//   GET  /api/matches?live=1&league=&q=&limit=&offset=   (ETag / If-None-Match)
//   GET  /api/matches/:key
//   GET  /api/stream/:key?i=0             302 to media
//   POST /api/run?mode=football|live&match=<key>&force=1
//   GET  /run                             legacy text summary
//
// Env: RENDER_INGEST_URL WORKER_SECRET API_TOKEN CORS_ORIGIN RENDER_WEBHOOK_URL
//      MAX_MATCHES MIN_STREAMS MAX_STREAMS MAX_PROBES MAX_ENTRIES MAX_SOURCES

const GATEWAY = 'https://epicsport.me';
const MIRRORS = ['https://epicsport.live', 'http://ww19.epicsport.me', 'https://epic-sports.live'];
const MIRROR_INDEX = 'https://mirrors.st/';
const DL_BASES = ['https://dlive.sx', 'https://thedaddy.pk', 'https://thedaddy.li'];
const PPV_CATEGORY_ANCHORS = ['#26', '#34', '#37', '#39', '#42', '#47', '#63', '#66', '#14'];
const UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';

// DaddyLive player routes. Path shape: /{route}/stream-{id}.php
const DL_PLAYER_ROUTES = ['stream', 'cast', 'watch', 'plus', 'casting', 'player', 'hub'];
const DL_EXTRA_FAMILIES = ['watchextra', 'watchstreamed', 'watchlivelive'];

// --- BUDGET (free tier: 50 subrequests hard cap) ---
const TOTAL_SUBREQUEST_LIMIT = 49;
const PROBE_RESERVE = 20;   // probes are the last thing that matters
const FILL_RESERVE = 11;    // reserved for topping live matches up to MIN
const DEAD_COOLDOWN_MS = 25 * 60 * 1000;

// --- LIMITS ---
const MAX_RECURSE = 3;
const MAX_PENDING = 8;
const MAX_DECODED_URLS = 120;
const MAX_RESULTS = 110;
const SOFT_DEADLINE_MS = 26000;
const DEFAULT_TZ_OFFSET_MIN = 0;
const SNIFF_BYTES = 512;

const MAX_MATCHES_PER_RUN = 8;
const MIN_STREAMS_PER_MATCH = 3;
const MAX_STREAMS_PER_MATCH = 5;
const MAX_CANDIDATES_PER_MATCH = 16;
const MAX_ROUTE_VARIANTS = 6;
const MAX_MIRROR_PAGES = 2;
const MAX_SOURCES_PER_RUN = 12;
const MAX_INDEX_PAGES = 2;

const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));

// --- MODES (football only) ---
const MODES = {
  football: { liveOnly: false },
  live:     { liveOnly: true },
};

const decodeEntities = (s) => String(s||'')
  .replace(/&#(\d+);/g,(_,d)=>String.fromCodePoint(+d))
  .replace(/&#x([0-9a-f]+);/gi,(_,h)=>String.fromCodePoint(parseInt(h,16)))
  .replace(/&quot;/g,'"').replace(/&apos;/g,"'").replace(/&lt;/g,'<').replace(/&gt;/g,'>')
  .replace(/&nbsp;/g,' ').replace(/&amp;/g,'&');

function slugify(s){ return String(s||'').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'').slice(0,48)||'event'; }
function parseTeams(str){
  const t = String(str||'').trim();
  if(!t) return [];
  return t.split(/\s+(?:vs\.?|@|–|—|\-)\s+/i).map(s=>s.trim()).filter(Boolean).slice(0,2);
}

// --- TIME -------------------------------------------------------------------
function utcMinutesNow(){
  const d = new Date();
  return d.getUTCHours()*60 + d.getUTCMinutes();
}
function isLive(text, tzOffsetMinutes = DEFAULT_TZ_OFFSET_MIN){
  if(/\b(final|finished|ended|postponed|ft|ht|aet|pen)\b/i.test(text)) return false;
  if(/\b(live|in play|kickoff|started|in progress|ongoing|2nd half|1st half|halftime)\b/i.test(text)) return true;
  if(/\btomorrow\b/i.test(text)) return false;
  const mm = text.match(/\b(\d{1,2}):(\d{2})\b/);
  if(mm){
    const hh = +mm[1], mi = +mm[2];
    if(isNaN(hh) || hh > 23 || mi > 59) return false;
    const page = hh*60 + mi;
    const now = utcMinutesNow() + tzOffsetMinutes;
    return page > now - 30 && page < now + 180;
  }
  return false;
}
function kickoffFrom(text){
  const m = /\b(\d{1,2}):(\d{2})\b/.exec(String(text||''));
  if(!m) return 0;
  const hh = +m[1], mi = +m[2];
  if(hh > 23 || mi > 59) return 0;
  const d = new Date();
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), hh, mi);
}

const FOOTBALL_LEAGUES = [
  'pl','laliga','seriea','bundesliga','ligue1','eredivisie','ucl','uel','uecl','mls',
  'championship','primeira','superlig','ligamx','brasileirao','argentina','jupiler',
  'ekstraklasa','allsvenskan','eliteserien','spl','a-league','isl','csl','jleague',
  'kleague','saudi','qatar','uae','caf','afcon','copa','libertadores','sudamericana'
];
const LEAGUE_RANK = new Map(FOOTBALL_LEAGUES.map((s,i)=>[s,i]));

const LEAGUE_TAGS = {
  'premier league':'EPL','champions league':'UCL','europa league':'UEL','conference league':'UECL',
  'la liga':'LaLiga','liga de españa':'LaLiga','serie a':'Serie A','bundesliga':'Bundesliga','ligue 1':'Ligue 1',
  'eredivisie':'Eredivisie','championship':'EFL Champ','national league':'N-League','super league':'SL',
  'primeira liga':'Primeira','ligue 2':'Ligue 2','serie b':'Serie B','2. bundesliga':'2.Bundesliga',
  'copa del rey':'Copa Rey','coppa italia':'Coppa','dfb pokal':'DFB Pokal','fa cup':'FA Cup',
  'carabao cup':'EFL Cup','league cup':'EFL Cup','scottish cup':'Scot Cup','copa libertadores':'Libertadores',
};
const LEAGUE_MAP = Object.keys(LEAGUE_TAGS).map((k)=>({re:new RegExp(k,'i'),tag:LEAGUE_TAGS[k]}));

const TEAM_WORDS = new Set(('manchester united city arsenal liverpool chelsea tottenham spurs newcastle everton wolves wolverhampton brighton brentford fulham crystal palace west ham aston villa bordeaux paris saint germain barcelona atletico madrid real sevilla valencia villarreal betis sociedad bayern munich dortmund leverkusen frankfurt stuttgart leipzig inter juventus milan lazio roma napoli atalanta fiorentina genoa bologna portsmouth lyon marseille monaco lille ajax psv feyenoord utrecht twente az vitesse telstar groningen venlo willem heerenveen sparta sittard zwolle excelsior cambuur nec nijmegen celtic rangers benfica porto sporting braga galatasaray fenerbahce besiktas olympiacos panathinaikos anderlecht brugge leeds southampton leicester nottingham forest bournemouth luton burnley sheffield sunderland middlesbrough norwich watford millwall hull stoke swansea cardiff birmingham coventry preston barnsley wigan bolton charlton ipswich').split(' '));

const STOP_TOKENS = new Set(['the','and','fc','afc','cf','sc','fk','cd','ud','sv','vs','live','stream','hd','tv','sport','sports','channel','match','watch','player','free','link','links','streams','today','now']);

// --- URL --------------------------------------------------------------------
const SEGMENT_HOSTS = /(?:strmd\.st|sleepercdn|tiktokcdn|hls\.st|biboguv|sytes\.net|hdm1\.net|poocloud)/i;

const isStreamUrl = (url) => {
  const v = String(url||'').toLowerCase();
  if(!/^https?:\/\//.test(v)) return false;
  if(/\.(jpg|jpeg|gif|css|js|woff2?|ttf|svg|ico)(\?|$)/.test(v)) return false;
  if(/\.(m3u8|mpd|mp4|mkv|mov|avi|webm|ts|aac|flv|ogv)(\?|$)/.test(v)) return true;
  if(/\.(png|webp)(\?|$)/.test(v) && SEGMENT_HOSTS.test(v)) return true;
  return /[?&](?:type|format|ext|mime)=(?:hls|m3u8|mp4|dash|mpd)\b/i.test(v);
};
const isEmbedUrl = (url) => {
  const v = String(url||'').toLowerCase();
  if(!/^https?:\/\//.test(v)) return false;
  if(isStreamUrl(v)) return false;
  if(/\/(?:play|watch|embed|e|player|p|iframe|stream|live|v)\//i.test(v)) return true;
  if(/[?&](?:url|u|r|redirect|goto|link|id|v|src|file)=/i.test(v)) return true;
  return /\.(html?|php|aspx?)(\?|$)/.test(v) && !/(login|signin|register|cart|checkout|wp-admin|wp-login|dashboard|contact|webmasters)/i.test(v);
};
const looksPlayable = (text) => /m3u8|mpd|mp4|mkv|mov|webm|EXTM3U|EXT-X|<MPD|\.ts\b/i.test(text);

function toAbs(raw, base){
  const dec = decodeEntities(raw || '').trim();
  if(!dec) return null;
  if(/^https?:\/\//i.test(dec)){ try{ return new URL(dec).toString(); }catch{ return null; } }
  if(/^\/\//.test(dec)){ try{ return new URL('https:' + dec).toString(); }catch{ return null; } }
  if(/^[a-z][a-z0-9+.-]*:/i.test(dec) && !/^https?:/i.test(dec)) return null;
  try{ return new URL(dec.startsWith('/') ? dec : '/' + dec, base).toString(); }catch{ return null; }
}

const UNWRAP_PARAMS = ['url','u','r','redirect','redir','goto','link','target','dest','destination','src','source','file','stream','play','embed','iframe','m3u8','hls','v','id','q','force','o','out','data','page'];
const JUNK_PARAMS = /^(?:utm_[a-z]+|fbclid|gclid|yclid|msclkid|_ga|si|feature|ref|ref_src|referrer|_t|nocache|rand|rnd|cachebust|autoplay|mute|muted|controls|t)$/i;

function stripJunk(url){
  try{
    const p = new URL(url);
    p.hash = '';
    for(const k of [...p.searchParams.keys()]) if(JUNK_PARAMS.test(k)) p.searchParams.delete(k);
    return p.toString();
  }catch{ return url; }
}
function b64TryDecode(v){
  const s = String(v||'').trim().replace(/ /g,'+').replace(/-/g,'+').replace(/_/g,'/').replace(/=+$/,'');
  if(s.length < 10) return '';
  const padded = s + '='.repeat((4 - (s.length % 4)) % 4);
  try{
    const bin = atob(padded);
    if(!bin) return '';
    const txt = new TextDecoder('utf-8',{fatal:false}).decode(Uint8Array.from(bin, c=>c.charCodeAt(0)));
    return /[\x20-\x7e]/.test(txt) ? txt : '';
  }catch{ return ''; }
}

function unwrapLink(raw, base, depth = 0, seen = new Set()){
  let url = decodeEntities(String(raw||'').replace(/&amp;/g,'&')).trim();
  if(!url) return null;
  const abs = toAbs(url, base);
  if(abs) url = abs;
  if(!/^https?:\/\//i.test(url)) return null;
  if(seen.has(url) || depth > MAX_RECURSE) return url;
  seen.add(url);
  if(isStreamUrl(url)) return stripJunk(url);

  let parsed; try{ parsed = new URL(url); }catch{ return url; }
  let best = null;
  const consider = (candidate) => {
    if(!candidate) return null;
    const n = unwrapLink(candidate, url, depth + 1, seen);
    if(!n) return null;
    if(isStreamUrl(n)) return n;
    if(!best) best = n;
    return null;
  };

  for(const key of UNWRAP_PARAMS){
    for(const val of parsed.searchParams.getAll(key)){
      if(!val || val.length < 6) continue;
      const candidates = [val];
      const b = b64TryDecode(val); if(b) candidates.push(b);
      try{ const d = decodeURIComponent(val); if(d !== val) candidates.push(d); }catch{}
      if(/^[0-9a-f]{16,}$/i.test(val)){
        try{ candidates.push(String.fromCharCode(...val.match(/../g).map(h=>parseInt(h,16)))); }catch{}
      }
      for(const c of candidates){
        const hit = consider(c);
        if(hit) return hit;
      }
    }
  }

  const seg = parsed.pathname.match(/^\/(?:embed|e|player|p|iframe|watch|stream|v)\/(.+)$/i);
  if(seg){
    const s = seg[1].replace(/\/$/,'');
    for(const c of [s, b64TryDecode(s), (()=>{ try{ return decodeURIComponent(s); }catch{ return ''; } })()]){
      if(!c) continue;
      if(/^https?:\/\//i.test(c)){
        const n = unwrapLink(c, url, depth + 1, seen);
        if(n && isStreamUrl(n)) return n;
      } else {
        const t = toAbs(c, url);
        if(t && isStreamUrl(t)) return stripJunk(t);
      }
    }
  }

  const inl = /(?:https?%3A%2F%2F|https?:\/\/)[^\s'"&]+/i.exec(parsed.search + parsed.hash);
  if(inl){
    let c = inl[0]; try{ c = decodeURIComponent(c); }catch{}
    const n = unwrapLink(c, url, depth + 1, seen);
    if(n && isStreamUrl(n)) return n;
  }
  return best || url;
}

// --- BYTES ------------------------------------------------------------------
function base64ToBytes(b64){
  const n = String(b64||'').replace(/-/g,'+').replace(/_/g,'/').replace(/=+$/,'').replace(/\s/g,'');
  const padded = n + '='.repeat((4 - (n.length % 4)) % 4);
  let bin; try{ bin = atob(padded); }catch{ return new Uint8Array(0); }
  const out = new Uint8Array(bin.length);
  for(let i=0;i<bin.length;i++) out[i] = bin.charCodeAt(i);
  return out;
}
const bytesToHex = (b)=>{ let h=''; for(const x of b) h += x.toString(16).padStart(2,'0'); return h; };
function hexToBytes(h){
  let s = String(h||'').replace(/[^0-9a-fA-F]/g,'');
  if(s.length % 2) s = s.slice(0, -1);
  const out = new Uint8Array(s.length / 2);
  for(let i=0;i<out.length;i++) out[i] = parseInt(s.substr(i*2,2),16);
  return out;
}
function hexDecode(s){
  const c = String(s||'').replace(/[^0-9a-fA-F]/g,'');
  if(c.length < 8 || c.length > 2400) return '';
  return new TextDecoder('utf-8',{fatal:false}).decode(hexToBytes(c));
}
const utf8 = (b)=>new TextDecoder('utf-8',{fatal:false}).decode(b);
const scoreText = (s)=> (/#EXTM3U/.test(s)?40:0) + (/https?:\/\/[^\s"'<>]+\.m3u8/.test(s)?25:0) + (/"file"\s*:/.test(s)?8:0) + (s.match(/https?:\/\//g)||[]).length;

function xorBytes(bytes, key){
  const out = new Uint8Array(bytes.length);
  for(let i=0;i<bytes.length;i++) out[i] = bytes[i] ^ key.charCodeAt(i % key.length);
  return out;
}
function xorBrute(bytes){
  let best = '', bestScore = 0;
  const probe = bytes.subarray(0, 600);
  for(let k=1;k<256;k++){
    let s = '';
    for(let i=0;i<probe.length;i++) s += String.fromCharCode(probe[i] ^ k);
    if(!/EXTM3U|m3u8|mp4|"file"|https?:\/\//.test(s)) continue;
    const sc = scoreText(s);
    if(sc > bestScore){ bestScore = sc; best = s; }
    if(bestScore >= 65) break;
  }
  return bestScore >= 25 ? best : '';
}
function rc4(key, data){
  const s = new Uint8Array(256); for(let i=0;i<256;i++) s[i] = i;
  let j = 0;
  for(let i=0;i<256;i++){ j = (j + s[i] + key.charCodeAt(i % key.length)) & 255; const t = s[i]; s[i] = s[j]; s[j] = t; }
  const out = new Uint8Array(data.length); let i = 0; j = 0;
  for(let n=0;n<data.length;n++){
    i = (i + 1) & 255; j = (j + s[i]) & 255;
    const t = s[i]; s[i] = s[j]; s[j] = t;
    out[n] = data[n] ^ s[(s[i] + s[j]) & 255];
  }
  return utf8(out);
}
function rotN(s, n){
  return s.replace(/[a-zA-Z]/g, c=>{
    const base = c <= 'Z' ? 65 : 97;
    return String.fromCharCode(((c.charCodeAt(0) - base + n + 26) % 26) + base);
  });
}

// --- SEGMENT CAMOUFLAGE SNIFF ------------------------------------------------
const PNG_SIG = [0x89,0x50,0x4e,0x47,0x0d,0x0a,0x1a,0x0a];
function ascii(b, off, len){
  let s = '';
  for(let i=0;i<len;i++) s += String.fromCharCode(b[off+i] || 0);
  return s;
}
function sniffSegmentWrap(bytes){
  if(bytes.length < 16) return null;

  if(ascii(bytes,0,4) === 'RIFF' && ascii(bytes,8,4) === 'WEBP'){
    let off = 12;
    while(off + 8 <= bytes.length){
      const tag = ascii(bytes, off, 4);
      const size = bytes[off+4] | (bytes[off+5]<<8) | (bytes[off+6]<<16) | (bytes[off+7]<<24);
      if(tag === 'EXIF' || tag === 'exif') return { kind: 'webp', tsBytes: Math.floor(size / 188) * 188 };
      const next = off + 8 + size + (size & 1);
      if(next <= off || next > bytes.length) break;
      off = next;
    }
    return null;
  }

  let png = true;
  for(let i=0;i<8;i++) if(bytes[i] !== PNG_SIG[i]){ png = false; break; }
  if(!png) return null;

  let off = 8, hasKwp = false, kwLen = 0;
  while(off + 8 <= bytes.length){
    const len = (bytes[off]<<24) | (bytes[off+1]<<16) | (bytes[off+2]<<8) | bytes[off+3];
    const type = ascii(bytes, off+4, 4);
    if(type === 'kwLn') kwLen = (bytes[off+8]<<24) | (bytes[off+9]<<16) | (bytes[off+10]<<8) | bytes[off+11];
    if(type === 'KWP1') hasKwp = true;
    if(type === 'IDAT' || type === 'IEND') break;
    const next = off + 12 + len;
    if(next <= off) break;
    off = next;
  }
  if(kwLen || hasKwp) return { kind: 'png', tsBytes: kwLen || 0 };
  return null;
}
function hasTsSync(bytes){
  for(let i=0;i+188<=bytes.length;i+=188) if(bytes[i] === 0x47 && bytes[i+188] === 0x47) return true;
  for(let i=0;i<Math.min(bytes.length,64);i++) if(bytes[i] === 0x47) return true;
  return false;
}

// --- MD5 (RFC 1321) ----------------------------------------------------------
function md5(bytes){
  const S = [7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21];
  const K = new Uint32Array(64);
  for(let i=0;i<64;i++) K[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 4294967296);
  const rol = (x,c)=>((x << c) | (x >>> (32 - c))) >>> 0;
  const ml = bytes.length * 8;
  const total = (((bytes.length + 8) >> 6) + 1) * 64;
  const buf = new Uint8Array(total);
  buf.set(bytes); buf[bytes.length] = 0x80;
  const dv = new DataView(buf.buffer);
  dv.setUint32(total - 8, ml >>> 0, true);
  dv.setUint32(total - 4, Math.floor(ml / 4294967296) >>> 0, true);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  for(let off=0; off<total; off+=64){
    const M = new Uint32Array(16);
    for(let i=0;i<16;i++) M[i] = dv.getUint32(off + i*4, true);
    let A = a0, B = b0, C = c0, D = d0;
    for(let i=0;i<64;i++){
      let F, g;
      if(i < 16){ F = (B & C) | (~B & D); g = i; }
      else if(i < 32){ F = (D & B) | (~D & C); g = (5*i + 1) % 16; }
      else if(i < 48){ F = B ^ C ^ D; g = (3*i + 5) % 16; }
      else { F = C ^ (B | ~D); g = (7*i) % 16; }
      F = (F + A + K[i] + M[g]) >>> 0;
      A = D; D = C; C = B;
      B = (B + rol(F, S[i])) >>> 0;
    }
    a0 = (a0 + A) >>> 0; b0 = (b0 + B) >>> 0; c0 = (c0 + C) >>> 0; d0 = (d0 + D) >>> 0;
  }
  const out = new Uint8Array(16), odv = new DataView(out.buffer);
  odv.setUint32(0, a0, true); odv.setUint32(4, b0, true);
  odv.setUint32(8, c0, true); odv.setUint32(12, d0, true);
  return out;
}
function evpBytesToKey(pass, salt, len){
  const pw = new TextEncoder().encode(pass);
  const chunks = []; let prev = new Uint8Array(0); let have = 0;
  while(have < len){
    const input = new Uint8Array(prev.length + pw.length + salt.length);
    input.set(prev); input.set(pw, prev.length); input.set(salt, prev.length + pw.length);
    prev = md5(input); chunks.push(prev); have += prev.length;
  }
  const all = new Uint8Array(have);
  let o = 0; for(const c of chunks){ all.set(c, o); o += c.length; }
  return all.slice(0, len);
}

// --- AES (FIPS-197) ----------------------------------------------------------
const AES_SBOX = new Uint8Array([
  0x63,0x7c,0x77,0x7b,0xf2,0x6b,0x6f,0xc5,0x30,0x01,0x67,0x2b,0xfe,0xd7,0xab,0x76,
  0xca,0x82,0xc9,0x7d,0xfa,0x59,0x47,0xf0,0xad,0xd4,0xa2,0xaf,0x9c,0xa4,0x72,0xc0,
  0xb7,0xfd,0x93,0x26,0x36,0x3f,0xf7,0xcc,0x34,0xa5,0xe5,0xf1,0x71,0xd8,0x31,0x15,
  0x04,0xc7,0x23,0xc3,0x18,0x96,0x05,0x9a,0x07,0x12,0x80,0xe2,0xeb,0x27,0xb2,0x75,
  0x09,0x83,0x2c,0x1a,0x1b,0x6e,0x5a,0xa0,0x52,0x3b,0xd6,0xb3,0x29,0xe3,0x2f,0x84,
  0x53,0xd1,0x00,0xed,0x20,0xfc,0xb1,0x5b,0x6a,0xcb,0xbe,0x39,0x4a,0x4c,0x58,0xcf,
  0xd0,0xef,0xaa,0xfb,0x43,0x4d,0x33,0x85,0x45,0xf9,0x02,0x7f,0x50,0x3c,0x9f,0xa8,
  0x51,0xa3,0x40,0x8f,0x92,0x9d,0x38,0xf5,0xbc,0xb6,0xda,0x21,0x10,0xff,0xf3,0xd2,
  0xcd,0x0c,0x13,0xec,0x5f,0x97,0x44,0x17,0xc4,0xa7,0x7e,0x3d,0x64,0x5d,0x19,0x73,
  0x60,0x81,0x4f,0xdc,0x22,0x2a,0x90,0x88,0x46,0xee,0xb8,0x14,0xde,0x5e,0x0b,0xdb,
  0xe0,0x32,0x3a,0x0a,0x49,0x06,0x24,0x5c,0xc2,0xd3,0xac,0x62,0x91,0x95,0xe4,0x79,
  0xe7,0xc8,0x37,0x6d,0x8d,0xd5,0x4e,0xa9,0x6c,0x56,0xf4,0xea,0x65,0x7a,0xae,0x08,
  0xba,0x78,0x25,0x2e,0x1c,0xa6,0xb4,0xc6,0xe8,0xdd,0x74,0x1f,0x4b,0xbd,0x8b,0x8a,
  0x70,0x3e,0xb5,0x66,0x48,0x03,0xf6,0x0e,0x61,0x35,0x57,0xb9,0x86,0xc1,0x1d,0x9e,
  0xe1,0xf8,0x98,0x11,0x69,0xd9,0x8e,0x94,0x9b,0x1e,0x87,0xe9,0xce,0x55,0x28,0xdf,
  0x8c,0xa1,0x89,0x0d,0xbf,0xe6,0x42,0x68,0x41,0x99,0x2d,0x0f,0xb0,0x54,0xbb,0x16,
]);
const AES_INV_SBOX = new Uint8Array([
  0x52,0x09,0x6a,0xd5,0x30,0x36,0xa5,0x38,0xbf,0x40,0xa3,0x9e,0x81,0xf3,0xd7,0xfb,
  0x7c,0xe3,0x39,0x82,0x9b,0x2f,0xff,0x87,0x34,0x8e,0x43,0x44,0xc4,0xde,0xe9,0xcb,
  0x54,0x7b,0x94,0x32,0xa6,0xc2,0x23,0x3d,0xee,0x4c,0x95,0x0b,0x42,0xfa,0xc3,0x4e,
  0x08,0x2e,0xa1,0x66,0x28,0xd9,0x24,0xb2,0x76,0x5b,0xa2,0x49,0x6d,0x8b,0xd1,0x25,
  0x72,0xf8,0xf6,0x64,0x86,0x68,0x98,0x16,0xd4,0xa4,0x5c,0xcc,0x5d,0x65,0xb6,0x92,
  0x6c,0x70,0x48,0x50,0xfd,0xed,0xb9,0xda,0x5e,0x15,0x46,0x57,0xa7,0x8d,0x9d,0x84,
  0x90,0xd8,0xab,0x00,0x8c,0xbc,0xd3,0x0a,0xf7,0xe4,0x58,0x05,0xb8,0xb3,0x45,0x06,
  0xd0,0x2c,0x1e,0x8f,0xca,0x3f,0x0f,0x02,0xc1,0xaf,0xbd,0x03,0x01,0x13,0x8a,0x6b,
  0x3a,0x91,0x11,0x41,0x4f,0x67,0xdc,0xea,0x97,0xf2,0xcf,0xce,0xf0,0xb4,0xe6,0x73,
  0x96,0xac,0x74,0x22,0xe7,0xad,0x35,0x85,0xe2,0xf9,0x37,0xe8,0x1c,0x75,0xdf,0x6e,
  0x47,0xf1,0x1a,0x71,0x1d,0x29,0xc5,0x89,0x6f,0xb7,0x62,0x0e,0xaa,0x18,0xbe,0x1b,
  0xfc,0x56,0x3e,0x4b,0xc6,0xd2,0x79,0x20,0x9a,0xdb,0xc0,0xfe,0x78,0xcd,0x5a,0xf4,
  0x1f,0xdd,0xa8,0x33,0x88,0x07,0xc7,0x31,0xb1,0x12,0x10,0x59,0x27,0x80,0xec,0x5f,
  0x60,0x51,0x7f,0xa9,0x19,0xb5,0x4a,0x0d,0x2d,0xe5,0x7a,0x9f,0x93,0xc9,0x9c,0xef,
  0xa0,0xe0,0x3b,0x4d,0xae,0x2a,0xf5,0xb0,0xc8,0xeb,0xbb,0x3c,0x83,0x53,0x99,0x61,
  0x17,0x2b,0x04,0x7e,0xba,0x77,0xd6,0x26,0xe1,0x69,0x14,0x63,0x55,0x21,0x0c,0x7d,
]);
const AES_RCON = new Uint8Array([0x01,0x02,0x04,0x08,0x10,0x20,0x40,0x80,0x1b,0x36,0x6c,0xd8,0xab,0x4d]);

function gmul(a, b){
  let p = 0;
  for(let i=0;i<8;i++){
    if(b & 1) p ^= a;
    const hi = a & 0x80;
    a = (a << 1) & 0xff;
    if(hi) a ^= 0x1b;
    b >>= 1;
  }
  return p;
}
function aesExpandKey(key){
  const nk = key.length / 4;
  const nr = nk + 6;
  const w = new Uint8Array(16 * (nr + 1));
  w.set(key);
  let gen = key.length, rcon = 0;
  const t = new Uint8Array(4);
  while(gen < w.length){
    for(let i=0;i<4;i++) t[i] = w[gen - 4 + i];
    if(gen % key.length === 0){
      const t0 = t[0]; t[0] = t[1]; t[1] = t[2]; t[2] = t[3]; t[3] = t0;
      for(let i=0;i<4;i++) t[i] = AES_SBOX[t[i]];
      t[0] ^= AES_RCON[rcon++];
    } else if(nk > 6 && gen % key.length === 16){
      for(let i=0;i<4;i++) t[i] = AES_SBOX[t[i]];
    }
    for(let i=0;i<4;i++){ w[gen] = w[gen - key.length] ^ t[i]; gen++; }
  }
  return { w, nr };
}
function invShiftRows(s){
  for(let r=1;r<4;r++){
    const tmp = new Uint8Array(4);
    for(let c=0;c<4;c++) tmp[(c + r) % 4] = s[r + 4*c];
    for(let c=0;c<4;c++) s[r + 4*c] = tmp[c];
  }
}
function invMixColumns(s){
  for(let c=0;c<4;c++){
    const a0 = s[4*c], a1 = s[4*c+1], a2 = s[4*c+2], a3 = s[4*c+3];
    s[4*c]   = gmul(a0,0x0e) ^ gmul(a1,0x0b) ^ gmul(a2,0x0d) ^ gmul(a3,0x09);
    s[4*c+1] = gmul(a0,0x09) ^ gmul(a1,0x0e) ^ gmul(a2,0x0b) ^ gmul(a3,0x0d);
    s[4*c+2] = gmul(a0,0x0d) ^ gmul(a1,0x09) ^ gmul(a2,0x0e) ^ gmul(a3,0x0b);
    s[4*c+3] = gmul(a0,0x0b) ^ gmul(a1,0x0d) ^ gmul(a2,0x09) ^ gmul(a3,0x0e);
  }
}
function aesDecryptBlock(exp, input, outOff, out){
  const { w, nr } = exp;
  const s = new Uint8Array(16);
  for(let i=0;i<16;i++) s[i] = input[i] ^ w[nr*16 + i];
  for(let round = nr - 1; round >= 1; round--){
    invShiftRows(s);
    for(let i=0;i<16;i++) s[i] = AES_INV_SBOX[s[i]];
    for(let i=0;i<16;i++) s[i] ^= w[round*16 + i];
    invMixColumns(s);
  }
  invShiftRows(s);
  for(let i=0;i<16;i++) s[i] = AES_INV_SBOX[s[i]];
  for(let i=0;i<16;i++) s[i] ^= w[i];
  out.set(s, outOff);
}
function aesCbcDecrypt(key, iv, data){
  const exp = aesExpandKey(key);
  const blocks = Math.floor(data.length / 16);
  const out = new Uint8Array(blocks * 16);
  const tmp = new Uint8Array(16);
  let prev = iv;
  for(let i=0;i<blocks;i++){
    const off = i * 16;
    const block = data.subarray(off, off + 16);
    aesDecryptBlock(exp, block, 0, tmp);
    for(let j=0;j<16;j++) out[off + j] = tmp[j] ^ prev[j];
    prev = block;
  }
  return out;
}
function aesEcbDecrypt(key, data){
  const exp = aesExpandKey(key);
  const blocks = Math.floor(data.length / 16);
  const out = new Uint8Array(blocks * 16);
  for(let i=0;i<blocks;i++) aesDecryptBlock(exp, data.subarray(i*16, i*16 + 16), i*16, out);
  return out;
}
function pkcs7Unpad(b){
  if(!b.length) return b;
  const n = b[b.length - 1];
  if(n < 1 || n > 16 || n > b.length) return b;
  for(let i = b.length - n; i < b.length; i++) if(b[i] !== n) return b;
  return b.slice(0, b.length - n);
}

// --- Packer / args -----------------------------------------------------------
const B62 = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ';
function b62(c){ let n = 0; for(const ch of String(c)){ const i = B62.indexOf(ch); if(i < 0) return NaN; n = n*62 + i; } return n; }
function unpackPacker(src){
  const m = /eval\(function\(p,a,c,k,e,[dr]\)\{[\s\S]*?\}\('([\s\S]*?)',(\d+),(\d+),'([\s\S]*?)'\.split\('\|'\)/.exec(src);
  if(!m) return '';
  const dict = m[4].split('|');
  return m[1].replace(/\b[a-zA-Z0-9]+\b/g, (w)=>{
    const n = b62(w);
    if(isNaN(n)) return w;
    return dict[n] !== undefined && dict[n] !== '' ? dict[n] : w;
  });
}
function splitArgs(s){
  const out = []; let cur = ''; let depth = 0; let q = null;
  for(let i=0;i<s.length;i++){
    const ch = s[i];
    if(q){ cur += ch; if(ch === q && s[i-1] !== '\\') q = null; continue; }
    if(ch === '"' || ch === "'"){ q = ch; cur += ch; continue; }
    if(ch === '(' || ch === '{' || ch === '[') depth++;
    else if(ch === ')' || ch === '}' || ch === ']') depth--;
    if(ch === ',' && depth === 0){ out.push(cur); cur = ''; continue; }
    cur += ch;
  }
  if(cur.trim()) out.push(cur);
  return out;
}
function litOrVar(text, expr){
  const direct = /^\s*(?:"([^"]*)"|'([^']*)')/.exec(expr);
  if(direct) return direct[1] ?? direct[2] ?? '';
  const name = /^\s*([A-Za-z_$][\w$]*)\s*$/.exec(expr)?.[1];
  if(!name) return '';
  const re = new RegExp('(?:var|let|const)\\s+' + name + '\\s*=\\s*(?:"([^"]*)"|\'([^\']*)\')');
  const m = re.exec(text);
  return m ? (m[1] ?? m[2] ?? '') : '';
}
function parseCryptoJSUri(expr, text){
  const parse = /\.\s*parse\(\s*(?:"([^"]*)"|'([^']*)')\s*(?:,\s*16\s*)?\)/.exec(expr);
  if(parse){
    const lit = parse[1] ?? parse[2] ?? '';
    if(/hex/i.test(expr) || /,\s*16\s*\)/.test(parse[0])) return { bytes: hexToBytes(lit), mode: 'raw' };
    if(/base64/i.test(expr)) return { bytes: base64ToBytes(lit), mode: 'raw' };
    return { bytes: new TextEncoder().encode(lit), mode: 'pass' };
  }
  const lit = litOrVar(text, expr);
  if(!lit) return null;
  if(/^[0-9a-fA-F]{16,64}$/.test(lit) && lit.length % 2 === 0) return { bytes: hexToBytes(lit), mode: 'raw' };
  return { bytes: new TextEncoder().encode(lit), mode: 'pass' };
}
function crackCryptoJS(text){
  const out = [];
  const calls = /(?:CryptoJS\s*\.\s*)?AES\s*\.\s*decrypt\s*\(([\s\S]{0,600}?)\)/g;
  let m;
  while((m = calls.exec(text))!==null){
    const parts = splitArgs(m[1]);
    if(parts.length < 2) continue;
    const ctLit = litOrVar(text, parts[0]);
    if(!ctLit) continue;
    let ctBytes = base64ToBytes(ctLit);
    if(ctBytes.length < 16 && /^[0-9a-fA-F]{32,}$/.test(ctLit)) ctBytes = hexToBytes(ctLit);
    if(ctBytes.length < 16) continue;

    const keyInfo = parseCryptoJSUri(parts[1] || '', text);
    if(!keyInfo || !keyInfo.bytes.length) continue;
    const ivMatch = /iv\s*:\s*([^,}]+)/.exec(m[1]);
    const ivInfo = ivMatch ? parseCryptoJSUri(ivMatch[1], text) : null;

    if(keyInfo.mode === 'pass'){
      const pass = utf8(keyInfo.bytes);
      const salted = utf8(ctBytes.subarray(0,8)) === 'Salted__';
      const salt = salted ? ctBytes.subarray(8,16) : new Uint8Array(0);
      const body = salted ? ctBytes.subarray(16) : ctBytes;
      const derived = evpBytesToKey(pass, salt, 48);
      const key = derived.subarray(0,32);
      const iv = (ivInfo && ivInfo.bytes.length === 16) ? ivInfo.bytes : derived.subarray(32,48);
      let s = utf8(pkcs7Unpad(aesCbcDecrypt(key, iv, body)));
      if(!looksPlayable(s)) s = utf8(aesEcbDecrypt(key, body));
      if(looksPlayable(s)) out.push(s);
    } else {
      const iv = (ivInfo && ivInfo.bytes.length === 16) ? ivInfo.bytes : new Uint8Array(16);
      let s = utf8(pkcs7Unpad(aesCbcDecrypt(keyInfo.bytes, iv, ctBytes)));
      if(!looksPlayable(s)) s = utf8(aesEcbDecrypt(keyInfo.bytes, ctBytes));
      if(looksPlayable(s)) out.push(s);
    }
  }
  return out;
}

// --- Keys + scan -------------------------------------------------------------
function gatherKeys(html){
  const keys = new Set(['SecureKey123!']);
  for(const km of html.matchAll(/(?:decryptionKey|decryptKey|xorKey|secretKey|encryptionKey|aesKey|passphrase)\s*[:=]\s*["']([^"']{3,64})["']/gi)) keys.add(km[1]);
  for(const km of html.matchAll(/[A-Za-z_$][\w$]*\s*=\s*['"][A-Za-z0-9!@$%&*_+-]{4,24}['"]\s*(?:,|;|$|\))/gm)){
    const c = km[0].match(/["']([^"']+)["']$/);
    if(c && c[1]) keys.add(c[1]);
  }
  return keys;
}
const STREAM_RE_LIST = [
  /https?:\/\/[^\s"'<>\\]+\.m3u8(?:\?[^\s"'<>\\]*)?/gi,
  /https?:\/\/[^\s"'<>\\]+\.mpd(?:\?[^\s"'<>\\]*)?/gi,
  /https?:\/\/[^\s"'<>\\]+\.mp4(?:\?[^\s"'<>\\]*)?/gi,
];
function scanDecoded(text, out){
  const kid = /(?:const|let|var)\s+kid\s*[:=]\s*['"]([a-f0-9]{32})['"]/i.exec(text)?.[1] || '';
  const ckey = /(?:const|let|var)\s+(?:key|key2|ckey)\s*[:=]\s*['"]([a-f0-9]{32})['"]/i.exec(text)?.[1] || '';
  const clearkey = (kid && ckey) ? `${kid}:${ckey}` : '';
  for(const re of STREAM_RE_LIST){
    re.lastIndex = 0;
    let m;
    while((m = re.exec(text))!==null){
      const u = m[0];
      if(!isStreamUrl(u) || out.seen.has(u)) continue;
      if(out.seen.size >= MAX_DECODED_URLS) return { clearkey };
      out.seen.add(u); out.push({ url: u, clearkey });
    }
  }
  return { clearkey };
}
function extractPayloads(html, out){
  out = out || { seen: new Set(), push: ()=>{} };
  let globalClear = '';
  for(const vm of html.matchAll(/(?:let|var|const|public static)?\s*([A-Za-z_$][\w$]{0,40})\s*=\s*(?:"([^"]+)"|'([^']+)')/g)){
    const name = (vm[1]||'').toLowerCase();
    const val = vm[2] ?? vm[3] ?? '';
    if(!val || val.length < 20 || val.length > 8000) continue;
    if(!/(^|_)(enc|cipher|payload|blob|data|chunk|seg)/.test(name) && !/key|pass|secret|token/.test(name)) continue;

    const decoded = base64ToBytes(val);
    if(decoded.length >= 12){
      const brute = xorBrute(decoded);
      if(brute) globalClear = scanDecoded(brute, out).clearkey || globalClear;
      for(const k of gatherKeys(html)){
        const s = utf8(xorBytes(decoded, k));
        if(looksPlayable(s)) globalClear = scanDecoded(s, out).clearkey || globalClear;
      }
    }
    const hx = hexDecode(val);
    if(looksPlayable(hx)) globalClear = scanDecoded(hx, out).clearkey || globalClear;

    let m;
    const r = /https?:\/\/[^\s"'<>\\]+?\.(m3u8|mp4|mpd)(\?[^\s"'<>\\]*)?/gi;
    while((m = r.exec(val))!==null){
      if(!out.seen.has(m[0])){ out.seen.add(m[0]); out.push({ url: m[0], clearkey: '' }); }
    }
  }
  const b64Re = /["'([{ ]([A-Za-z0-9+/]{24,}={0,2})(["' )\]]|$)/g;
  let guard = 0, bm;
  while((bm = b64Re.exec(html))!==null && guard++ < 120){
    const blob = bm[1];
    if(blob.length > 9000) continue;
    const decoded = base64ToBytes(blob);
    if(decoded.length < 12) continue;
    const brute = xorBrute(decoded);
    if(brute){ scanDecoded(brute, out); continue; }
    for(const k of gatherKeys(html)){
      const s = utf8(xorBytes(decoded, k));
      if(looksPlayable(s)){ scanDecoded(s, out); break; }
    }
  }
  return globalClear;
}
function crackScripts(scripts, out){
  for(const raw of scripts){
    let s = raw;
    const packed = unpackPacker(s);
    if(packed) s += '\n' + packed;

    for(const fm of s.matchAll(/String\.fromCharCode\(([\d,\s]{10,})\)/g)){
      try{
        const codes = fm[1].split(',').map(n=>parseInt(n,10)).filter(n=>!isNaN(n) && n >= 0 && n < 65536);
        s += '\n' + String.fromCharCode(...codes);
      }catch{}
    }
    for(const am of s.matchAll(/atob\(\s*["']([A-Za-z0-9+/=_-]{16,})["']\s*\)/g)){
      const d = b64TryDecode(am[1]); if(d) s += '\n' + d;
    }
    for(const um of s.matchAll(/unescape\(\s*["']([^"']{16,})["']\s*\)/g)){
      try{ s += '\n' + decodeURIComponent(um[1]); }catch{}
    }
    for(const hm of s.matchAll(/["']((?:\\x[0-9a-f]{2}){8,})["']/gi)){
      const t = utf8(hexToBytes(hm[1].replace(/\\x/g,'')));
      if(looksPlayable(t)) s += '\n' + t;
    }
    for(const rm of s.matchAll(/["']([A-Za-z0-9+/=:._\-]{40,})["']/g)){
      const t = rotN(rm[1], 13);
      if(/m3u8|http/.test(t)) s += '\n' + t;
    }
    for(const aesOut of crackCryptoJS(s)) scanDecoded(aesOut, out);

    const b64s = [...s.matchAll(/["']([A-Za-z0-9+/=]{40,})["']/g)].map(x=>x[1]);
    if(b64s.length){
      for(const k of gatherKeys(s)){
        for(const b of b64s.slice(0,4)){
          const bytes = base64ToBytes(b);
          if(bytes.length < 16) continue;
          const t = rc4(k, bytes);
          if(looksPlayable(t)) scanDecoded(t, out);
        }
      }
    }
    scanDecoded(s, out);
  }
}

// --- Player config -----------------------------------------------------------
const PLAYER_RES = [
  /(?:sources|source|file|src|videoUrl|streamUrl|hlsUrl|dashUrl|manifestUri|playlist)\s*[:=]\s*\[?\s*\{?[^}]{0,200}?(?:file|src|url)\s*[:=]\s*["']([^"']+)["']/gi,
  /(?:hls|dash|player|plyr|clappr|videojs|shaka)\s*\.\s*(?:loadSource|setup|load|attachSource)\s*\(\s*["']([^"']+)["']/gi,
  /(?:jwplayer|videojs|plyr|clappr|fluid)\s*\([^)]*\)\s*\.\s*(?:setup|source)\s*\(\s*\{?[^}]{0,200}?(?:file|src)\s*:\s*["']([^"']+)["']/gi,
  /(?:window\.)?(?:playerConfig|config|options)\s*=\s*\{[\s\S]{0,400}?(?:file|src|url)\s*:\s*["']([^"']+)["']/gi,
  /(?:file|src|url)\s*:\s*["'](https?:\/\/[^"']{8,})["']/gi,
];
function extractPlayerConfigs(text, seen, push){
  for(const re of PLAYER_RES){
    re.lastIndex = 0;
    let m;
    while((m = re.exec(text))!==null){
      const u = decodeEntities(m[1]);
      if(!/^https?:\/\//.test(u) || seen.has(u)) continue;
      seen.add(u); push(u, '');
    }
  }
}

// --- embed.st GOAT -----------------------------------------------------------
function protoVarint(n){
  const out = [];
  let v = n >>> 0;
  while(v > 0x7f){ out.push((v & 0x7f) | 0x80); v >>>= 7; }
  out.push(v);
  return Uint8Array.from(out);
}
function protoFieldStr(field, value){
  const body = new TextEncoder().encode(value);
  const tag = Uint8Array.of((field << 3) | 2);
  const len = protoVarint(body.length);
  const out = new Uint8Array(tag.length + len.length + body.length);
  out.set(tag, 0); out.set(len, tag.length); out.set(body, tag.length + len.length);
  return out;
}
function encodeGoatBody(source, id, stream){
  const parts = [protoFieldStr(1, source), protoFieldStr(2, id), protoFieldStr(3, stream)];
  const total = parts.reduce((n,p)=>n+p.length,0);
  const out = new Uint8Array(total);
  let o = 0;
  for(const p of parts){ out.set(p, o); o += p.length; }
  return out;
}
function parseEmbedSlot(embedUrl){
  try{
    const p = new URL(embedUrl);
    if(!/(^|\.)embed\.st$/i.test(p.hostname)) return null;
    const seg = p.pathname.match(/^\/embed\/([^/]+)\/([^/]+)\/([^/?#]+)/);
    if(!seg) return null;
    return { origin: p.origin, source: seg[1], id: seg[2], stream: seg[3], embedUrl: embedUrl.split('?')[0] };
  }catch{ return null; }
}
async function goatFetch(embedUrl, budget){
  const slot = parseEmbedSlot(embedUrl);
  if(!slot) return null;
  if(!budget.spend('goat:' + slot.id.slice(0,24))) return null;
  try{
    const res = await fetch(slot.origin + '/fetch', {
      method: 'POST',
      headers: {
        'User-Agent': UA,
        'Content-Type': 'application/octet-stream',
        'Origin': slot.origin,
        'Referer': slot.embedUrl,
        'Accept': '*/*',
      },
      body: encodeGoatBody(slot.source, slot.id, slot.stream),
      signal: AbortSignal.timeout(9000),
    });
    if(!res.ok) return null;
    const goat = res.headers.get('goat');
    const bytes = new Uint8Array(await res.arrayBuffer());
    if(!goat || bytes.length < 16) return null;
    return { slot, goat, bytes };
  }catch{ return null; }
}
async function goatUnlock(goat, slot, budget){
  if(!budget.spend('wasm:' + slot.id.slice(0,20))) return '';
  let bytes;
  try{
    const r = await fetch(slot.origin + '/js/wasm/lock.wasm', {
      headers: { 'User-Agent': UA, 'Referer': slot.embedUrl },
      signal: AbortSignal.timeout(9000),
    });
    if(!r.ok) return '';
    bytes = await r.arrayBuffer();
  }catch{ return ''; }

  let found = '';
  const bg = {
    __wbg_fetch_e6e8e0a221783759: (_w, req) => {
      const href = String(req?.url || '');
      if(href.includes('/fetch')) return Promise.resolve(new Response(goat.bytes, { headers: { goat: goat.goat } }));
      if(href.includes('.m3u8')){ found = href; return Promise.resolve(new Response('#EXTM3U\n#EXT-X-VERSION:3\n')); }
      return Promise.resolve(new Response('', { status: 404 }));
    },
    __wbg_instanceof_Window_ed49b2db8df90359: () => 1,
    __wbg_instanceof_Document_50f5ff170c1a7826: () => 1,
    __wbg_instanceof_Response_ee1d54d79ae41977: () => 1,
    __wbg_instanceof_Promise_0094681e3519d6ec: () => 1,
    __wbg_eval_3f0b9f0cbaf45a34: (c) => { try{ return eval(String(c)); }catch{ return null; } },
    __wbg_static_accessor_GLOBAL_THIS_e628e89ab3b1c95f: () => globalThis,
    __wbg_static_accessor_SELF_a621d3dfbb60d0ce: () => globalThis,
    __wbg_static_accessor_GLOBAL_12837167ad935116: () => globalThis,
    __wbg_static_accessor_WINDOW_f8727f0cf888e0bd: () => globalThis,
    __wbg_queueMicrotask_5bb536982f78a56f: (fn) => { try{ queueMicrotask(fn); }catch{} return 0; },
    __wbg_queueMicrotask_0aa0a927f78f5d98: (fn) => { try{ queueMicrotask(fn); }catch{} return 0; },
  };
  const stub = () => 0;
  const wrap = (o) => new Proxy(o, { get: (t, k) => (k in t ? t[k] : stub) });

  let inst;
  try{
    const mod = await WebAssembly.instantiate(bytes, { './locked_bg.js': wrap(bg), wbg: wrap({}) });
    inst = mod.instance || mod;
  }catch{ return ''; }

  const ex = inst.exports || {};
  if(!ex.memory) return '';
  const enc = new TextEncoder();
  const put = (str) => {
    const b = enc.encode(str);
    const p = ex.__wbindgen_malloc ? ex.__wbindgen_malloc(b.length) : 0;
    new Uint8Array(ex.memory.buffer, p, b.length).set(b);
    return [p, b.length];
  };
  try{
    if(ex.init_wasm) await ex.init_wasm();
    if(ex.set_stream_jw){
      const a = put(slot.source), b = put(slot.id), c = put(slot.stream);
      await ex.set_stream_jw(a[0], a[1], b[0], b[1], c[0], c[1]);
    }
  }catch{}
  return found;
}

// --- Budget ------------------------------------------------------------------
function newCycleBudget(limit = TOTAL_SUBREQUEST_LIMIT){
  return {
    total: limit, used: 0, log: [],
    spend(label = ''){
      if(this.used >= this.total) return false;
      this.used++; this.log.push(label); return true;
    },
    remaining(){ return this.total - this.used; },
  };
}

// --- Memory ------------------------------------------------------------------
const MEMORY = {
  pageYield: new Map(), siteScore: new Map(), siteDead: new Map(), siteWins: new Map(),
  lastIngest: 0, lastAdded: 0, lastSource: '', cursor: 0, sourceCursor: 0, playerCursor: 0,
};

// --- API POOL (read model for Render) ---------------------------------------
const POOL = { rev: 0, cycle: null, matches: new Map(), startedAt: 0, lastRun: 0, running: false };
const POOL_TTL_MS = 20 * 60 * 1000;

function poolPrune(){
  const cutoff = Date.now() - POOL_TTL_MS;
  for(const [k, m] of POOL.matches) if(m.lastSeen < cutoff) POOL.matches.delete(k);
}
function poolUpsert(match){
  const key = matchKey(match.title, match.url);
  if(!key) return null;
  const prev = POOL.matches.get(key);
  const rec = {
    key,
    title: match.title,
    teamA: match.teamA || '',
    teamB: match.teamB || '',
    league: match.league || '',
    live: Boolean(match.live),
    kickoff: match.kickoff ? new Date(match.kickoff).toISOString() : '',
    source: match.source || '',
    region: match.region || '',
    firstSeen: prev ? prev.firstSeen : Date.now(),
    lastSeen: Date.now(),
    streams: match.verified.map(v=>({
      url: v.url,
      host: v.host || '',
      tier: v.tier ?? 2,
      reason: v.reason || '',
      clearkey: v.clearkey || '',
      referer: v.referer || '',
    })),
  };
  POOL.matches.set(key, rec);
  POOL.rev++;
  return rec;
}
function poolSelect({ live, league, q, key }){
  let list = [...POOL.matches.values()];
  if(key) list = list.filter(m=>m.key === key);
  if(live) list = list.filter(m=>m.live);
  if(league) list = list.filter(m=>(m.league || '').toLowerCase() === league.toLowerCase());
  if(q){
    const needle = q.toLowerCase();
    list = list.filter(m=>(m.title + ' ' + m.league).toLowerCase().includes(needle));
  }
  list.sort((a,b)=>(Number(b.live) - Number(a.live)) || (b.streams.length - a.streams.length) || (b.lastSeen - a.lastSeen));
  return list;
}
function publicMatch(m, base){
  return { ...m, streams: m.streams.map(s=>({ ...s, abs: s.referer || base })) };
}

function corsHeaders(env){
  return {
    'Access-Control-Allow-Origin': env.CORS_ORIGIN || '*',
    'Access-Control-Allow-Headers': 'authorization, x-api-key, x-worker-secret, content-type, if-none-match',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Max-Age': '86400',
  };
}
function json(env, data, status = 200, extra = {}){
  return new Response(JSON.stringify(data, null, 2), {
    status,
    headers: { 'Content-Type':'application/json; charset=utf-8', 'Cache-Control':'no-store', ...corsHeaders(env), ...extra },
  });
}
function safeEq(a, b){
  const x = String(a), y = String(b);
  if(x.length !== y.length) return false;
  let diff = 0;
  for(let i=0;i<x.length;i++) diff |= x.charCodeAt(i) ^ y.charCodeAt(i);
  return diff === 0;
}
function apiAuthorized(request, env){
  const token = env.API_TOKEN || env.WORKER_SECRET;
  if(!token) return false;
  const bearer = /^Bearer\s+(.+)$/i.exec(request.headers.get('authorization') || '')?.[1] || '';
  return [bearer, request.headers.get('x-api-key') || '', request.headers.get('x-worker-secret') || '']
    .some(t=>t && safeEq(t, token));
}
async function notifyRender(env, matches){
  if(!env.RENDER_WEBHOOK_URL || !matches.length) return 0;
  try{
    await fetch(env.RENDER_WEBHOOK_URL, {
      method:'POST',
      headers:{ 'Content-Type':'application/json', 'x-worker-secret': env.WORKER_SECRET || '' },
      body: JSON.stringify({ event:'matches', at: Date.now(), matches }),
      signal: AbortSignal.timeout(8000),
    });
    return 1;
  }catch{ return 0; }
}
async function enqueueRenderIngest(env, entries){
  const token = String(env.QSTASH_TOKEN || '').trim();
  if(!token) return null;
  const destination = String(env.RENDER_INGEST_URL || '').trim();
  if(!destination) throw new Error('RENDER_INGEST_URL is not configured');
  const base = String(env.QSTASH_URL || 'https://qstash.upstash.io').replace(/\/+$/, '');
  const publishUrl = `${base}/v2/publish/${destination}`;
  return fetch(publishUrl, {
    method:'POST',
    headers:{
      'Authorization':`Bearer ${token}`,
      'Content-Type':'application/json',
      'Upstash-Forward-x-worker-secret':String(env.WORKER_SECRET || ''),
      'Upstash-Retries':'5',
      'Upstash-Flow-Control-Key':'streamhunt-football-ingest',
      'Upstash-Flow-Control-Value':'parallelism=1',
    },
    body:JSON.stringify({ entries }),
    signal:AbortSignal.timeout(15000),
  });
}

// --- Match identity ----------------------------------------------------------
function matchKey(title, fallback = ''){
  const t = String(title || '').replace(/^\[LIVE\]\s*/i, '').trim();
  const teams = parseTeams(t);
  if(teams.length >= 2 && teams[0] && teams[1]) return teams.map(s=>slugify(s)).sort().join('::');
  const s = slugify(t || fallback);
  return s && s !== 'event' ? s : '';
}
function matchTokens(match){
  const raw = [match.teamA, match.teamB, ...(match.teams || [])].filter(Boolean).join(' ');
  const words = raw.toLowerCase().split(/[^a-z0-9]+/).filter(w=>w.length >= 3 && !STOP_TOKENS.has(w));
  return [...new Set(words)];
}
function matchHits(html, match){
  if(!match.tokens.length) return 0;
  const hay = html.slice(0, 60000).toLowerCase();
  let n = 0;
  for(const t of match.tokens) if(hay.includes(t)) n++;
  return n;
}

// --- Sources (football fixtures only) ---------------------------------------
const MATCH_SOURCES = [
  { name:'PPV', region:'int',
    index:['https://ppv.st/', ...PPV_CATEGORY_ANCHORS.map(a=>'https://ppv.st/' + a)],
    links:[/\/live\/([a-z0-9-]+)\/(\d{4}-\d{2}-\d{2})\/([a-z0-9-]+)/gi] },
  { name:'StreamFree', region:'us',
    index:['https://strmfree.pk/', 'https://strmfree.link/'],
    links:[/\/player\/(?:soccer|football)\/([a-z0-9-]+)/gi] },
  { name:'VIPLeague', region:'int',
    index:['https://vipleague.im/football', 'https://vipleague.st/football', 'https://vipleague.lc/football'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'VIPBox', region:'int',
    index:['https://www.vipbox.lc/football', 'https://vipbox.st/football'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'TotalSportek', region:'int',
    index:['https://totalsportek.pro/football', 'https://totalsportek.pro/'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi, /\/match\/([a-z0-9-]+)/gi] },
  { name:'Cricfree', region:'int',
    index:['https://cricfree.live/live/football', 'https://cricfree.live/', 'https://cricfree.io/live/football'],
    links:[/\/live\/([a-z0-9-]+)/gi] },
  { name:'SportsHub', region:'int', index:['https://sportshub.stream/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'RojaDirecta', region:'eu', index:['https://www.rojadirecta.eu/'], links:[/\/(?:futbol|football)\/([a-z0-9-]+)/gi] },
  { name:'StreamEast', region:'us',
    index:['https://the.st/football', 'https://streameast.xyz/football', 'https://www.streameast.best/football'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi, /\/match\/([a-z0-9-]+)/gi] },
  { name:'Sportsurge', region:'us', index:['https://sportsurge.net/#/events', 'https://sportsurge.net/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'MethStreams', region:'us',
    index:['https://methstreams.com/football', 'https://methstreams.com/'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi, /\/match\/([a-z0-9-]+)/gi] },
  { name:'Crackstreams', region:'us',
    index:['https://crackstreams.biz/football', 'https://crackstreams.biz/'],
    links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'WeakSpell', region:'us', index:['https://weakspell.to/football', 'https://weakspell.to/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'SportsBay', region:'int', index:['https://sportsbay.org/football', 'https://sportsbay.org/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'BuffStreams', region:'us', index:['https://buffstreams.app/football', 'https://buffstreams.app/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'FootyBite', region:'int', index:['https://footybite.to/', 'https://footybite.cc/'], links:[/\/events?\/([a-z0-9-]+)/gi, /\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'HesGoal', region:'int', index:['https://hesgoal.pro/', 'https://www.hesgoal.win/'], links:[/\/match\/([a-z0-9-]+)/gi, /\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'Yoursport', region:'int', index:['https://yoursport.se/football', 'https://yoursport.se/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'Stream2Watch', region:'int', index:['https://www.stream2watch.is/football', 'https://www.stream2watch.is/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'Bosscast', region:'us', index:['https://bosscast.net/', 'https://bosscast.net/football'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'12thPlayer', region:'int', index:['https://12thplayer.com/football', 'https://12thplayer.com/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'FirstRow', region:'us', index:['https://firstrowsports.eu/football', 'https://firstrowsports.eu/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'StreamHD', region:'int', index:['https://streamhd.eu/football', 'https://streamhd.eu/'], links:[/\/(?:football|soccer)\/([a-z0-9-]+)/gi] },
  { name:'DaddyLive', region:'uk',
    index:['https://dlive.sx/', 'https://thedaddy.pk/', 'https://thedaddy.li/'],
    links:[/stream-(\d+)\.php/gi, /watch(?:extra|streamed|livelive)?\.php\?id=(\d+)/gi] },
  { name:'EpicSport', region:'int', index:[], links:[/((?:play|watch)\.php[^"'<\s]+)/gi], auth:true },
];

const GENERIC_MATCH_HREF = /href\s*=\s*["']([^"']*(?:football|soccer|futbol|calcio)[^"']*)["']/gi;
const FOOTBALL_HINT = /\b(football|soccer|futbol|calcio|fussball)\b/i;

// --- Fetch -------------------------------------------------------------------
function baseHeaders(referer, cookie, ua){
  const h = {
    'User-Agent': ua || UA,
    'Accept':'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language':'en-US,en;q=0.9',
    'DNT':'1',
    'Upgrade-Insecure-Requests':'1',
  };
  if(cookie) h['Cookie'] = cookie;
  if(referer) h['Referer'] = referer;
  return h;
}
async function fetchDocument(url, referer, budget, cookie = ''){
  if(!budget.spend('fetch:' + url.slice(0,60))) return null;
  try{
    const res = await fetch(url, { headers: baseHeaders(referer, cookie), redirect:'follow', signal: AbortSignal.timeout(12000) });
    if(res.status >= 400) throw new Error('HTTP ' + res.status);
    return res;
  }catch(e){
    budget.log.push('ERR ' + url.slice(0,60) + ' ' + (e && e.message));
    return null;
  }
}
async function authenticate(budget){
  if(!budget.spend('auth:gate')) return { host:'', cookie:'' };
  try{
    const first = await fetch(GATEWAY, { headers: baseHeaders(''), redirect:'follow', signal: AbortSignal.timeout(12000) });
    if(first.status >= 400) return { host:'', cookie:'' };
    const jar = new Map();
    for(const line of first.headers.getSetCookie?.() || []){
      const [pair] = line.split(';');
      const eq = pair.indexOf('=');
      if(eq > 0) jar.set(pair.slice(0,eq).trim(), pair.slice(eq+1).trim());
    }
    const gate = await first.text();
    const tokenUrl = /window\.location\.replace\(['"]([^'"]+)['"]\)/.exec(gate)?.[1];
    const cookie = [...jar.entries()].map(([k,v])=>`${k}=${v}`).join('; ');
    if(tokenUrl && budget.spend('auth:token')){
      const second = await fetch(tokenUrl, { headers:{ 'User-Agent': UA, 'Referer': GATEWAY + '/', 'Cookie': cookie }, redirect:'follow', signal: AbortSignal.timeout(12000) });
      for(const line of second.headers.getSetCookie?.() || []){
        const [pair] = line.split(';');
        const eq = pair.indexOf('=');
        if(eq > 0) jar.set(pair.slice(0,eq).trim(), pair.slice(eq+1).trim());
      }
      return { host: new URL(second.url || GATEWAY).origin, cookie: [...jar.entries()].map(([k,v])=>`${k}=${v}`).join('; ') };
    }
    return { host: new URL(first.url || GATEWAY).origin, cookie };
  }catch{ return { host:'', cookie:'' }; }
}

// --- Anchor harvesting -------------------------------------------------------
function matchesAny(href, list){
  for(const re of list){ re.lastIndex = 0; if(re.test(href)) return true; }
  return false;
}
function slugTitle(url){
  try{
    const p = new URL(url);
    let s = p.pathname.split('/').filter(Boolean).pop() || '';
    s = s.replace(/\.(php|html?|aspx)$/i,'').replace(/^stream-?/i,'').replace(/[-_]+/g,' ').trim();
    return decodeEntities(decodeURIComponent(s));
  }catch{ return ''; }
}
function parseMatchAnchors(html, base, src){
  const out = [];
  const re = /<a\b([^>]*)>([\s\S]{0,220}?)<\/a>/gi;
  let m;
  while((m = re.exec(html))!==null){
    const href = /href\s*=\s*["']([^"']+)["']/i.exec(m[1])?.[1];
    if(!href) continue;
    if(!matchesAny(href, src.links) && !FOOTBALL_HINT.test(href)) continue;
    const abs = toAbs(href, base);
    if(!abs || isStreamUrl(abs)) continue;
    const rawLabel = /title\s*=\s*["']([^"']+)["']/i.exec(m[1])?.[1]
      || m[2].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
    const label = decodeEntities(rawLabel)
      .replace(/^\d{1,2}:\d{2}\s*(?:am|pm|utc|gmt)?\s*/i,'')
      .replace(/\s+/g,' ').trim().slice(0, 120);
    out.push({ url: abs, label });
  }
  for(const gm of html.matchAll(GENERIC_MATCH_HREF)){
    const abs = toAbs(gm[1], base);
    if(!abs || isStreamUrl(abs)) continue;
    out.push({ url: abs, label: '' });
  }
  return out;
}

// --- Match description -------------------------------------------------------
function describeMatch(url, label, src, referer){
  const title = (label || slugTitle(url) || '').replace(/\s+/g,' ').trim();
  if(!title) return null;
  const teams = parseTeams(title);
  let league = '';
  for(const {re,tag} of LEAGUE_MAP) if(re.test(title + ' ' + url)){ league = tag; break; }

  const slugTokens = url.toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);
  const leagueSlug = slugTokens.some(t=>LEAGUE_RANK.has(t));
  const teamSlug = slugTokens.some(t=>TEAM_WORDS.has(t));
  const footballish = teams.length >= 2 || !!league || leagueSlug || teamSlug || FOOTBALL_HINT.test(url + ' ' + title);
  if(!footballish) return null;

  const display = (teams.length >= 2) ? `${teams[0]} vs ${teams[1]}` : title;
  const match = {
    url,
    title: display,
    teamA: teams[0] || '',
    teamB: teams[1] || '',
    teams,
    league,
    live: isLive(title),
    kickoff: kickoffFrom(title),
    source: src.name,
    region: src.region || '',
    referer: referer || url,
    mirrorPages: [],
    links: new Map(),
    verified: [],
    pageHits: 0,
    tokens: [],
  };
  match.tokens = matchTokens(match);
  return match;
}

// --- Player route / mirror variants -----------------------------------------
function routeVariants(url){
  const out = new Set();
  try{
    const p = new URL(url);
    const dl = p.pathname.match(/^\/(?:stream|cast|watch|plus|casting|player|hub)\/stream-(\d+)\.php$/i);
    const qid = p.searchParams.get('id');
    if(dl){
      for(const r of DL_PLAYER_ROUTES) out.add(`${p.origin}/${r}/stream-${dl[1]}.php`);
      for(const f of DL_EXTRA_FAMILIES) out.add(`${p.origin}/${f}.php?id=${dl[1]}`);
    } else if(/^\/watch(?:extra|streamed|livelive)?\.php$/i.test(p.pathname) && qid){
      for(const r of DL_PLAYER_ROUTES) out.add(`${p.origin}/${r}/stream-${qid}.php`);
      for(const f of DL_EXTRA_FAMILIES) out.add(`${p.origin}/${f}.php?id=${qid}`);
    }
    for(const host of [...MIRRORS, ...DL_BASES]){
      try{
        const h = new URL(host);
        if(h.host !== p.host) out.add(h.origin + p.pathname + p.search);
      }catch{}
    }
  }catch{}
  out.delete(url);
  return [...out];
}

// --- Match-scoped extraction -------------------------------------------------
function extractForMatch(match, html, pageUrl, depth, ctx){
  const push = (raw, clearkey = '', score = 10) => {
    if(match.links.size >= MAX_CANDIDATES_PER_MATCH) return;
    const url = unwrapLink(raw, pageUrl);
    if(!url || !isStreamUrl(url) || match.links.has(url)) return;
    let host = '';
    try{ host = new URL(url).host; }catch{}
    match.links.set(url, { url, referer: pageUrl, host, clearkey, score, depth });
  };

  const recurse = (raw) => {
    if(depth >= MAX_RECURSE) return;
    const abs = toAbs(raw, pageUrl);
    if(!abs || !isEmbedUrl(abs)) return;
    if(ctx.visited.has(abs) || ctx.pending.length >= MAX_PENDING) return;
    if(ctx.budget.remaining() <= ctx.floor || Date.now() > ctx.deadline) return;
    ctx.visited.add(abs);
    const p = (async()=>{
      const r = await fetchDocument(abs, pageUrl, ctx.budget);
      if(!r) return;
      const t = await r.text();
      extractForMatch(match, t, abs, depth + 1, ctx);
      await drainGoatsForMatch(match, t, abs, ctx);
    })().catch(e=>{ ctx.budget.log.push('RECURSE ' + (e && e.message)); });
    ctx.pending.push(p);
  };

  const scripts = [];
  const scriptRe = /<script\b[^>]*>([\s\S]*?)<\/script>/gi;
  let sm;
  while((sm = scriptRe.exec(html))!==null) scripts.push(sm[1]);
  const body = html.replace(/<script\b[\s\S]*?<\/script>/gi, ' ');

  let m;
  const onclickRe = /(?:changeIframe|loadPlayer|loadStream|setStream|playSrc|switchStream|openPlayer|loadVideo)\s*\(\s*['"]([^'"]+)['"]/gi;
  while((m = onclickRe.exec(body))!==null){
    if(isStreamUrl(m[1])) push(m[1], '', 30); else recurse(m[1]);
  }

  const srcRe = /(?:data-src|data-lazy|data-video|data-file|data-url|data-stream|src|file|movie)\s*=\s*["']([^"']+)["']/gi;
  while((m = srcRe.exec(body))!==null){
    const u = m[1].trim();
    if(/^about:blank|^javascript:|^#/i.test(u)) continue;
    if(isStreamUrl(u)) push(u, '', 25); else recurse(u);
  }

  const jsonRe = /"(?:url|file|source|src|stream|hls|dash|mp4|m3u8|link|video|playlist|manifest)"\s*:\s*"([^"]+)"/gi;
  while((m = jsonRe.exec(body))!==null){
    if(isStreamUrl(m[1])) push(m[1], '', 25); else recurse(m[1]);
  }

  for(const re of STREAM_RE_LIST){ re.lastIndex = 0; let rm; while((rm = re.exec(body))!==null) push(rm[0], '', 20); }
  const relRe = /['"\s(]((?:[\w./~-]+\/)?[\w.-]+\.(?:m3u8|mpd|mp4|mkv|ts)(?:\?[\w.&=%-]*)?)['"\s)>]/gi;
  while((m = relRe.exec(body))!==null){ const u = toAbs(m[1], pageUrl); if(u) push(u, '', 20); }

  const cfgSeen = new Set();
  const cfgPush = (u, ck) => { if(isStreamUrl(u)) push(u, ck || '', 28); else recurse(u); };
  extractPlayerConfigs(body, cfgSeen, cfgPush);
  for(const s of scripts) extractPlayerConfigs(s, cfgSeen, cfgPush);

  const iframeRe = /<iframe\b[^>]*src=["']([^"']+)["']/gi;
  while((m = iframeRe.exec(body))!==null) recurse(m[1]);

  const locRe = /(?:window|document|top|self)?\.?\s*location(?:\.href)?\s*=\s*['"]([^'"]+)['"]/gi;
  while((m = locRe.exec(html))!==null){
    if(isStreamUrl(m[1])) push(m[1], '', 22); else recurse(m[1]);
  }

  const out = { seen: new Set(), push: (e)=>push(e.url, e.clearkey || '', 35) };
  let globalClear = '';
  for(const s of scripts) globalClear = extractPayloads(s, out) || globalClear;
  crackScripts(scripts, out);

  let guard = 0;
  const anyRe = /https?:\/\/[^\s"'<>\\)+]+?\.(?:m3u8|mpd|mp4)(?:\?[^\s"'<>\\]+)?/gi;
  while((m = anyRe.exec(html))!==null && guard++ < 60) push(m[0], globalClear, 18);
}

async function drainGoatsForMatch(match, html, pageUrl, ctx){
  const embeds = new Set();
  for(const m of html.matchAll(/https?:\/\/[^"'\s<>]*embed\.st\/embed\/[^"'\s<>]+/gi)) embeds.add(m[0]);
  for(const embedUrl of embeds){
    if(ctx.budget.remaining() <= ctx.floor + 2) break;
    const hit = await goatFetch(embedUrl, ctx.budget);
    if(!hit) continue;
    const m3u8 = await goatUnlock(hit.goat, hit.slot, ctx.budget);
    if(m3u8 && !match.links.has(m3u8)){
      let host = ''; try{ host = new URL(m3u8).host; }catch{}
      match.links.set(m3u8, { url: m3u8, referer: hit.slot.origin + '/', host, clearkey: '', score: 45, depth: 1 });
    }
  }
}

// --- Discovery ---------------------------------------------------------------
async function discoverMatches(budget, deadline){
  const found = new Map();
  const floor = PROBE_RESERVE + FILL_RESERVE;
  const now = Date.now();

  const scored = [...MATCH_SOURCES].map((s, i)=>({ s, i, score: MEMORY.siteScore.get(s.name) || 0 }));
  scored.sort((a,b)=>{
    const d = b.score - a.score;
    if(d) return d;
    const ra = (a.i - MEMORY.sourceCursor + MATCH_SOURCES.length) % MATCH_SOURCES.length;
    const rb = (b.i - MEMORY.sourceCursor + MATCH_SOURCES.length) % MATCH_SOURCES.length;
    return ra - rb;
  });
  MEMORY.sourceCursor = (MEMORY.sourceCursor + MAX_SOURCES_PER_RUN) % MATCH_SOURCES.length;

  const picks = [];
  for(const x of scored){
    if(picks.length >= MAX_SOURCES_PER_RUN) break;
    if((MEMORY.siteDead.get(x.s.name) || 0) > now) continue;
    picks.push(x.s);
  }
  for(const x of scored){
    if(picks.length >= MAX_SOURCES_PER_RUN) break;
    if(picks.includes(x.s)) continue;
    picks.push(x.s);
  }

  let cookie = '';
  if(picks.some(s=>s.auth)){
    const a = await authenticate(budget);
    cookie = a.cookie || '';
  }

  for(const src of picks){
    if(budget.remaining() <= floor || Date.now() > deadline) break;
    const pages = src.index.slice(0, MAX_INDEX_PAGES);
    if(!pages.length) continue;
    const useCookie = src.auth ? cookie : '';

    let contributed = 0;
    for(const iu of pages){
      if(budget.remaining() <= floor || Date.now() > deadline) break;
      const res = await fetchDocument(iu, src.index[0], budget, useCookie);
      if(!res){ MEMORY.siteDead.set(src.name, Date.now() + DEAD_COOLDOWN_MS); continue; }
      let html = '';
      try{ html = await res.text(); }catch{ continue; }
      if(!html || html.length < 300) continue;

      for(const a of parseMatchAnchors(html, iu, src)){
        const m = describeMatch(a.url, a.label, src, iu);
        if(!m) continue;
        const k = matchKey(m.title, a.url);
        if(!k) continue;
        if(found.has(k)){
          const prev = found.get(k);
          if(prev.mirrorPages.length < MAX_MIRROR_PAGES && prev.url !== m.url) prev.mirrorPages.push(m.url);
          continue;
        }
        found.set(k, m);
        contributed++;
      }
      if(contributed >= 12) break;
    }
    if(contributed > 0){
      MEMORY.siteScore.set(src.name, (MEMORY.siteScore.get(src.name) || 0) + contributed);
      MEMORY.siteDead.delete(src.name);
    }
  }
  return [...found.values()];
}

// --- Rank / staleness --------------------------------------------------------
function rankMatch(m){
  const lr = m.league && LEAGUE_RANK.has(slugify(m.league)) ? LEAGUE_RANK.get(slugify(m.league)) : 40;
  let timeRank = 500;
  if(m.kickoff) timeRank = Math.min(480, Math.abs(m.kickoff - Date.now()) / 60000);
  return (m.live ? 0 : 1000) + timeRank + lr * 0.1;
}
function staleMatch(m){
  if(m.live) return false;
  if(m.kickoff && Date.now() - m.kickoff > 3 * 3600e3) return true;
  const dateSlug = /\/(\d{4}-\d{2}-\d{2})\//.exec(m.url);
  if(dateSlug && dateSlug[1] < new Date().toISOString().slice(0,10)) return true;
  return false;
}

// --- Harvest -----------------------------------------------------------------
async function harvestMatch(match, budget, deadline, floor){
  if(budget.remaining() <= floor || Date.now() > deadline) return;
  const ctx = { visited: new Set([match.url]), pending: [], budget, deadline, floor };
  const res = await fetchDocument(match.url, match.referer || match.url, budget);
  if(!res) return;
  let html = '';
  try{ html = await res.text(); }catch{ return; }
  if(!html || html.length < 200) return;

  match.live = isLive(html) || match.live;
  const hits = matchHits(html, match);
  if(hits === 0 && match.tokens.length >= 2) return;   // redirected to a generic index
  match.pageHits = hits;

  extractForMatch(match, html, match.url, 0, ctx);
  await drainGoatsForMatch(match, html, match.url, ctx);

  let routes = 0;
  for(const alt of routeVariants(match.url)){
    if(routes >= MAX_ROUTE_VARIANTS) break;
    if(budget.remaining() <= floor || Date.now() > deadline) break;
    routes++;
    const r = await fetchDocument(alt, match.url, budget);
    if(!r) continue;
    let t = '';
    try{ t = await r.text(); }catch{ continue; }
    if(!t || t.length < 200) continue;
    if(!match.live && isLive(t)) match.live = true;
    extractForMatch(match, t, alt, 1, ctx);
  }

  if(ctx.pending.length){
    const guard = new Promise(r=>setTimeout(r, Math.max(0, Math.min(6000, deadline - Date.now()))));
    await Promise.race([Promise.allSettled(ctx.pending), guard]);
    for(const p of ctx.pending) await p.catch(()=>{});
  }
}

// --- Verification ------------------------------------------------------------
function diverseOrder(cands){
  const seen = new Set(), first = [], rest = [];
  for(const c of cands){
    if(seen.has(c.host)) rest.push(c);
    else { seen.add(c.host); first.push(c); }
  }
  return [...first, ...rest];
}

async function verifyMatch(match, budget, deadline, maxStreams, counter){
  const cands = diverseOrder([...match.links.values()].sort((a,b)=>b.score - a.score));
  for(const c of cands){
    if(match.verified.length >= maxStreams) break;
    if(budget.remaining() <= 2 || Date.now() > deadline) break;
    if(counter && counter.n >= counter.max) break;
    if(match.verified.some(v=>v.url === c.url)) continue;
    await resolveStream(c, budget);
    const r = await probe(c, budget);
    if(counter) counter.n++;
    c.tier = r.tier; c.reason = r.reason;
    if(r.tier < 2) match.verified.push(c);
  }
  const seenHost = new Set(), keep = [];
  for(const v of match.verified){
    if(seenHost.has(v.host)) continue;
    seenHost.add(v.host); keep.push(v);
  }
  for(const v of match.verified) if(!keep.includes(v)) keep.push(v);
  match.verified = keep.slice(0, maxStreams);
}

// --- Top-up: live matches below MIN get extra pressure ----------------------
async function topUpMatch(match, budget, deadline){
  const floor = PROBE_RESERVE;

  for(const mp of match.mirrorPages.slice(0, MAX_MIRROR_PAGES)){
    if(budget.remaining() <= floor || Date.now() > deadline) break;
    if(match.links.size >= MAX_CANDIDATES_PER_MATCH) break;
    const ctx = { visited: new Set([match.url, mp]), pending: [], budget, deadline, floor };
    const res = await fetchDocument(mp, match.referer || mp, budget);
    if(!res) continue;
    let html = '';
    try{ html = await res.text(); }catch{ continue; }
    if(!html || html.length < 200) continue;
    if(matchHits(html, match) === 0 && match.tokens.length >= 2) continue;
    extractForMatch(match, html, mp, 1, ctx);
    await drainGoatsForMatch(match, html, mp, ctx);
  }

  let routes = 0;
  for(const alt of routeVariants(match.url)){
    if(routes >= MAX_ROUTE_VARIANTS * 2) break;
    if(budget.remaining() <= floor || Date.now() > deadline) break;
    if(match.links.size >= MAX_CANDIDATES_PER_MATCH) break;
    routes++;
    const ctx = { visited: new Set([match.url]), pending: [], budget, deadline, floor };
    const r = await fetchDocument(alt, match.url, budget);
    if(!r) continue;
    let t = '';
    try{ t = await r.text(); }catch{ continue; }
    if(!t || t.length < 200) continue;
    extractForMatch(match, t, alt, 1, ctx);
    await drainGoatsForMatch(match, t, alt, ctx);
  }
}

// --- Resolve + probe ---------------------------------------------------------
async function resolveStream(entry, budget){
  if(!/^https?:\/\//.test(entry.url)) return entry;
  if(!/\.m3u8(\?|$)/i.test(entry.url)) return entry;
  if(!budget.spend('resolve:' + entry.url.slice(0,40))) return entry;

  let master;
  try{
    const res = await fetch(entry.url, { headers: baseHeaders(entry.referer, undefined, entry.userAgent || UA), redirect:'follow', signal: AbortSignal.timeout(9000) });
    if(!res.ok) return entry;
    master = await res.text();
  }catch{ return entry; }
  if(!/^\s*#EXTM3U/.test(master)) return entry;

  const keyUri = /#EXT-X-KEY:[^\n]*URI=["']([^"']+)["']/i.exec(master)?.[1] || '';
  let chosen = null, maxBw = -1;
  for(const inf of master.matchAll(/#EXT-X-STREAM-INF:([^\n]*)\n([^\n]+)/g)){
    const bw = parseInt((inf[1].match(/BANDWIDTH=(\d+)/i) || [])[1] || '0', 10);
    const uri = inf[2].trim();
    if(!/\.m3u8(\?|$)/i.test(uri)) continue;
    if(bw > maxBw){ maxBw = bw; chosen = uri; }
  }
  if(chosen){ try{ entry.url = new URL(chosen, entry.url).toString(); }catch{} }

  if(keyUri && budget.remaining() > 1){
    let abs = keyUri;
    try{ abs = new URL(keyUri, entry.url).toString(); }catch{}
    if(budget.spend('key:' + abs.slice(0,40))){
      try{
        const kr = await fetch(abs, { headers: baseHeaders(entry.referer, undefined, entry.userAgent || UA), redirect:'follow', signal: AbortSignal.timeout(7000) });
        if(kr.ok){
          const hex = bytesToHex(new Uint8Array(await kr.arrayBuffer()));
          if(hex.length === 32) entry.clearkey = 'default-key:' + hex;
        }
      }catch{}
    }
  }
  return entry;
}
async function probe(entry, budget){
  const refs = [...new Set([entry.referer || '', '', entry.url.split('/')[2]])].filter(Boolean);
  let lastStatus = 0, headBlocked = false;

  for(const ref of refs){
    if(budget.remaining() < 1) break;
    if(!budget.spend('probe:' + entry.url.slice(0,40))) break;
    const h = { 'User-Agent': entry.userAgent || UA, 'Accept':'*/*' };
    if(ref) h['Referer'] = ref;
    try{
      const res = await fetch(entry.url, { method:'HEAD', headers:h, redirect:'follow', signal: AbortSignal.timeout(7000) });
      lastStatus = res.status;
      if(res.status === 405 || res.status === 501){ headBlocked = true; break; }
      const ct = (res.headers.get('content-type') || '').toLowerCase();
      if(res.status >= 200 && res.status < 300){
        if(/video\/|audio\/|application\/vnd\.apple\.mpegurl|application\/dash\+xml|application\/x-mpegurl|application\/octet-stream/i.test(ct))
          return { tier: 0, reason: 'video-content' };
        if(budget.remaining() > 1 && budget.spend('probe2:' + entry.url.slice(0,40))){
          const g = await fetch(entry.url, { headers:h, redirect:'follow', signal: AbortSignal.timeout(7000) });
          if(g.ok){
            const buf = new Uint8Array(await g.arrayBuffer());
            const head = utf8(buf.subarray(0, 800));
            if(/#EXTM3U|#EXT-X|\.mpd|<MPD/i.test(head)) return { tier: 1, reason: 'hls-text' };
            const wrap = sniffSegmentWrap(buf.subarray(0, SNIFF_BYTES));
            if(wrap && (wrap.tsBytes || hasTsSync(buf.subarray(0, SNIFF_BYTES)))) return { tier: 0, reason: 'ts-' + wrap.kind };
            if(/video/i.test(g.headers.get('content-type') || '')) return { tier: 0, reason: 'video-get' };
          }
        }
      }
    }catch{ lastStatus = 0; }
  }

  if(headBlocked && budget.remaining() > 1 && budget.spend('probe-get:' + entry.url.slice(0,40))){
    try{
      const g = await fetch(entry.url, {
        headers: { 'User-Agent': entry.userAgent || UA, 'Accept':'*/*', ...(entry.referer ? { Referer: entry.referer } : {}) },
        redirect:'follow', signal: AbortSignal.timeout(7000),
      });
      if(g.ok){
        const buf = new Uint8Array(await g.arrayBuffer());
        const head = utf8(buf.subarray(0, 800));
        if(/#EXTM3U|#EXT-X|\.mpd|<MPD/i.test(head)) return { tier: 1, reason: 'hls-text-get' };
        const wrap = sniffSegmentWrap(buf.subarray(0, SNIFF_BYTES));
        if(wrap && (wrap.tsBytes || hasTsSync(buf.subarray(0, SNIFF_BYTES)))) return { tier: 0, reason: 'ts-' + wrap.kind + '-get' };
        if(/video|mpegurl|dash/i.test(g.headers.get('content-type') || '')) return { tier: 0, reason: 'video-get' };
      }
    }catch{}
  }

  if(lastStatus === 403 || lastStatus === 401) return { tier: 2, reason: 'auth-gated' };
  return { tier: 2, reason: 'unprobed' };
}

// --- Entry build -------------------------------------------------------------
function buildEntry(match, cand){
  return {
    url: cand.url,
    title: (match.live ? '[LIVE] ' : '') + match.title,
    logo: (match.league && match.teams[0]) ? `${match.league}|${slugify(match.teams[0])}` : '',
    group: match.league || match.teams[0] || match.source,
    tvgId: match.league ? `${slugify(match.league)}.${slugify(match.teams[0] || '')}${match.teams[1] ? '.v.' + slugify(match.teams[1]) : ''}` : '',
    country: match.region || '',
    userAgent: '',
    referer: cand.referer || match.url,
    clearkey: cand.clearkey || '',
  };
}

// --- Cycle -------------------------------------------------------------------
async function runCycle(env, mode = 'football', opts = {}){
  const cfg = MODES[mode] || MODES.football;
  const deadline = Date.now() + SOFT_DEADLINE_MS;
  const budget = newCycleBudget();
  const probeCounter = { n: 0, max: Number(env.MAX_PROBES) || 30 };

  poolPrune();
  POOL.running = true;
  POOL.startedAt = Date.now();
  const cycleId = `${POOL.startedAt.toString(36)}-${Math.random().toString(36).slice(2,7)}`;
  const onlyKeys = String(opts.match || '').split(',').map(s=>s.trim()).filter(Boolean);

  const minStreams = clamp(Number(env.MIN_STREAMS) || MIN_STREAMS_PER_MATCH, 1, 5);
  const maxStreams = clamp(Number(env.MAX_STREAMS) || MAX_STREAMS_PER_MATCH, minStreams, 8);
  const maxMatches = clamp(Number(env.MAX_MATCHES) || MAX_MATCHES_PER_RUN, 1, 20);

  let discovered = (await discoverMatches(budget, deadline))
    .filter(m => opts.force || !staleMatch(m))
    .filter(m => !cfg.liveOnly || m.live);

  if(onlyKeys.length){
    const have = new Set(discovered.map(m=>matchKey(m.title, m.url)));
    for(const k of onlyKeys){
      if(have.has(k)) continue;
      const rec = POOL.matches.get(k);
      if(!rec) continue;
      const m = {
        url: rec.streams[0]?.referer || '', title: rec.title, teamA: rec.teamA, teamB: rec.teamB,
        teams: [rec.teamA, rec.teamB].filter(Boolean), league: rec.league, live: rec.live,
        kickoff: rec.kickoff ? Date.parse(rec.kickoff) : 0, source: rec.source, region: rec.region,
        referer: rec.streams[0]?.referer || '', mirrorPages: [], links: new Map(), verified: [], pageHits: 0, tokens: [],
      };
      m.tokens = matchTokens(m);
      if(m.url) discovered.push(m);
    }
    discovered = discovered.filter(m=>onlyKeys.includes(matchKey(m.title, m.url)));
  }

  discovered.sort((a,b)=>rankMatch(a) - rankMatch(b));
  discovered = discovered.slice(0, maxMatches);

  if(!discovered.length){
    POOL.running = false;
    POOL.lastRun = Date.now();
    return { matches:0, live:0, full:0, short:[], alive:0, ingest:0, body:'no fixtures found', source:'none', cycleId };
  }

  for(const m of discovered){
    await harvestMatch(m, budget, deadline, PROBE_RESERVE + FILL_RESERVE);
    await verifyMatch(m, budget, deadline, maxStreams, probeCounter);
  }

  for(let round = 0; round < 2; round++){
    const short = discovered.filter(m => m.live && m.verified.length < minStreams);
    if(!short.length) break;
    if(budget.remaining() <= PROBE_RESERVE) break;
    for(const m of short){
      if(budget.remaining() <= PROBE_RESERVE || Date.now() > deadline) break;
      await topUpMatch(m, budget, deadline);
      await verifyMatch(m, budget, deadline, maxStreams, probeCounter);
    }
  }

  const live = discovered.filter(m=>m.live).length;
  const filled = discovered.filter(m=>m.verified.length >= minStreams).length;
  const short = discovered.filter(m=>m.live && m.verified.length < minStreams)
    .map(m=>`${m.title}(${m.verified.length})`);

  const entries = [];
  for(const m of discovered){
    for(const v of m.verified){
      if(entries.length >= (Number(env.MAX_ENTRIES) || MAX_RESULTS)) break;
      entries.push(buildEntry(m, v));
    }
  }

  const published = discovered.map(poolUpsert).filter(Boolean);
  POOL.rev++;
  POOL.running = false;
  POOL.lastRun = Date.now();
  POOL.cycle = { id: cycleId, startedAt: POOL.startedAt, finishedAt: POOL.lastRun, matches: discovered.length, live, full: filled, alive: entries.length };

  const notified = await notifyRender(env, published);
  const source = [...new Set(discovered.map(m=>m.source))].join('+');

  if(!entries.length) return { matches:discovered.length, live, full:filled, short, alive:0, ingest:0, body:'no verified match streams', source, cycleId, notified };

  try{
    // QStash durably queues the authenticated ingest payload and retries delivery
    // if Render is unavailable. Without its token, retain direct ingest.
    const queued = await enqueueRenderIngest(env, entries);
    const res = queued || await fetch(env.RENDER_INGEST_URL, {
      method:'POST',
      headers:{ 'Content-Type':'application/json', 'x-worker-secret': env.WORKER_SECRET || '' },
      body: JSON.stringify({ entries }),
      signal: AbortSignal.timeout(15000),
    });
    const body = await res.text();
    let parsed = null;
    try{ parsed = JSON.parse(body); }catch{}
    if(res.ok && parsed && !queued){ MEMORY.lastIngest = Date.now(); MEMORY.lastAdded = Number(parsed.added) || 0; }
    return { matches:discovered.length, live, full:filled, short, alive:entries.length, ingest:queued && res.ok ? 202 : res.status, body:queued && res.ok ? `queued for Render delivery: ${body}` : body, source, cycleId, notified };
  }catch(e){
    return { matches:discovered.length, live, full:filled, short, alive:entries.length, ingest:0, body:`ingest failed: ${e && e.message}`, source, cycleId, notified };
  }
}

function summary(r){
  let s = `cycle=${r.cycleId || '-'} matches=${r.matches} live=${r.live} full=${r.full}/${r.matches} alive=${r.alive} ingest=${r.ingest} ${r.body} src=${r.source || 'none'}`;
  if(r.notified) s += ' notified=1';
  if(r.short && r.short.length) s += ` short=${r.short.join(',')}`;
  return s;
}

export default {
  async scheduled(event, env, ctx){
    ctx.waitUntil((async()=>{
      try{ console.log('[MATCHSCOUT] ' + summary(await runCycle(env))); }
      catch(e){ POOL.running = false; console.error('[MATCHSCOUT] cycle failed:', e && e.stack || e); }
    })());
  },

  async fetch(request, env){
    const url = new URL(request.url);
    if(request.method === 'OPTIONS') return new Response(null, { status:204, headers: corsHeaders(env) });

    if(url.pathname === '/api/health'){
      return json(env, { ok:true, rev:POOL.rev, matches:POOL.matches.size, running:POOL.running, lastRun:POOL.lastRun });
    }

    const isRead = url.pathname.startsWith('/api/');
    const isLegacyRun = url.pathname === '/run';
    if(!isRead && !isLegacyRun) return json(env, { ok:false, error:'not found' }, 404);
    if(!apiAuthorized(request, env)) return json(env, { ok:false, error:'unauthorized' }, 401);

    if(url.pathname === '/api/run' || isLegacyRun){
      if(POOL.running){
        return isLegacyRun
          ? new Response('busy', { status:409, headers:{ 'Content-Type':'text/plain' } })
          : json(env, { ok:false, error:'cycle already running' }, 409);
      }
      const mode = url.searchParams.get('mode') || 'football';
      const opts = { force: url.searchParams.get('force') === '1', match: url.searchParams.get('match') || '' };
      try{
        const r = await runCycle(env, mode, opts);
        if(isLegacyRun) return new Response(summary(r), { headers:{ 'Content-Type':'text/plain' } });
        return json(env, { ok:true, cycle:r });
      }catch(e){
        POOL.running = false;
        if(isLegacyRun) return new Response(`error: ${e && e.message}`, { status:500, headers:{ 'Content-Type':'text/plain' } });
        return json(env, { ok:false, error:e && e.message }, 500);
      }
    }

    if(url.pathname === '/api/status'){
      return json(env, {
        ok:true, rev:POOL.rev, running:POOL.running,
        pool: { matches:POOL.matches.size, live:[...POOL.matches.values()].filter(m=>m.live).length },
        lastRun: POOL.lastRun,
        cycle: POOL.cycle,
        sources: [...MEMORY.siteScore.entries()].map(([name,score])=>({ name, score, dead: (MEMORY.siteDead.get(name) || 0) > Date.now() })),
        budget: { limit: TOTAL_SUBREQUEST_LIMIT, probeReserve: PROBE_RESERVE, fillReserve: FILL_RESERVE },
      });
    }

    const one = /^\/api\/matches\/(.+)$/.exec(url.pathname);
    if(one){
      const key = decodeURIComponent(one[1]);
      const m = POOL.matches.get(key);
      if(!m) return json(env, { ok:false, error:'unknown match' }, 404);
      return json(env, { ok:true, match: publicMatch(m, url.origin) });
    }

    if(url.pathname === '/api/matches'){
      const list = poolSelect({
        live: url.searchParams.get('live') === '1',
        league: url.searchParams.get('league') || '',
        q: url.searchParams.get('q') || '',
      });
      const etag = `W/"${POOL.rev}-${list.length}"`;
      if(request.headers.get('if-none-match') === etag){
        return new Response(null, { status:304, headers:{ ETag:etag, ...corsHeaders(env) } });
      }
      const limit = clamp(Number(url.searchParams.get('limit')) || 50, 1, 200);
      const offset = clamp(Number(url.searchParams.get('offset')) || 0, 0, 5000);
      const page = list.slice(offset, offset + limit);
      return json(env, {
        ok:true, rev:POOL.rev, count:list.length, offset,
        nextOffset: offset + page.length < list.length ? offset + page.length : null,
        matches: page.map(m=>publicMatch(m, url.origin)),
      }, 200, { ETag:etag });
    }

    const stream = /^\/api\/stream\/(.+)$/.exec(url.pathname);
    if(stream){
      const m = POOL.matches.get(decodeURIComponent(stream[1]));
      const idx = clamp(Number(url.searchParams.get('i')) || 0, 0, 9);
      const s = m && m.streams[idx];
      if(!s) return json(env, { ok:false, error:'no such stream' }, 404);
      return new Response(null, { status:302, headers:{ Location:s.url, 'Cache-Control':'no-store', ...corsHeaders(env) } });
    }

    return json(env, { ok:false, error:'not found' }, 404);
  },
};

export {
  runCycle, discoverMatches, harvestMatch, verifyMatch, topUpMatch, describeMatch,
  extractForMatch, crackScripts, crackCryptoJS, unwrapLink, toAbs, probe, resolveStream,
  matchKey, matchTokens, matchHits, rankMatch, staleMatch, routeVariants, parseMatchAnchors,
  isLive, kickoffFrom, MATCH_SOURCES, MODES, MIN_STREAMS_PER_MATCH, MAX_STREAMS_PER_MATCH,
  newCycleBudget, md5, aesCbcDecrypt, aesEcbDecrypt, pkcs7Unpad, hexDecode, hexToBytes, bytesToHex,
  splitArgs, parseCryptoJSUri, sniffSegmentWrap, hasTsSync, encodeGoatBody, parseEmbedSlot,
  goatFetch, goatUnlock, DL_PLAYER_ROUTES, DL_EXTRA_FAMILIES, PPV_CATEGORY_ANCHORS, unpackPacker, xorBrute, rc4,
  POOL, poolSelect, publicMatch,
};
