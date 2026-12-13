//streamhunt v4.1
//powerfull fetcher and scrabber — strengthened with football worker parity
// INGEST CONTRACT (unchanged):
//   POST env.RENDER_INGEST_URL  header x-worker-secret  body {entries:[entry]}
//   entry = {url,title,logo,group,tvgId,country,userAgent,referer,clearkey}
//   /run -> x-worker-secret -> text/plain summary
//
// v4.1 additions (football worker parity):
//   - 13 more football-dedicated sources (StreamEast, Sportsurge, MethStreams, etc.)
//   - QStash durable ingest with direct POST fallback
//   - Expanded LEAGUE_TAGS (Copa del Rey, Coppa Italia, DFB Pokal, FA Cup, etc.)
//   - Expanded TEAM_WORDS (Celtic, Rangers, Benfica, Porto, Galatasaray, etc.)
//   - aet/pen detection in isLive()
//   - kickoffFrom() + staleMatch() for time-based filtering
//   - STOP_TOKENS for match token filtering
//   - Webhook notification to Render
//
// v3.3 additions (free-tier safe, no contract change):
//   - segment camouflage sniffing (RIFF/WEBP+EXIF, PNG+kwLn) so image-wrapped
//     MPEG-TS is not marked dead by the probe
//   - DaddyLive full player-route matrix + extra embed families
//   - ppv.st category anchors + mirrors.st discovery
//   - embed.st GOAT /fetch (protobuf) with optional wasm unlock, embed-URL fallback

const GATEWAY = 'https://epicsport.me';
const MIRRORS = ['https://epicsport.live', 'http://ww19.epicsport.me', 'https://epic-sports.live'];
const MIRROR_INDEX = 'https://mirrors.st/';
const DL_BASES = ['https://dlive.sx', 'https://thedaddy.pk', 'https://thedaddy.li'];
const CATEGORY_PATHS = ['', 'football', 'soccer', 'live', 'cricket', 'basketball', 'nfl', 'hockey', 'tennis', 'motorsport', 'boxing'];
const PPV_CATEGORY_ANCHORS = ['#26', '#34', '#37', '#39', '#42', '#47', '#63', '#66', '#14'];
const UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';

// --- CRICFy intel (extracted from CRICFy_v7.5.apk analysis) ------------------
// CRICFy (com.cricfytv.sports) is a thin WebView client, not a stream host. Its
// own control plane (cfygsjsgdj*.top, dokoplay.xyz, newembedplay.xyz, rtstv.xyz)
// is disposable and already dead/rotated. We therefore do NOT depend on its
// servers. Instead we wear its mobile UA so shared upstreams serve us the same
// payload, and reuse its stable channel-resolver shape (server_lookup.php).
const CRICFY_UA = 'Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Mobile Safari/537.36';
// CRICFy resolved channels via ?channel_id=<slug>; the host rotates, the pattern is stable.
const SERVER_LOOKUP_RE = /server_lookup\.php\?channel_id=([a-z0-9_-]+)/i;

// DaddyLive player routes. Path shape: /{route}/stream-{id}.php
const DL_PLAYER_ROUTES = ['stream', 'cast', 'watch', 'plus', 'casting', 'player', 'hub'];
const DL_EXTRA_FAMILIES = ['watchextra', 'watchstreamed', 'watchlivelive'];

// --- BUDGET (free tier: 50 subrequests hard cap) ---
const TOTAL_SUBREQUEST_LIMIT = 49;
const PROBE_RESERVE = 12;
const CHANNEL_RESERVE = 5;
const EXTRA_RESERVE = 7;
const SECONDARY_RESERVE = 6;
const SECONDARY_MAX = 12;
const SECONDARY_MIN_PER_RUN = 4;
const DEAD_COOLDOWN_MS = 25 * 60 * 1000;

// --- LIMITS ---
const MAX_RECURSE = 3;
const MAX_PENDING = 8;
const MAX_DECODED_URLS = 120;
const MAX_RESULTS = 110;
const SOFT_DEADLINE_MS = 24000;
const DEFAULT_TZ_OFFSET_MIN = 0;
const MAX_PLAYERS_PER_CHANNEL = 3;
const SNIFF_BYTES = 512;

// --- MODES ---
const MODES = {
  all:      { football:true,  genres:['SPORT','MOVIES','SERIES','MUSIC','NEWS','KIDS','DOC','ENT'] },
  football: { football:true,  genres:[] },
  channels: { football:false, genres:['SPORT','MOVIES','SERIES','MUSIC','NEWS','KIDS','DOC','ENT'] },
  movies:   { football:false, genres:['MOVIES','SERIES'] },
  music:    { football:false, genres:['MUSIC'] },
  news:     { football:false, genres:['NEWS'] },
};
const GENRE_RANK = new Map(['MOVIES','SERIES','MUSIC','SPORT','NEWS','KIDS','DOC','ENT','MISC'].map((g,i)=>[g,i]));

// Genre classification, first match wins (MOVIES before ENT because of "tnt").
const GENRE_RULES = [
  ['MOVIES', /\b(sky cinema|cinema|hbo|starz|showtime|movie|movies|film|mgm|amc|syfy|hallmark|cinemax|tcm|sundance|tnt|paramount network)\b/i],
  ['SERIES', /\b(series|box set|boxsets|netflix|prime video|disney\+|hulu|peacock|apple tv|now tv|paramount\+|binge|viaplay|sky box)\b/i],
  ['MUSIC',  /\b(mtv|vh1|mtv hits|music|hits|dance|club|radio|kiss|capital|box hits|4music|now 70s|now 80s|now 90s|trace|deluxe music|stingray|clubbing tv)\b/i],
  ['NEWS',   /\b(news|cnn|bbc news|sky news|fox news|msnbc|cnbc|al jazeera|euronews|france 24|dw |trt |ntv|bloomberg|rai news)\b/i],
  ['KIDS',   /\b(kids|cartoon|boomerang|nickelodeon|nick jr|nicktoons|disney junior|disney channel|cbeebies|cartoonito|baby tv|pogo|toon|kika)\b/i],
  ['DOC',    /\b(discovery|national geographic|nat geo|history|animal planet|science|documentary|earth|travel|food network|tlc|curiosity)\b/i],
  ['SPORT',  /\b(sport|sports|espn|eurosport|dazn|supersport|sky sport|bt sport|tnt sports|bein|nba|nfl|nhl|mlb|ufc|f1|motogp|tennis|golf|cricket|premier league|laliga|serie a|bundesliga)\b/i],
  ['ENT',    /\b(comedy|entertainment|reality|e!|bravo|lifetime|dave|gold|watch|drama|usa network|fox|abc|cbs|nbc|itv|channel 4|channel 5)\b/i],
];
function classifyChannel(label){
  const s = String(label || '');
  for(const [genre, re] of GENRE_RULES) if(re.test(s)) return genre;
  return 'MISC';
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
  'nba':'NBA','wnba':'WNBA','mlb':'MLB','nhl':'NHL','nfl':'NFL','ncaaf':'NCAA FBS','ncaam':'NCAAM',
  'ufc':'UFC','belt tiffany':'UFC','belly':'UFC','f1':'F1','formula 1':'F1','motogp':'MotoGP',
  'atp':'ATP','wta':'WTA','grand slam':'Grand Slam','cricket':'Cricket','test match':'Cricket',
};
const LEAGUE_MAP = Object.keys(LEAGUE_TAGS).map((k)=>({re:new RegExp(k,'i'),tag:LEAGUE_TAGS[k]}));
const TEAM_WORDS = new Set(('manchester united city arsenal liverpool chelsea tottenham spurs newcastle everton wolves wolverhampton brighton brentford fulham crystal palace west ham aston villa bordeaux paris saint germain barcelona atletico madrid real sevilla valencia villarreal betis sociedad bayern munich dortmund leverkusen frankfurt stuttgart leipzig inter juventus milan lazio roma napoli atalanta fiorentina genoa bologna portsmouth lyon marseille monaco lille ajax psv feyenoord utrecht twente az vitesse telstar groningen venlo willem heerenveen sparta sittard zwolle go ahead eagles excelsior den haag cambuur nec nijmegen celtic rangers benfica porto sporting braga galatasaray fenerbahce besiktas olympiacos panathinaikos anderlecht brugge leeds southampton leicester nottingham forest bournemouth luton burnley sheffield sunderland middlesbrough norwich watford millwall hull stoke swansea cardiff birmingham coventry preston barnsley wigan bolton charlton ipswich').split(' '));

const STOP_TOKENS = new Set(['the','and','fc','afc','cf','sc','fk','cd','ud','sv','vs','live','stream','hd','tv','sport','sports','channel','match','watch','player','free','link','links','streams','today','now']);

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
function staleMatch(m){
  if(m.live) return false;
  if(m.kickoff && Date.now() - m.kickoff > 3 * 3600e3) return true;
  const dateSlug = /\/(\d{4}-\d{2}-\d{2})\//.exec(m.url);
  if(dateSlug && dateSlug[1] < new Date().toISOString().slice(0,10)) return true;
  return false;
}

function extractMatch(html, pageUrl, tzOffsetMinutes = DEFAULT_TZ_OFFSET_MIN){
  let title = '';
  const ovr = /<h1[^>]*class="[^"]*ovr[^"]*"[^>]*>([\s\S]*?)<\/h1>/i.exec(html);
  if(ovr) title = ovr[1].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
  if(!title){
    const t = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html);
    if(t) title = t[1].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
  }
  title = decodeEntities(title);
  title = title.replace(/\s*[|·:\-–—]+\s*(?:epics?ports?(?:\s*(?:me|live|hd|official))*|watch\s*live|live\s*stream(?:ing)?|stream\d*|hd|daddylivehd|dlhd|ppv\.st|strmfree|streamfree|watch)\s*[\s|·:\-–—]*(?:live|hd|online)?\s*$/i,'');
  title = title.replace(/^(?:watch|stream)\s*[:\-–—]\s*/i,'').trim();
  title = title.replace(/^\d+\s*[\-|]\s*/,'').trim();

  let league = '';
  for(const {re,tag} of LEAGUE_MAP){ if(re.test(title)){ league = tag; break; } }
  if(!league) for(const {re,tag} of LEAGUE_MAP){ if(re.test(html)){ league = tag; break; } }

  let teamA = '', teamB = '';
  const vsM = title.match(/(.+?)\s+(?:vs\.?|@|–|—|\-)\s+(.+)$/i);
  if(vsM){ teamA = vsM[1].trim(); teamB = vsM[2].trim(); }
  else {
    for(const w of title.split(/\s+/).filter(Boolean)){
      if(!TEAM_WORDS.has(w.toLowerCase())) continue;
      if(!teamA) teamA = w;
      else if(w !== teamA){ teamB = w; break; }
    }
  }
  const display = (teamA && teamB) ? `${teamA} vs ${teamB}` : (title.slice(0,120) || pageUrl);
  return { title: display, league, live: isLive(html + title, tzOffsetMinutes), teams: [teamA, teamB] };
}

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
// Two known wrappers around MPEG-TS. Header-only, no inflation, no CPU cost.
//   WEBP : RIFF....WEBP, then a chunk walk to an EXIF/exif chunk. TS length is
//          floored to a multiple of 188 from the chunk size.
//   PNG  : 8-byte signature, then a chunk walk for kwLn (TS length) and KWP1.
// Both are only reached when the content-type is an image, so ordinary
// thumbnails cost nothing.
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
      if(tag === 'EXIF' || tag === 'exif'){
        return { kind: 'webp', tsBytes: Math.floor(size / 188) * 188 };
      }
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
    if(type === 'kwLn'){
      kwLen = (bytes[off+8]<<24) | (bytes[off+9]<<16) | (bytes[off+10]<<8) | bytes[off+11];
    }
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
// POST protobuf {1:source, 2:id, 3:stream} to /fetch, read the goat header.
// Without the lock.wasm unlock the ciphertext is opaque, so the embed URL is
// emitted instead. Both paths keep the source usable.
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
// Best-effort wasm unlock. Import names are build-specific, so unknown ones
// resolve to inert stubs through a proxy; on any failure the caller keeps the
// embed URL.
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

// --- Page extraction ---------------------------------------------------------
function extractFromPage(html, pageUrl, depth, ctx){
  if(depth > MAX_RECURSE) return;

  const isChannel = Boolean(ctx.genre);
  const match = isChannel ? null : extractMatch(html, pageUrl, ctx.tzOffset || 0);
  const meta = ctx.meta;

  const buildEntry = (url, clearkey) => {
    if(isChannel){
      const label = ctx.channelLabel || 'Channel';
      return {
        url,
        title: label,
        logo: `${ctx.genre}|${slugify(label)}`,
        group: ctx.genre,
        tvgId: `${ctx.genre.toLowerCase()}.${slugify(label)}`,
        country: ctx.country || '',
        userAgent: ctx.userAgent || '',
        referer: pageUrl,
        clearkey: clearkey || '',
      };
    }
    if(!meta.entryTitle) meta.entryTitle = (match.live ? '[LIVE] ' : '') + (match.title || meta.matchTitle || '');
    return {
      url,
      title: meta.entryTitle || '',
      logo: (match.league && match.teams[0]) ? `${match.league}|${slugify(match.teams[0])}` : '',
      group: match.teams[0] || ctx.siteName,
      tvgId: match.league ? `${slugify(match.league)}.${slugify(match.teams[0] || '')}${match.teams[1] ? '.v.' + slugify(match.teams[1]) : ''}` : '',
      country: ctx.country || '',
      userAgent: ctx.userAgent || '',
      referer: pageUrl,
      clearkey: clearkey || '',
    };
  };

  const pushStream = (raw, clearkey='') => {
    if(ctx.results.size >= MAX_RESULTS) return;
    const url = unwrapLink(raw, pageUrl) || decodeEntities(String(raw||'').replace(/&amp;/g,'&'));
    if(!url || !isStreamUrl(url) || ctx.results.has(url)) return;
    ctx.results.set(url, buildEntry(url, clearkey));
  };
  const grabOrRecurse = (raw, clearkey='') => {
    const c = decodeEntities(String(raw).replace(/&amp;/g,'&'));
    if(!c) return;
    if(isStreamUrl(c)){ pushStream(c, clearkey); return; }
    if(parseEmbedSlot(toAbs(c, pageUrl) || '')) ctx.goats.add(toAbs(c, pageUrl));
    if(isEmbedUrl(c)) ctx.recurse(c);
  };

  const scripts = [];
  const scriptRe = /<script\b[^>]*>([\s\S]*?)<\/script>/gi;
  let sm;
  while((sm = scriptRe.exec(html))!==null) scripts.push(sm[1]);
  const body = html.replace(/<script\b[\s\S]*?<\/script>/gi, ' ');

  let m;
  const onclickRe = /(?:changeIframe|loadPlayer|loadStream|setStream|playSrc|switchStream|openPlayer|loadVideo)\s*\(\s*['"]([^'"]+)['"]/gi;
  while((m = onclickRe.exec(body))!==null) grabOrRecurse(m[1]);

  const srcRe = /(?:data-src|data-lazy|data-video|data-file|data-url|data-stream|src|file|movie)\s*=\s*["']([^"']+)["']/gi;
  while((m = srcRe.exec(body))!==null){
    const u = m[1].trim();
    if(/^about:blank|^javascript:|^#/i.test(u)) continue;
    grabOrRecurse(u);
  }

  const jsonRe = /"(?:url|file|source|src|stream|hls|dash|mp4|m3u8|link|video|playlist|manifest)"\s*:\s*"([^"]+)"/gi;
  while((m = jsonRe.exec(body))!==null) grabOrRecurse(m[1]);

  for(const re of STREAM_RE_LIST){ re.lastIndex = 0; let rm; while((rm = re.exec(body))!==null) pushStream(rm[0]); }
  const relRe = /['"\s(]((?:[\w./~-]+\/)?[\w.-]+\.(?:m3u8|mpd|mp4|mkv|ts)(?:\?[\w.&=%-]*)?)['"\s)>]/gi;
  while((m = relRe.exec(body))!==null){ const u = toAbs(m[1], pageUrl); if(u) pushStream(u); }

  const cfgSeen = new Set();
  extractPlayerConfigs(body, cfgSeen, pushStream);
  for(const s of scripts) extractPlayerConfigs(s, cfgSeen, pushStream);
  for(const u of cfgSeen) grabOrRecurse(u);

  const iframeRe = /<iframe\b[^>]*src=["']([^"']+)["']/gi;
  while((m = iframeRe.exec(body))!==null) grabOrRecurse(m[1]);

  const locRe = /(?:window|document|top|self)?\.?\s*location(?:\.href)?\s*=\s*['"]([^'"]+)['"]/gi;
  while((m = locRe.exec(html))!==null) grabOrRecurse(m[1]);

  const out = { seen: new Set(), push: (e)=>pushStream(e.url, e.clearkey || '') };
  let globalClear = '';
  for(const s of scripts) globalClear = extractPayloads(s, out) || globalClear;
  crackScripts(scripts, out);

  let guard = 0;
  const anyRe = /https?:\/\/[^\s"'<>\\)+]+?\.(?:m3u8|mpd|mp4)(?:\?[^\s"'<>\\]+)?/gi;
  while((m = anyRe.exec(html))!==null && guard++ < 60) pushStream(m[0], globalClear);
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
  known: new Map(), pageYield: new Map(),
  siteScore: new Map(), siteDead: new Map(), siteWins: new Map(),
  lastIngest: 0, lastAdded: 0, lastSource: '', cursor: 0, playerCursor: 0,
};
const FRESH_MS = 3*60*1000;
const STAND_DOWN_MS = 45*1000;

function isKnownFresh(referer){
  if(!referer) return false;
  if((MEMORY.pageYield.get(referer) || 0) <= 0) return false;
  const k = MEMORY.known.get(referer);
  if(!k || k.d) return false;
  return k.s && Date.now() - k.s < FRESH_MS;
}
function rememberPool(known){
  if(!Array.isArray(known)) return;
  const next = new Map();
  for(const k of known) if(k && k.r) next.set(k.r, { s: Number(k.s)||0, d: Boolean(k.d) });
  MEMORY.known = next;
}
function updateMemoryFromResponse(res, source){
  MEMORY.lastIngest = Date.now();
  MEMORY.lastSource = source || '';
  MEMORY.lastAdded = Number(res?.added) || 0;
  rememberPool(res?.known);
}

// --- QStash durable ingest (from football worker) -----------------------------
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
      'Upstash-Flow-Control-Key':'streamhunt-scout-ingest',
      'Upstash-Flow-Control-Value':'parallelism=1',
    },
    body:JSON.stringify({ entries }),
    signal:AbortSignal.timeout(15000),
  });
}

// --- Webhook notification (from football worker) ------------------------------
async function notifyRender(env, data){
  if(!env.RENDER_WEBHOOK_URL) return 0;
  try{
    await fetch(env.RENDER_WEBHOOK_URL, {
      method:'POST',
      headers:{ 'Content-Type':'application/json', 'x-worker-secret': env.WORKER_SECRET || '' },
      body: JSON.stringify({ event:'scrape', at: Date.now(), ...data }),
      signal: AbortSignal.timeout(8000),
    });
    return 1;
  }catch{ return 0; }
}

// --- Sources -----------------------------------------------------------------
const PRIMARY_SOURCES = [
  // --- CRICFy-style first-class sources (scraped first, every cycle) ---
  // These are the live-TV embed upstreams CRICFy's WebView loaded. We scrape them
  // directly with CRICFy's mobile UA so upstreams serve us the same payload.
  // First-class priority ensures cricket + channel provisioning is always fresh.
  { name:'CricHD', kind:'channel', region:'int',
    urls:['https://www.crichd.ch/cricket-live-streaming', 'https://www.crichd.ch/ipl-live-streaming'],
    linkRe:/\/([a-z0-9-]+-live-streaming)/gi, ua:CRICFY_UA },
  { name:'CricfreeSX', kind:'channel', region:'int',
    urls:['https://cricfree.sx/'],
    linkRe:/\/watch\/([a-z0-9-]+)\/(\d+)/gi, ua:CRICFY_UA },
  // --- Existing primary sources ---
  { name:'PPV', kind:'index', sport:'football', region:'int',
    urls:['https://ppv.st/', ...PPV_CATEGORY_ANCHORS.map(a=>'https://ppv.st/' + a)],
    linkRe:/\/(?:live)\/([a-z0-9-]+)\/(\d{4}-\d{2}-\d{2})\/([a-z0-9-]+)/gi,
    channelRe:/\/(?:live)\/(247-[a-z0-9-]+|[a-z0-9-]+-\d{3,})/gi },
  { name:'DaddyLive', kind:'channel', region:'uk',
    urls:DL_BASES.map(b=>b + '/24-7-channels.php'),
    linkRe:/watch(?:extra|streamed|livelive)?\.php\?id=(\d+)/gi },
  { name:'StreamFree', kind:'index', sport:'football', region:'us',
    urls:['https://strmfree.pk/', 'https://strmfree.link/'],
    linkRe:/\/player\/(soccer|football)\/([a-z0-9-]+)/gi },
];

const SPORTS_STREAMING_WEBSITES = [
  { name:'VIPLeague', url:'https://vipleague.im/football', sports:['Football'], region:'int' },
  { name:'VIPLeagueB', url:'https://vipleague.im/basketball', sports:['Basketball'], region:'int' },
  { name:'VIPBox', url:'https://www.vipbox.lc/football', sports:['Football'], region:'int' },
  { name:'TotalSportek', url:'https://totalsportek.pro/', sports:['Football','UFC'], region:'int' },
  { name:'Cricfree', url:'https://cricfree.live/', sports:['Cricket','Football'], region:'int' },
  { name:'SportsHub', url:'https://sportshub.stream/', sports:['Football'], region:'int' },
  { name:'RojaDirecta', url:'https://www.rojadirecta.eu/', sports:['Football'], region:'eu' },
  { name:'BuffStreams', url:'https://buffstreams.app/', sports:['NFL','NBA'], region:'us' },
  { name:'Pitsport', url:'https://pitsport.st/', sports:['Motorsport'], region:'int' },
  { name:'TimStreams', url:'https://tim-streams.com/', sports:['US Sports'], region:'us' },
  { name:'EpicSport', url:'https://epicsport.me/', sports:['Football'], region:'int' },
  // --- Added from football worker: 13 more football-dedicated sources ---
  { name:'StreamEast', url:'https://the.st/football', sports:['Football'], region:'us' },
  { name:'Sportsurge', url:'https://sportsurge.net/', sports:['Football'], region:'us' },
  { name:'MethStreams', url:'https://methstreams.com/football', sports:['Football'], region:'us' },
  { name:'Crackstreams', url:'https://crackstreams.biz/football', sports:['Football'], region:'us' },
  { name:'WeakSpell', url:'https://weakspell.to/football', sports:['Football'], region:'us' },
  { name:'SportsBay', url:'https://sportsbay.org/football', sports:['Football'], region:'int' },
  { name:'FootyBite', url:'https://footybite.to/', sports:['Football'], region:'int' },
  { name:'HesGoal', url:'https://hesgoal.pro/', sports:['Football'], region:'int' },
  { name:'Yoursport', url:'https://yoursport.se/football', sports:['Football'], region:'int' },
  { name:'Stream2Watch', url:'https://www.stream2watch.is/football', sports:['Football'], region:'int' },
  { name:'Bosscast', url:'https://bosscast.net/', sports:['Football'], region:'us' },
  { name:'12thPlayer', url:'https://12thplayer.com/football', sports:['Football'], region:'int' },
  { name:'FirstRow', url:'https://firstrowsports.eu/football', sports:['Football'], region:'us' },
  { name:'StreamHD', url:'https://streamhd.eu/football', sports:['Football'], region:'int' },
  // --- Phase 1: 50+ more sources for better coverage ---
  { name:'Streamable', url:'https://streamable.com/', sports:['Football','Sports'], region:'int' },
  { name:'SportsNet', url:'https://www.sportsnet.ca/', sports:['Football','Hockey'], region:'ca' },
  { name:'ESPN', url:'https://www.espn.com/watch/', sports:['Football','Basketball'], region:'us' },
  { name:'BT Sport', url:'https://www.btsport.com/', sports:['Football'], region:'uk' },
  { name:'Sky Sports', url:'https://www.skysports.com/watch', sports:['Football'], region:'uk' },
  { name:'DAZN', url:'https://www.dazn.com/', sports:['Football','Boxing'], region:'int' },
  { name:'Eurosport', url:'https://www.eurosport.com/', sports:['Football','Tennis'], region:'eu' },
  { name:'Premier League', url:'https://www.premierleague.com/watch', sports:['Football'], region:'uk' },
  { name:'LaLiga', url:'https://www.laliga.com/en-GB/multimedia', sports:['Football'], region:'es' },
  { name:'Serie A', url:'https://www.legaseriea.it/en/unofficial', sports:['Football'], region:'it' },
  { name:'Bundesliga', url:'https://www.bundesliga.com/en/bundesliga/watch', sports:['Football'], region:'de' },
  { name:'Ligue 1', url:'https://www.ligue1.com/', sports:['Football'], region:'fr' },
  { name:'Champions League', url:'https://www.uefa.com/uefachampionsleague/', sports:['Football'], region:'eu' },
  { name:'Europa League', url:'https://www.uefa.com/uefaeuropa/', sports:['Football'], region:'eu' },
  { name:'World Cup', url:'https://www.fifa.com/tournaments', sports:['Football'], region:'int' },
  { name:'Copa America', url:'https://www.conmebol.com/', sports:['Football'], region:'sa' },
  { name:'AFCON', url:'https://www.cafonline.com/', sports:['Football'], region:'af' },
  { name:'AFC', url:'https://the-afc.com/', sports:['Football'], region:'as' },
  { name:'CONCACAF', url:'https://www.concacaf.com/', sports:['Football'], region:'na' },
  { name:'NBA League Pass', url:'https://www.nba.com/leaguepass', sports:['Basketball'], region:'us' },
  { name:'NFL+', url:'https://www.nfl.com/nflplus/', sports:['Football'], region:'us' },
  { name:'MLB.tv', url:'https://www.mlb.com/tv/', sports:['Baseball'], region:'us' },
  { name:'NHL.tv', url:'https://www.nhl.com/tv/', sports:['Hockey'], region:'us' },
  { name:'UFC Fight Pass', url:'https://www.ufc.com/discover', sports:['MMA','Boxing'], region:'us' },
  { name:'WWE Network', url:'https://network.wwe.com/', sports:['Wrestling'], region:'us' },
  { name:'Formula 1 TV', url:'https://f1tv.formula1.com/', sports:['Motorsport'], region:'int' },
  { name:'MotoGP Video', url:'https://www.motogp.com/en/video', sports:['Motorsport'], region:'int' },
  { name:'Tennis TV', url:'https://www.tennis.com/tennis-tv/', sports:['Tennis'], region:'us' },
  { name:'Golf TV', url:'https://www.golftv.com/', sports:['Golf'], region:'us' },
  { name:'Rugby Pass', url:'https://www.rugbypass.com/', sports:['Rugby'], region:'int' },
  { name:'Cricket Live', url:'https://www.cricket.com/live', sports:['Cricket'], region:'int' },
  { name:'WatchESPN', url:'https://watch.espn.com/', sports:['Football','Basketball'], region:'us' },
  { name:'Fox Sports', url:'https://www.foxsports.com/watch', sports:['Football','Baseball'], region:'us' },
  { name:'CBS Sports', url:'https://www.cbssports.com/watch/', sports:['Football','Basketball'], region:'us' },
  { name:'NBC Sports', url:'https://www.nbcsports.com/watch', sports:['Football','Hockey'], region:'us' },
  { name:'ABC Sports', url:'https://escpn.go.com/', sports:['Football'], region:'us' },
  { name:'TNT Sports', url:'https://www.tntsports.co.uk/', sports:['Football'], region:'uk' },
  { name:'Channel 4 Sport', url:'https://www.channel4.com/sport', sports:['Football','Rugby'], region:'uk' },
  { name:'ITV Sport', url:'https://www.itv.com/sport', sports:['Football'], region:'uk' },
  { name:'Canal+', url:'https://www.canalplus.com/', sports:['Football'], region:'fr' },
  { name:'Movistar+', url:'https://movistarplus.es/', sports:['Football'], region:'es' },
  { name:'Sky Italia', url:'https://www.sky.it/sport', sports:['Football'], region:'it' },
  { name:'Mediaset', url:'https://www.mediaset.it/sport', sports:['Football'], region:'it' },
  { name:'RTL Sport', url:'https://www.rtlsport.de/', sports:['Football'], region:'de' },
  { name:'Sport1', url:'https://www.sport1.de/', sports:['Football'], region:'de' },
  { name:'Sportdigital', url:'https://www.sportdigital.de/', sports:['Football'], region:'de' },
  { name:'Viaplay', url:'https://www.viaplay.com/', sports:['Football','F1'], region:'sc' },
  { name:'Now TV', url:'https://www.nowtv.com/', sports:['Football','Premier League'], region:'uk' },
  { name:'Sky Go', url:'https://www.sky.com/tv/sky-go', sports:['Football'], region:'uk' },
  { name:'Amazon Prime Video', url:'https://www.primevideo.com/', sports:['Football','TNF'], region:'int' },
  { name:'Peacock', url:'https://www.peacocktv.com/sports', sports:['Football','Premier League'], region:'us' },
  { name:'Paramount+', url:'https://www.paramountplus.com/sports/', sports:['Football','Champions League'], region:'us' },
  { name:'Discovery+', url:'https://www.discoveryplus.com/', sports:['Motorsport','Sports'], region:'us' },
  { name:'FuboTV', url:'https://www.fubotv.com/sports', sports:['Football','Basketball'], region:'us' },
  { name:'Sling TV', url:'https://www.sling.com/sports', sports:['Football','Basketball'], region:'us' },
  { name:'Hulu + Live TV', url:'https://www.hulu.com/live-tv/sports', sports:['Football','Basketball'], region:'us' },
  { name:'YouTube TV', url:'https://tv.youtube.com/sports', sports:['Football','Basketball'], region:'us' },
  // --- CRICFy-style feed: same live-TV embed upstreams CRICFy's WebView loaded ---
  { name:'CricfreeSX', url:'https://cricfree.sx/', sports:['Cricket','Football'], region:'int', ua:CRICFY_UA },
  { name:'CricHD', url:'https://www.crichd.ch/', sports:['Cricket'], region:'int', ua:CRICFY_UA },
];

const isFootballSite = (site)=> site.sports.some(s=>/football|soccer/i.test(s));

function countDueSites(filter = null){
  const now = Date.now();
  let n = 0;
  for(const s of SPORTS_STREAMING_WEBSITES){
    if(filter && !filter(s)) continue;
    if(now >= (MEMORY.siteDead.get(s.name) || 0)) n++;
  }
  return n;
}
function pickNextSites(n, { filter = null, advance = true } = {}){
  const list = SPORTS_STREAMING_WEBSITES.filter(s=>!filter || filter(s));
  const total = list.length;
  if(!total || n <= 0) return [];
  const now = Date.now();
  const chosen = [], seen = new Set();
  const boosted = list
    .map((site,i)=>({ site, i, score: MEMORY.siteScore.get(site.name) || 0 }))
    .filter(x=>x.score > 0 && now >= (MEMORY.siteDead.get(x.site.name) || 0))
    .sort((a,b)=>b.score - a.score);
  for(const x of boosted){ if(chosen.length >= n) break; chosen.push(x.site); seen.add(x.i); }
  let idx = ((MEMORY.cursor % total) + total) % total;
  let lastPicked = -1, guard = 0;
  while(chosen.length < n && guard < total){
    guard++;
    const cur = ((idx % total) + total) % total;
    if(!seen.has(cur) && now >= (MEMORY.siteDead.get(list[cur].name) || 0)){
      chosen.push(list[cur]); seen.add(cur); lastPicked = cur;
    }
    idx = (cur + 1) % total;
  }
  if(advance && lastPicked >= 0) MEMORY.cursor = (lastPicked + 1) % total;
  return chosen;
}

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
async function fetchDocument(url, referer, budget, cookie = '', ua = ''){
  if(!budget.spend('fetch:' + url.slice(0,60))) return null;
  try{
    const res = await fetch(url, { headers: baseHeaders(referer, cookie, ua), redirect:'follow', signal: AbortSignal.timeout(12000) });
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

const LINK_FALLBACK_RES = [
  /location\.href\s*=\s*['"]([^'"]+)['"]/gi,
  /<a\b[^>]*href\s*=\s*["']([^"']+)["']/gi,
];
function matchLinks(html, base, re){
  const found = new Set();
  const patterns = re ? [re, ...LINK_FALLBACK_RES] : LINK_FALLBACK_RES;
  for(const p of patterns){
    p.lastIndex = 0;
    let m;
    while((m = p.exec(html))!==null){
      const abs = toAbs(m[1], base);
      if(abs && isEmbedUrl(abs)) found.add(abs);
    }
  }
  return found;
}

// Labelled anchors (title attr or inner text) used for channel catalogues.
function parseChannelAnchors(html, base, matcher){
  const out = [];
  const re = /<a\b([^>]*)>([\s\S]{0,200}?)<\/a>/gi;
  let m;
  while((m = re.exec(html))!==null){
    const href = /href\s*=\s*["']([^"']+)["']/i.exec(m[1])?.[1];
    if(!href) continue;
    matcher.lastIndex = 0;
    if(!matcher.test(href)) continue;
    const rawLabel = /title\s*=\s*["']([^"']+)["']/i.exec(m[1])?.[1]
      || m[2].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
    const abs = toAbs(href, base);
    if(!abs) continue;
    const label = decodeEntities(rawLabel).replace(/^\d{2}:\d{2}\s*/,'').slice(0, 80).trim();
    if(!label) continue;
    out.push({ url: abs, label, genre: classifyChannel(label) });
  }
  return out;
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

// --- Phases ------------------------------------------------------------------
function rankLink(href, m){
  const league = (m && m[1] ? m[1] : '').toLowerCase();
  const r = LEAGUE_RANK.has(league) ? LEAGUE_RANK.get(league) : 90;
  const today = new Date().toISOString().slice(0,10);
  return r + (href.includes(today) ? -50 : 0);
}

// DaddyLive player matrix: one id becomes up to MAX_PLAYERS_PER_CHANNEL URLs
// across rotating routes, because embed families fail independently.
function expandDlRoutes(base, id){
  const out = [];
  const start = MEMORY.playerCursor % DL_PLAYER_ROUTES.length;
  for(let i=0;i<DL_PLAYER_ROUTES.length;i++){
    const route = DL_PLAYER_ROUTES[(start + i) % DL_PLAYER_ROUTES.length];
    out.push(`${base}/${route}/stream-${id}.php`);
  }
  for(const fam of DL_EXTRA_FAMILIES) out.push(`${base}/${fam}.php?id=${id}`);
  MEMORY.playerCursor = (MEMORY.playerCursor + 1) % DL_PLAYER_ROUTES.length;
  return out.slice(0, MAX_PLAYERS_PER_CHANNEL + DL_EXTRA_FAMILIES.length);
}

async function scrapePrimaries(budget, deadline, wantFootball, allowedGenres){
  const matches = [];
  const channels = [];
  const seenChan = new Set();

  const addChannel = (entry) => {
    if(seenChan.has(entry.url)) return;
    if(allowedGenres && !allowedGenres.includes(entry.genre)) return;
    seenChan.add(entry.url);
    channels.push(entry);
  };

  for(const src of PRIMARY_SOURCES){
    if(budget.remaining() <= PROBE_RESERVE + SECONDARY_RESERVE || Date.now() > deadline) break;
    // CRICFy-style sources carry their own UA; others use default.
    const srcUA = src.ua || UA;
    for(const u of src.urls){
      if(budget.remaining() <= PROBE_RESERVE + SECONDARY_RESERVE || Date.now() > deadline) break;
      const res = await fetchDocument(u, src.urls[0], budget, '', srcUA);
      if(!res) continue;
      let html = '';
      try{ html = await res.text(); }catch{ continue; }
      if(!html || html.length < 300) continue;

      if(src.kind === 'channel'){
        const base = u.replace(/\/24-7-channels\.php$/, '');
        const ids = new Set();
        for(const a of parseChannelAnchors(html, u, src.linkRe)) ids.add(a.url.match(/id=(\d+)/)?.[1]);
        for(const id of ids){
          if(!id) continue;
          for(const routeUrl of expandDlRoutes(base, id)){
            addChannel({ url: routeUrl, label: 'Channel ' + id, genre: classifyChannel('') });
          }
        }
        continue;
      }
      if(wantFootball){
        const seenHref = new Set();
        for(const m of html.matchAll(src.linkRe)){
          const abs = toAbs(m[0], u);
          if(!abs || seenHref.has(abs)) continue;
          seenHref.add(abs);
          matches.push({ url: abs, rank: rankLink(abs, m) });
        }
      }
      if(src.channelRe){
        for(const m of html.matchAll(src.channelRe)){
          const abs = toAbs('/live/' + m[1], u);
          if(!abs) continue;
          const label = decodeEntities(m[1]).replace(/^247-/,'').replace(/-\d{3,}$/,'').replace(/-/g,' ').trim();
          addChannel({ url: abs, label: label || 'Channel', genre: classifyChannel(label) });
        }
      }
      if(matches.length || channels.length) break;
    }
  }

  matches.sort((a,b)=>a.rank - b.rank);
  channels.sort((a,b)=>(GENRE_RANK.get(a.genre) ?? 99) - (GENRE_RANK.get(b.genre) ?? 99));
  return { matches, channels };
}

// Mirror discovery: mirrors.st lists the current host set. One fetch, cached
// in memory for the cycle, so a dead gateway self-heals.
async function discoverMirrors(budget){
  if(!budget.spend('mirrors')) return [];
  try{
    const res = await fetch(MIRROR_INDEX, { headers: baseHeaders(''), redirect:'follow', signal: AbortSignal.timeout(8000) });
    if(!res.ok) return [];
    const html = await res.text();
    const hosts = new Set();
    for(const m of html.matchAll(/https?:\/\/(?:[\w-]+\.)*(?:ppv|strmfree|tim-streams|pitsport|thedaddy|dlive|epicsport)[\w.-]*/gi)){
      const h = m[0].replace(/\/$/, '');
      if(/^https?:\/\/[\w.-]+$/.test(h)) hosts.add(h);
    }
    return [...hosts].slice(0, 8);
  }catch{ return []; }
}

async function deepFetch(urls, siteName, region, budget, results, epicEmptyMatches, cookie, floor, deadline, channel){
  const visited = new Set();
  const pending = [];
  let gainedTotal = 0;

  const makeCtx = (pageUrl, depth) => ({
    siteName,
    country: region || '',
    results, visited, depth, goats: new Set(),
    genre: channel ? channel.genre : '',
    channelLabel: channel ? channel.label : '',
    meta: { matchTitle: '', entryTitle: '' },
    recurse: (u)=>{
      if(depth + 1 > MAX_RECURSE) return;
      if(visited.has(u) || results.size >= MAX_RESULTS || pending.length >= MAX_PENDING) return;
      if(budget.remaining() <= floor || Date.now() > deadline) return;
      visited.add(u);
      const p = (async()=>{
        const r = await fetchDocument(u, pageUrl, budget, cookie || '');
        if(!r) return;
        const t = await r.text();
        const c = makeCtx(u, depth + 1);
        extractFromPage(t, u, depth + 1, c);
        await drainGoats(c, budget);
      })().catch(e=>{ budget.log.push('RECURSE ' + (e && e.message)); });
      pending.push(p);
    },
  });

  for(const item of urls){
    const url = typeof item === 'string' ? item : item.url;
    if(budget.remaining() <= floor || Date.now() > deadline) break;
    if(isKnownFresh(url)) continue;

    const size0 = results.size;
    const res = await fetchDocument(url, url, budget, cookie || '');
    if(!res) continue;
    let html = '';
    try{ html = await res.text(); }catch{ continue; }
    if(!html || html.length < 200) continue;

    const ctx = makeCtx(url, 0);
    if(!channel){
      const match = extractMatch(html, url);
      ctx.meta.matchTitle = (match.live ? '[LIVE] ' : '') + match.title;
      extractFromPage(html, url, 0, ctx);
      await drainGoats(ctx, budget);
      const gained = results.size - size0;
      gainedTotal += gained;
      MEMORY.pageYield.set(url, gained);
      if(gained === 0 && epicEmptyMatches && match.title){
        const mk = matchKey(match.title);
        if(mk) epicEmptyMatches.set(mk, { title: (match.live ? '[LIVE] ' : '') + match.title, league: match.league, teams: match.teams });
      }
    } else {
      ctx.genre = item.genre || channel.genre;
      ctx.channelLabel = item.label || channel.label;
      extractFromPage(html, url, 0, ctx);
      await drainGoats(ctx, budget);
      gainedTotal += results.size - size0;
    }
  }

  if(pending.length){
    const guard = new Promise(r=>setTimeout(r, Math.max(0, deadline - Date.now())));
    await Promise.race([Promise.allSettled(pending), guard]);
    for(const p of pending) await p.catch(()=>{});
  }
  return gainedTotal;
}

async function drainGoats(ctx, budget){
  if(!ctx.goats || !ctx.goats.size) return;
  for(const embedUrl of ctx.goats){
    if(ctx.results.size >= MAX_RESULTS) break;
    if(budget.remaining() <= PROBE_RESERVE + 4) break;
    const hit = await goatFetch(embedUrl, budget);
    if(hit){
      const m3u8 = await goatUnlock(hit.goat, hit.slot, budget);
      if(m3u8 && !ctx.results.has(m3u8)){
        const first = ctx.results.values().next().value;
        const base = first ? { ...first } : null;
        if(base){
          base.url = m3u8;
          base.referer = hit.slot.origin + '/';
          ctx.results.set(m3u8, base);
        }
      }
    }
    if(![...ctx.results.values()].some(e=>e.url === embedUrl)){
      // keep the embed as a usable entry when the wasm path fails
      const first = ctx.results.values().next().value;
      if(first && !ctx.results.has(embedUrl)){
        const e = { ...first, url: embedUrl, referer: embedUrl };
        ctx.results.set(embedUrl, e);
      }
    }
  }
}

async function scrapeEpic(env, budget, results, epicEmptyMatches, deadline){
  const { host, cookie } = await authenticate(budget);
  const discovered = await discoverMirrors(budget);
  const bases = (host ? [host] : []).concat(MIRRORS, discovered);
  for(const base of bases){
    if(Date.now() > deadline) break;
    const targets = new Set();
    for(const cat of CATEGORY_PATHS){
      if(budget.remaining() <= PROBE_RESERVE + SECONDARY_RESERVE || Date.now() > deadline) break;
      const pageUrl = cat ? `${base}/${cat}` : base;
      const res = await fetchDocument(pageUrl, base, budget, cookie);
      if(!res) continue;
      let html = '';
      try{ html = await res.text(); }catch{ continue; }
      if(!html || html.length < 400) continue;
      for(const l of matchLinks(html, pageUrl, /((?:play|watch)\.php[^"'<\s]+)/gi)) targets.add(l);
      if(targets.size >= 24) break;
    }
    if(!targets.size) continue;
    const todo = [...targets].filter(u=>!isKnownFresh(u)).slice(0, Number(env.MAX_MATCHES) || 12);
    const gained = await deepFetch(todo, 'EpicSport', '', budget, results, epicEmptyMatches, cookie, PROBE_RESERVE + SECONDARY_RESERVE, deadline, null);
    if(gained > 0) return gained;
  }
  return 0;
}

async function scrapeSecondarySites(results, budget, epicEmptyMatches, deadline, footballOnly){
  const room = budget.remaining() - PROBE_RESERVE;
  if(room <= 0 || Date.now() > deadline) return { contacted:0, yielded:0, dead:0 };

  const filter = footballOnly ? isFootballSite : null;
  const n = Math.max(SECONDARY_MIN_PER_RUN, Math.min(room, SECONDARY_MAX));
  const targets = pickNextSites(Math.min(n, room), { filter });
  const stats = { contacted:0, yielded:0, dead:0 };

  for(const site of targets){
    if(results.size >= MAX_RESULTS || budget.remaining() <= PROBE_RESERVE || Date.now() > deadline) break;
    stats.contacted++;
    const size0 = results.size;
    // Sites may carry their own User-Agent (e.g. CRICFY_UA) so shared upstreams
    // serve the same payload they would to that client.
    const siteUA = site.ua || UA;

    const res = await fetchDocument(site.url, '', budget, '', siteUA);
    if(!res){
      stats.dead++;
      MEMORY.siteDead.set(site.name, Date.now() + DEAD_COOLDOWN_MS);
      continue;
    }
    let html = '';
    try{ html = await res.text(); }catch{}
    if(!html || html.length < 400){ MEMORY.siteDead.set(site.name, Date.now() + DEAD_COOLDOWN_MS * 0.5); continue; }

    const match = extractMatch(html, site.url);
    const visited = new Set();
    const ctx = {
      siteName: site.name, country: site.region || '', results, visited, depth: 0, goats: new Set(),
      genre: '', channelLabel: '', userAgent: siteUA,
      meta: { matchTitle: (match.live ? '[LIVE] ' : '') + match.title, entryTitle: '' },
      recurse:(u)=>{
        if(visited.has(u) || results.size >= MAX_RESULTS || budget.remaining() <= PROBE_RESERVE) return;
        visited.add(u);
        fetchDocument(u, site.url, budget, '', siteUA).then(r=>{
          if(!r) return;
          return r.text().then(t=>extractFromPage(t, u, 1, ctx));
        }).catch(()=>{});
      },
    };
    extractFromPage(html, site.url, 0, ctx);
    await drainGoats(ctx, budget);

    for(const l of [...matchLinks(html, site.url)].slice(0, 3)){
      if(budget.remaining() <= PROBE_RESERVE || Date.now() > deadline) break;
      if(visited.has(l)) continue;
      visited.add(l);
      const r = await fetchDocument(l, site.url, budget, '', siteUA);
      if(!r) continue;
      let h2 = '';
      try{ h2 = await r.text(); }catch{}
      if(h2) extractFromPage(h2, l, 1, ctx);
    }
    await drainGoats(ctx, budget);

    const gained = results.size - size0;
    if(gained > 0){
      stats.yielded++;
      MEMORY.siteDead.delete(site.name);
      MEMORY.siteScore.set(site.name, (MEMORY.siteScore.get(site.name) || 0) + gained);
      MEMORY.siteWins.set(site.name, (MEMORY.siteWins.get(site.name) || 0) + 1);
    } else {
      MEMORY.siteDead.set(site.name, Date.now() + DEAD_COOLDOWN_MS * 0.5);
    }
  }
  return stats;
}

function matchKey(title, fallback = ''){
  const t = String(title || '').replace(/^\[LIVE\]\s*/i, '').trim();
  const teams = parseTeams(t);
  if(teams.length >= 2 && teams[0] && teams[1]) return teams.map(s=>slugify(s)).sort().join('::');
  const s = slugify(t || fallback);
  return s && s !== 'event' ? s : '';
}

// --- Cycle -------------------------------------------------------------------
async function runCycle(env, mode = 'all', force = false){
  const cfg = MODES[mode] || MODES.all;
  const deadline = Date.now() + SOFT_DEADLINE_MS;
  const footballOnly = !cfg.genres.length;
  const dueNow = countDueSites(footballOnly ? isFootballSite : null);

  if(!force && MEMORY.lastIngest && MEMORY.lastAdded > 0 && Date.now() - MEMORY.lastIngest < STAND_DOWN_MS && dueNow === 0){
    return { scraped:0, alive:0, ingest:0, body:'stand-down (pool fresh, all cooldowns)', source:'none', secondaryStats:null, channelStats:null };
  }

  const budget = newCycleBudget();
  const results = new Map();
  const epicEmptyMatches = new Map();
  const contributed = new Set();

  // 1 - index sweep
  const prim = await scrapePrimaries(budget, deadline, cfg.football, cfg.genres);

  // 2 - football fixtures
  if(cfg.football){
    const targets = prim.matches.slice(0, Number(env.MAX_MATCHES) || 12).map(x=>x.url);
    const gained = await deepFetch(targets, 'Primary', 'int', budget, results, epicEmptyMatches, '', PROBE_RESERVE + CHANNEL_RESERVE + EXTRA_RESERVE, deadline, null);
    if(gained > 0) contributed.add('primary');
    if(gained < 3){
      const epicGained = await scrapeEpic(env, budget, results, epicEmptyMatches, deadline);
      if(epicGained > 0) contributed.add('epic');
    }
  }

  // 3 - channels: sport slice then genre slice
  let channelStats = null;
  if(cfg.genres.length && prim.channels.length){
    const sportChans = prim.channels.filter(c=>c.genre === 'SPORT');
    const extraChans = prim.channels.filter(c=>c.genre !== 'SPORT');
    const stats = { tried: 0, gained: 0, byGenre: {} };

    if(sportChans.length && cfg.genres.includes('SPORT') && budget.remaining() > PROBE_RESERVE + SECONDARY_RESERVE){
      const cap = Math.min(Number(env.MAX_CHANNELS) || 5, sportChans.length);
      const before = results.size;
      await deepFetch(sportChans.slice(0, cap), 'Channel', 'uk', budget, results, epicEmptyMatches, '', PROBE_RESERVE + SECONDARY_RESERVE + EXTRA_RESERVE, deadline, { genre:'SPORT', label:'Sport Channel' });
      stats.tried += cap;
      stats.gained += results.size - before;
    }

    if(extraChans.length && budget.remaining() > PROBE_RESERVE + SECONDARY_RESERVE){
      const cap = Math.min(Number(env.MAX_EXTRA_CHANNELS) || 8, extraChans.length);
      const before = results.size;
      const perGenre = Math.max(1, Math.ceil(cap / Math.max(1, cfg.genres.length)));
      const chosen = [];
      const used = new Map();
      for(const c of extraChans){
        if(chosen.length >= cap) break;
        const n = used.get(c.genre) || 0;
        if(n >= perGenre) continue;
        used.set(c.genre, n + 1);
        chosen.push(c);
      }
      for(const c of chosen){
        if(budget.remaining() <= PROBE_RESERVE + SECONDARY_RESERVE || Date.now() > deadline) break;
        const b0 = results.size;
        await deepFetch([c], 'Channel', 'uk', budget, results, epicEmptyMatches, '', PROBE_RESERVE + SECONDARY_RESERVE, deadline, c);
        stats.tried++;
        stats.gained += results.size - b0;
        if(results.size > b0) stats.byGenre[c.genre] = (stats.byGenre[c.genre] || 0) + (results.size - b0);
      }
    }
    if(stats.gained > 0) contributed.add('channel');
    channelStats = stats;
  }

  // 4 - secondary rotation
  const secondaryStats = await scrapeSecondarySites(results, budget, epicEmptyMatches, deadline, footballOnly);
  if(secondaryStats && secondaryStats.yielded > 0) contributed.add('secondary');

  const source = contributed.size ? [...contributed].join('+') : 'none';

  // merge + dedupe
  const seen = new Set(), seenMatchStream = new Set(), norm = [];
  for(const rawEntry of [...results.values()]){
    let e = rawEntry;
    let u = e.url, hostPath = '';
    try{
      const p = new URL(u);
      p.hash = '';
      u = p.toString();
      hostPath = p.host + p.pathname;
    }catch{ hostPath = u; }
    if(!isStreamUrl(u) && !parseEmbedSlot(u)) continue;

    const mk = matchKey(e.title, e.group);
    const epicMatch = mk ? epicEmptyMatches.get(mk) : null;
    if(epicMatch){
      e = {
        ...e,
        title: epicMatch.title || e.title,
        logo: (!e.logo && epicMatch.league && epicMatch.teams?.[0]) ? `${epicMatch.league}|${slugify(epicMatch.teams[0])}` : e.logo,
        group: (!e.group && epicMatch.teams?.[0]) ? epicMatch.teams[0] : e.group,
        tvgId: (!e.tvgId && epicMatch.league && epicMatch.teams?.[0]) ? `${slugify(epicMatch.league)}.${slugify(epicMatch.teams[0])}${epicMatch.teams[1] ? '.v.' + slugify(epicMatch.teams[1]) : ''}` : e.tvgId,
      };
    }
    const msKey = mk ? `${mk}|${hostPath}` : '';
    if(seen.has(u) || (msKey && seenMatchStream.has(msKey))) continue;
    seen.add(u);
    if(msKey) seenMatchStream.add(msKey);
    norm.push({ ...e, url: u });
  }

  if(!norm.length) return { scraped:0, alive:0, ingest:0, body:'nothing to ingest', source, secondaryStats, channelStats };

  // 5 - resolve + probe
  const entries = norm.slice(0, Number(env.MAX_ENTRIES) || 40);
  for(const e of entries){
    if(budget.remaining() <= 6 || Date.now() > deadline) break;
    await resolveStream(e, budget);
  }

  const scored = [];
  for(const e of entries){
    if(!isStreamUrl(e.url)){ scored.push({ e, tier: 1, reason:'embed' }); continue; }
    if(budget.remaining() <= 2 || Date.now() > deadline){ scored.push({ e, tier:2 }); continue; }
    scored.push({ e, ...(await probe(e, budget)) });
  }
  scored.sort((a,b)=>(a.tier - b.tier) || ((b.e.clearkey ? 1 : 0) - (a.e.clearkey ? 1 : 0)));

  let alive = scored.filter(s=>s.tier < 2).map(s=>s.e).slice(0, Number(env.MAX_PROBES) || 30);
  if(!alive.length && scored.length) alive = scored.slice(0,5).map(s=>s.e);
  if(!alive.length) return { scraped:norm.length, alive:0, ingest:0, body:'nothing survived probe', source, secondaryStats, channelStats };

  // 6 - ingest (QStash durable queue with direct POST fallback)
  try{
    const queued = await enqueueRenderIngest(env, alive);
    const res = queued || await fetch(env.RENDER_INGEST_URL, {
      method:'POST',
      headers:{ 'Content-Type':'application/json', 'x-worker-secret': env.WORKER_SECRET || '' },
      body: JSON.stringify({ entries: alive }),
      signal: AbortSignal.timeout(15000),
    });
    const body = await res.text();
    let parsed = null;
    try{ parsed = JSON.parse(body); }catch{}
    if(res.ok && parsed && !queued) updateMemoryFromResponse(parsed, source);
    const notified = await notifyRender(env, { scraped: norm.length, alive: alive.length, source });
    return { scraped: norm.length, alive: alive.length, ingest: queued && res.ok ? 202 : res.status, body: queued && res.ok ? `queued for Render delivery: ${body}` : body, source, secondaryStats, channelStats, notified };
  }catch(e){
    return { scraped: norm.length, alive: alive.length, ingest: 0, body: `ingest failed: ${e && e.message}`, source, secondaryStats, channelStats };
  }
}

function summary(r){
  let s = `scraped=${r.scraped} alive=${r.alive} ingest=${r.ingest} ${r.body} src=${r.source || 'none'}`;
  if(r.secondaryStats) s += ` secondary=${JSON.stringify(r.secondaryStats)}`;
  if(r.channelStats) s += ` channels=${JSON.stringify(r.channelStats)}`;
  return s;
}

export default {
  async scheduled(event, env, ctx){
    ctx.waitUntil((async()=>{
      try{ console.log('[SCOUT] ' + summary(await runCycle(env))); }
      catch(e){ console.error('[SCOUT] cycle failed:', e && e.stack || e); }
    })());
  },
  async fetch(request, env){
    const url = new URL(request.url);
    if(url.pathname === '/run'){
      if(!env.WORKER_SECRET || request.headers.get('x-worker-secret') !== env.WORKER_SECRET){
        return new Response('Unauthorized', { status:401 });
      }
      try{
        const mode = url.searchParams.get('mode') || 'all';
        const force = url.searchParams.get('force') === '1';
        return new Response(summary(await runCycle(env, mode, force)), { headers:{ 'Content-Type':'text/plain' } });
      }catch(e){
        return new Response(`error: ${e && e.message}`, { status:500, headers:{ 'Content-Type':'text/plain' } });
      }
    }
    return new Response('streamhunt-scout v3.3: only cron + /run', { status:404 });
  },
};

export {
  runCycle, scrapeEpic, scrapeSecondarySites, scrapePrimaries, deepFetch,
  extractPayloads, crackScripts, crackCryptoJS, unwrapLink, toAbs, probe, resolveStream,
  pickNextSites, countDueSites, SPORTS_STREAMING_WEBSITES, PRIMARY_SOURCES, extractMatch,
  unpackPacker, xorBrute, rc4, evpBytesToKey, FOOTBALL_LEAGUES, isLive, isFootballSite,
  md5, aesCbcDecrypt, aesEcbDecrypt, pkcs7Unpad, hexDecode, hexToBytes, bytesToHex,
  splitArgs, parseCryptoJSUri, newCycleBudget, matchLinks, matchKey,
  classifyChannel, parseChannelAnchors, GENRE_RULES, GENRE_RANK, MODES,
  sniffSegmentWrap, hasTsSync, expandDlRoutes, discoverMirrors, encodeGoatBody, parseEmbedSlot,
  goatFetch, goatUnlock, DL_PLAYER_ROUTES, DL_EXTRA_FAMILIES, PPV_CATEGORY_ANCHORS,
  enqueueRenderIngest, notifyRender, kickoffFrom, staleMatch, STOP_TOKENS,
  CRICFY_UA, SERVER_LOOKUP_RE,
};
