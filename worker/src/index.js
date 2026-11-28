// StreamHunt Scout v2 — Cloudflare Worker (multi-source, high-recall harvester)
//
// Pipeline per cron cycle (total budget 49 subrequests + 1 reserved ingest POST):
//   1. SCRAPE EPICSORT (priority): Jtoken bypass -> category crawl -> play.php
//      deep links -> piped/XOR/JS-hex/iframe/stream-server parsers.
//   2. SCRAPE SECONDARY SITES: adaptive-scored rotation, own sub-budget,
//      dead-site cooldown with recovery, min SECONDARY_MIN_PER_RUN attempts.
//   3. RESOLVE: HLS master playlists -> best variant (.m3u8) + AES-128
//      EXT-X-KEY (stored as clearkey) so links are actually playable.
//   4. PROBE + TIER: HEAD/GET probe with referrer fallback ->
//      T0 confirmed video / T1 confirmed HLS text / T2 unprobed.
//   5. INGEST to Render /api/v1/epic/ingest -> epic:pool (same entry schema).
//
// Every outbound fetch goes through spend() so the free-plan ceiling is
// respected no matter how many branches fire.

const GATEWAY = 'https://epicsport.me';
const MIRRORS = ['https://epicsport.live', 'http://ww19.epicsport.me', 'https://epic-sports.live', 'https://vipleague.im'];
const CATEGORY_PATHS = ['', 'football', 'soccer', 'cricket', 'basketball', 'live', 'nfl', 'hockey', 'tennis', 'motorsport', 'boxing', 'rugby', 'mma'];
const UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';

// --- BUDGET ---
const TOTAL_SUBREQUEST_LIMIT = 49; // 50 free-plan minus 1 reserved for ingest
const PROBE_RESERVE = 10;          // never spend the last 10 subrequests on scraping
const SECONDARY_RESERVE = 14;      // guaranteed subrequests for secondary sports sites
const SECONDARY_MAX = 26;          // secondary ceiling; remainder returns to Epic/probes

// --- ROTATION / SCORING ---
const SECONDARY_MIN_PER_RUN = 5;
const DEAD_COOLDOWN_MS = 25 * 60 * 1000;
const BASE_WEIGHT = 1;

// Channel/match identification ------------------------------------------------
const LEAGUE_TAGS = {
  'premier league':'EPL','champions league':'UCL','europa league':'UEL','conference league':'UECL',
  'la liga':'LaLiga','liga de españa':'LaLiga','serie a':'Serie A','bundesliga':'Bundesliga','ligue 1':'Ligue 1',
  'eredivisie':'Eredivisie','championship':'EFL Champ','national league':'N-League','super league':'SL',
  'nba':'NBA','wnba':'WNBA','mlb':'MLB','nhl':'NHL','nfl':'NFL','ncaaf':'NCAA FBS','ncaam':'NCAAM',
  'ufc':'UFC','belt tiffany':'UFC','belly':'UFC','f1':'F1','formula 1':'F1','motogp':'MotoGP',
  'atp':'ATP','wta':'WTA','grand slam':'Grand Slam',
};
const LEAGUE_MAP = Object.keys(LEAGUE_TAGS).map((k)=>({re:new RegExp(k,'i'),tag:LEAGUE_TAGS[k]}));
const TEAM_WORDS = (function(){
  const base = 'manchester united city arsenal liverpool chelsea tottenham spurs newcastle everton wolves wolverhampton brighton brentford fulham crystal palace west ham aston villa bordeaux paris saint germain barcelona atletico madrid real sevilla valencia villarreal betis real sociedad bayern munich dortmund leverkusen rble frankfurt stuttgart bayern leipzig red bull bayern real inter juventus milan lazio roma napoli atalanta fiorentina genoa bologna roma portsmouth spurs lyon marsella monaco lille bordeaux real betis manchester'.split(' ');
  const suffixes=['cf','fc','sc','ac','ss','afc','bk','sk','fk','ud','cd','sd','cd','rc','sl','ss','sc','fk','cf','club','de','calcio','futbol','futbol','futebol'];
  const words=new Set();
  for(const w of base){ words.add(w); }
  // crude multi-word team phrases
  for(const a of base) for(const b of base) if(a!==b) words.add(a+' '+b);
  return words;
})();
const STOPWORDS = new Set(('the vs versus v at in on live now streaming watch stream hd quality free premium official today tonight night night morning early late kickoff full time match game round leg semi final final first second leg leg leg league cup round robin tournament classic derby match football soccer basketball tennis cricket hockey rugby boxing mma golf f1 formula 1 motogp atp wta grand slam super cup league championship division stage phase matchday matchday week week week week week week week day date time zone zone utc et ct mt pt pm am local local local local local local local local local local local local local'.split(' ')));

const decodeEntities = (s) => String(s||'').replace(/&#(\d+);/g,(_,d)=>String.fromCodePoint(+d)).replace(/&#x([0-9a-f]+);/gi,(_,h)=>String.fromCodePoint(parseInt(h,16))).replace(/&quot;/g,'"').replace(/&apos;/g,"'").replace(/&lt;/g,'<').replace(/&gt;/g,'>').replace(/&nbsp;/g,' ').replace(/&amp;/g,'&');

function slugify(s){ return String(s||'').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'').slice(0,48)||'event'; }
function parseTeams(str){
  str = String(str||'').trim();
  if(!str) return [];
  const parts = str.split(/\s+(?:vs\.?|@|–|—|\-)\s+/i).map(s=>s.trim());
  if(parts.length < 2) return parts.slice(0,2);
  return parts.slice(0,2);
}
function isLive(text){
  const h = new Date().getUTCHours();
  if(/\b(live|in play|kickoff|started|in progress|ongoing|2nd half|1st half|halftime)\b/i.test(text)) return true;
  if(/\b(final|finished|ended|postponed|ft|ht)\b/i.test(text)) return false;
  if(/\btomorrow\b/i.test(text)) return false;
  const mm = text.match(/\b(\d{1,2}):(\d{2})\b/);
  if(mm){
    const hh = +mm[1], mi = +mm[2];
    if(isNaN(hh)||hh>23||mi>59) return false;
    const now = hh*60+mi, cur = h*60;
    return now > cur - 30 && now < cur + 180;
  }
  return false;
}
function extractMatch(html, pageUrl){
  let title = '';
  const ovr = /<h1[^>]*class="[^"]*ovr[^"]*"[^>]*>([\s\S]*?)<\/h1>/i.exec(html);
  if(ovr) title = ovr[1].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
  if(!title){
    const t = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html);
    if(t) title = t[1].replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim();
  }
  title = decodeEntities(title);
  title = title.replace(/\s*[|·:\-–—]+\s*(?:epics?ports?(?:\s*(?:me|live|hd|official))*|watch\s*live|live\s*stream(?:ing)?|stream\d*|hd)\s*[\s|·:\-–—]*(?:live|hd|online)?\s*$/i,'');
  title = title.replace(/^(?:watch|stream)\s*[:\-–—]\s*/i,'').trim();

  let league='';
  for(const {re,tag} of LEAGUE_MAP){ if(re.test(title) || re.test(html)){ league=tag; break; } }
  let teamA='', teamB='';
  const vsM = title.match(/(.+?)\s+(?:vs\.?|@|–|—|\-)\s+(.+)$/i);
  if(vsM){ teamA = vsM[1].trim(); teamB = vsM[2].trim(); }
  else {
    const words = title.split(/\s+/).filter(Boolean);
    for(const w of words){ if(TEAM_WORDS.has(w.toLowerCase())){ if(!teamA) teamA=w; else if(w!==teamA){ teamB=w; break; } } }
  }
  const display = (teamA&&teamB) ? `${teamA} vs ${teamB}` : (title.slice(0,120)||pageUrl);
  return { title: display, league, live: isLive(html+title), teams:[teamA,teamB] };
}

// Stream URL classification ---------------------------------------------------
const isStreamUrl = (url) => {
  const v = String(url||'').toLowerCase();
  if(!/^https?:\/\//.test(v)) return false;
  if(/\.(jpg|jpeg|png|gif|css|js|woff2?|ttf|svg|ico)(\?|$)/.test(v)) return false;
  return /\.(m3u8|mpd|mp4|mkv|mov|avi|webm|ts|aac)(\?|$)/.test(v);
};
const isEmbedUrl = (url) => {
  const v = String(url||'').toLowerCase();
  if(!/^https?:\/\//.test(v)) return false;
  if(isStreamUrl(v)) return false;
  if(/\/play\.php\?id=/i.test(v)) return true;
  return /\.(html?|php|aspx?)(\?|$)/.test(v) && !/(login|signin|register|cart|checkout|wp-admin|wp-login|dashboard)/i.test(v);
};
const looksPlayable = (text) => /m3u8|mpd|mp4|mkv|mov|webm|EXTM3U|EXT-X/i.test(text);
function resolveUrl(rel, base){ try { return new URL(decodeEntities(rel), base).toString(); } catch { return null; } }

// Decoders --------------------------------------------------------------------
function base64ToBytes(b64){
  const normalized = String(b64||'').replace(/-/g,'+').replace(/_/g,'/').replace(/=+$/,'');
  const padded = normalized + '='.repeat((4-(normalized.length%4))%4);
  let bin; try { bin = atob(padded); } catch { return new Uint8Array(); }
  const bytes = new Uint8Array(bin.length);
  for(let i=0;i<bin.length;i++) bytes[i]=bin.charCodeAt(i);
  return bytes;
}
function xorToString(bytes,key){ let out=''; for(let i=0;i<bytes.length;i++) out+=String.fromCharCode(bytes[i]^key.charCodeAt(i%key.length)); return out; }
function hexDecode(s){
  s = String(s||'').replace(/[^0-9a-fA-F]/g,'');
  if(s.length%2) s+='0';
  if(s.length<8||s.length>1200) return '';
  const bytes = new Uint8Array(s.length/2);
  for(let i=0;i<bytes.length;i++) bytes[i]=parseInt(s.substr(i*2,2),16);
  return new TextDecoder('utf-8',false).decode(bytes);
}
function gatherKeys(html){
  const keys = new Set(['SecureKey123!']);
  for(const km of html.matchAll(/(?:decryptionKey|decryptKey|xorKey|secretKey|encryptionKey|aesKey)\s*[:=]\s*["']([^"']{3,64})["']/gi)) keys.add(km[1]);
  for(const km of html.matchAll(/[A-Za-z_$][\w$]*\s*=\s*['"][A-Za-z0-9!@$%&*_+-]{4,24}['"]\s*(?:,|;|$|\))/gm)){
    const cand = km[1].match(/["']([^"']+)["']$/); if(cand && cand[1]) keys.add(cand[1]);
  }
  return keys;
}
function scanDecoded(text, out, urlReList){
  const kid = /(?:const|let|var)\s+kid\s*[:=]\s*['"]([a-f0-9]{32})['"]/i.exec(text)?.[1] || '';
  const ckey = /(?:const|let|var)\s+(?:key|key2|ckey)\s*[:=]\s*['"]([a-f0-9]{32})['"]/i.exec(text)?.[1] || '';
  const clearkey = kid && ckey ? `${kid}:${ckey}` : '';
  for(const re of urlReList){ let m; while((m=re.exec(text))!==null){ const u=m[0]; if(isStreamUrl(u) && !out.seen.has(u)){ out.seen.add(u); out.push({url:u, clearkey}); } } }
  return clearkey;
}
const STREAM_RE_LIST = [
  /https?:\/\/[^\s"'<>\\]+\.m3u8(?:\?[^\s"'<>\\]*)?/gi,
  /https?::\/\/[^\s"'<>\\]+\.mpd(?:\?[^\s"'<>\\]*)?/gi,
  /https?:\/\/[^\s"'<>\\]+\.mp4(?:\?[^\s"'<>\\]*)?/gi,
];
function extractPayloads(html, out, pageUrl){
  out = out || {seen:new Set(), push:(e)=>{}};
  let globalClear='';
  // 1) JS variable assignments
  for(const vm of html.matchAll(/(?:let|var|const|public static)?\s*([A-Za-z_$][\w$]{0,40})\s*=\s*(?:"([^"]+)"|'([^']+)')/g)){
    const name=(vm[1]||'').toLowerCase(); const val = vm[2]??vm[3]??'';
    if(!val || val.length<20||val.length>8000) continue;
    if(/(^|_)(enc|cipher|payload|blob|data|chunk|seg)/.test(name) || /key|pass|secret/.test(name)){
      // try XOR with known/guessed keys
      const decoded = base64ToBytes(val);
      if(decoded.length>=12){
        for(const k of gatherKeys(html)){
          try{ const s=xorToString(decoded,k); if(looksPlayable(s)) globalClear=scanDecoded(s,out,STREAM_RE_LIST)||globalClear; }catch{}
        }
      }
      const hx = hexDecode(val);
      if(looksPlayable(hx)){ globalClear=scanDecoded(hx,out,STREAM_RE_LIST)||globalClear; }
      // literal stream URL in the value
      let m; const r=/https?:\/\/[^\s"'<>\\]+?\.(m3u8|mp4|mpd)(\?[^\s"'<>\\]*)?/gi;
      while((m=r.exec(val))!==null){ if(!out.seen.has(m[0])){out.seen.add(m[0]); out.push({url:m[0], clearkey:''});} }
    }
  }
  // 2) base64 blobs anywhere (incl. data attributes)
  const b64Re=/["'([{ ]([A-Za-z0-9+/]{24,}={0,2})(["' )\]]|$)/g;
  let guard=0;
  let bm;
  while((bm=b64Re.exec(html))!==null && guard++<120){
    const blob=bm[1]; if(blob.length>9000) continue;
    const decoded = base64ToBytes(blob);
    if(decoded.length<12) continue;
    for(const k of gatherKeys(html)){
      try{ const s=xorToString(decoded,k); if(looksPlayable(s)){ scanDecoded(s,out,STREAM_RE_LIST); break; } }catch{}
    }
  }
  return globalClear;
}
function parsePipedStream(raw, pageUrl, fallbackGroup){
  const segments = String(raw).split('|').map(s=>s.trim());
  const url = segments[0]?.replace(/&amp;/g,'&');
  if(!url||!isStreamUrl(url)) return null;
  let userAgent=''; let referer=pageUrl;
  for(const seg of segments.slice(1)){
    const eq=seg.indexOf('='); if(eq<0) continue;
    const k=seg.slice(0,eq).toLowerCase(); const v=seg.slice(eq+1);
    if(k==='user-agent'&&v!=='0') userAgent=v;
    else if(k==='referer') referer=(v==='0'||v==='1')?pageUrl:v;
  }
  try{ if(referer) referer=new URL(decodeEntities(referer),pageUrl).toString(); }catch{ referer=pageUrl; }
  return { url, title:'', logo:'', group:fallbackGroup, tvgId:'', country:'', userAgent, referer, clearkey:'' };
}

function matchKey(title, fallback=''){
  const t = String(title||'').replace(/^\[LIVE\]\s*/i,'').trim();
  const teams = parseTeams(t);
  if(teams.length>=2 && teams[0] && teams[1]){
    return teams.map(s=>slugify(s)).sort().join('::');
  }
  const s = slugify(t || fallback);
  return s && s!=='event' ? s : '';
}

// Core per-page extractor -----------------------------------------------------
function extractFromPage(html, pageUrl, depth, ctx){
  const match = extractMatch(html, pageUrl);
  const meta = ctx.meta;
  const pushStream = (raw, clearkey='') => {
    const entry = parsePipedStream(raw, pageUrl, ctx.siteName);
    if(!entry) return;
    const resolvedTitle = match.title || meta.matchTitle || '';
    if(resolvedTitle && !entry.title) entry.title = (match.live?'[LIVE] ':'') + resolvedTitle;
    if(match.league && match.teams[0]) entry.logo=`${match.league}|${slugify(match.teams[0])}`;
    if(match.teams[0]) entry.group = match.teams[0];
    entry.tvgId = match.league?`${slugify(match.league)}.${slugify(match.teams[0])}${match.teams[1]?'.v.'+slugify(match.teams[1]):''}`:'';
    entry.country = ctx.country||'';
    if(clearkey&&!entry.clearkey) entry.clearkey=clearkey;
    ctx.results.set(entry.url, entry);
  };
  const grabOrRecurse = (raw, clearkey='') => {
    const candidate = decodeEntities(String(raw).replace(/&amp;/g,'&'));
    if(!candidate) return;
    if(isEmbedUrl(candidate)) { ctx.recurse(candidate); return; }
    if(isStreamUrl(candidate)) pushStream(candidate, clearkey);
  };

  // inline <script> blocks (strip tags first for regex sanity)
  const scripts=[]; let sm;
  const scriptRe=/<script\b[^>]*>([\s\S]*?)<\/script>/gi;
  while((sm=scriptRe.exec(html))!==null) scripts.push(sm[1]);
  const bodyOnly = html.replace(/<script\b[\s\S]*?<\/script>/gi,' ');

  // onclick changeIframe / loadStream / player handlers
  let m;
  const onclickRe=/(?:changeIframe|loadPlayer|loadStream|setStream|playSrc|switchStream|openPlayer)\s*\(\s*['"]([^'"]+)['"]/gi;
  while((m=onclickRe.exec(bodyOnly))!==null) grabOrRecurse(m[1],'');
  // data-src / src on iframe/video/source/object/embed
  const srcRe=/(?:data-src|data-lazy|data-video|data-file|data-url|src|file|movie)\s*=\s*["']([^"']+)["']/gi;
  while((m=srcRe.exec(bodyOnly))!==null){
    const u=m[1].trim();
    if(/^about:blank|^javascript:/i.test(u)) continue;
    grabOrRecurse(u,'');
  }
  // JSON-ish "url":"...", "file":"...", "source":"..."
  const jsonRe=/"(?:url|file|source|src|stream|hls|dash|mp4|m3u8|link|video)\s*:\s*"([^"]+)"/gi;
  while((m=jsonRe.exec(bodyOnly))!==null) grabOrRecurse(m[1],'');
  // raw absolute stream URLs in body
  for(const re of STREAM_RE_LIST){ let rm; while((rm=re.exec(bodyOnly))!==null) pushStream(rm[0],''); }
  // relative stream urls
  const relStreamRe=/['"\s(]((?:[\w./~-]+\/)?[\w.-]+\.(?:m3u8|mpd|mp4|mkv|ts)(?:\?[\w.&=%-]*)?)['"\s)>]/gi;
  while((m=relStreamRe.exec(bodyOnly))!==null){ const ru=resolveUrl(m[1],pageUrl); if(ru) pushStream(ru,''); }

  // embedded XOR/hex/base64 payloads in scripts
  const payloadOut={seen:new Set(), push:(e)=>pushStream(e.url,e.clearkey||'')};
  let globalClear='';
  for(const s of scripts){
    const payloadOut2={seen:new Set(), push:(e)=>pushStream(e.url,e.clearkey||'')};
    globalClear = extractPayloads(s, payloadOut2, pageUrl) || globalClear;
  }

  // iframes pointing at known player hosts (best-effort: mark for recurse, dedup)
  const iframeRe=/<iframe\b[^>]*src=["']([^"']+)["']/gi;
  while((m=iframeRe.exec(bodyOnly))!==null) grabOrRecurse(m[1],'');

  // deep harvest lite: relative/absolute stream urls anywhere incl. comments
  const relAnyRe=/https?:\/\/[^\s"'<>\\)+]+?\.(?:m3u8|mpd|mp4)(?:\?[^\s"'<>\\]+)?/gi;
  let guard=0;
  while((m=relAnyRe.exec(html))!==null && guard++<60) pushStream(m[0],'');
}

// Budget ----------------------------------------------------------------------
function makeBudget(limit){
  let used=0;
  return {
    used:()=>used,
    remaining:()=>Math.max(0,limit-used),
    total:limit,
    trySpend:()=>{ if(used<limit){used++;return true;} return false; }
  };
}

// Global cycle budget shared across phases so the cap is never exceeded.
function newCycleBudget(){
  return {
    total: TOTAL_SUBREQUEST_LIMIT,
    used: 0,
    spend(label=''){ if(this.used<TOTAL_SUBREQUEST_LIMIT){ this.used++; this.log.push(label); return true; } return false; },
    remaining(){ return TOTAL_SUBREQUEST_LIMIT-this.used; },
    log: []
  };
}

// Memory ----------------------------------------------------------------------
const MEMORY = {
  known:new Map(), pageYield:new Map(),
  siteScore:new Map(), siteDead:new Map(), siteWins:new Map(),
  lastIngest:0, lastAdded:0, lastSource:'', cursor:0
};
const FRESH_MS = 12*60*1000;
const STAND_DOWN_MS = 10*60*1000;

function isKnownFresh(referer){
  if(!referer) return false;
  if((MEMORY.pageYield.get(referer)||0)<=0) return false;
  const k=MEMORY.known.get(referer); if(!k) return false;
  if(k.d) return false;
  return k.s && Date.now()-k.s<FRESH_MS;
}
function rememberPool(known){
  if(!Array.isArray(known)) return;
  const next=new Map();
  for(const k of known){ if(k&&k.r) next.set(k.r,{s:Number(k.s)||0,d:Boolean(k.d)}); }
  MEMORY.known=next;
}
function updateMemoryFromResponse(res, source){
  MEMORY.lastIngest=Date.now(); MEMORY.lastSource=source||'';
  try{ MEMORY.lastAdded=Number(res.added)||0; }catch{ MEMORY.lastAdded=0; }
  rememberPool(res.known);
}

// Adaptive secondary rotation -------------------------------------------------
const SPORTS_STREAMING_WEBSITES = [
  { name:"StreamedSU", url:"https://streamed.su", sports:["Football","Basketball","NFL","MMA","Boxing","Tennis"], region:"int" },
  { name:"VIPLeague", url:"https://vipleague.im", sports:["Football","Basketball","NFL","MMA","Cricket","F1"], region:"int" },
  { name:"VIPBox", url:"https://www.vipbox.lc", sports:["Football","Basketball","NFL","Boxing","MMA","Rugby"], region:"int" },
  { name:"TotalSportek", url:"https://totalsportek.pro", sports:["Football","UFC","Boxing","F1","NBA"], region:"int" },
  { name:"Cricfree", url:"https://cricfree.live", sports:["Cricket","Football","Rugby","Tennis","F1"], region:"int" },
  { name:"SportsHub", url:"https://sportshub.stream", sports:["Football","Basketball","Hockey","Tennis"], region:"int" },
  { name:"RojaDirecta", url:"https://www.rojadirecta.eu", sports:["Football","Basketball","Tennis","F1"], region:"eu" },
  { name:"BuffStreams", url:"https://buffstreams.app", sports:["NFL","NBA","MLB","NHL","UFC"], region:"us" },
  { name:"SuperSport", url:"https://supersport.com", sports:["Football","Rugby","Cricket","Tennis","Golf","Boxing","F1"], region:"za" },
  { name:"ESPN", url:"https://www.espn.com", sports:["Football","Basketball","NFL","Baseball","Tennis"], region:"us" },
  { name:"DAZN", url:"https://www.dazn.com", sports:["Football","Boxing","MMA","NFL","Motorsports"], region:"de" },
  { name:"FIFA+", url:"https://www.plus.fifa.com", sports:["Football","World Cup"], region:"int" },
  { name:"CAF", url:"https://www.cafonline.com", sports:["AFCON","African Football"], region:"af" },
  { name:"SportyTV", url:"https://www.sportytv.com", sports:["Football","Basketball","Combat Sports"], region:"us" },
  { name:"Peacock", url:"https://www.peacocktv.com", sports:["Football","NFL","Basketball","Golf"], region:"us" },
  { name:"Paramount+", url:"https://www.paramountplus.com", sports:["Football","UFC","NFL"], region:"us" },
  { name:"Prime Video", url:"https://www.primevideo.com", sports:["Football","NFL","Basketball"], region:"us" },
  { name:"FIFA", url:"https://www.fifa.com", sports:["Football","World Cup"], region:"int" },
  { name:"Tennis TV", url:"https://www.tennistv.com", sports:["ATP Tennis"], region:"int" },
  { name:"WTA", url:"https://www.wtatennis.com", sports:["Women's Tennis"], region:"int" },
  { name:"NBA League Pass", url:"https://www.nba.com/watch", sports:["NBA"], region:"us" },
  { name:"NFL Game Pass", url:"https://www.nfl.com", sports:["NFL"], region:"us" },
  { name:"MLB.TV", url:"https://www.mlb.com/live-stream-games", sports:["Baseball"], region:"us" },
  { name:"F1 TV", url:"https://f1tv.formula1.com", sports:["F1","Motorsports"], region:"int" },
  { name:"MotoGP", url:"https://www.motogp.com", sports:["MotoGP"], region:"int" },
  { name:"UFC Fight Pass", url:"https://ufcfightpass.com", sports:["UFC","MMA"], region:"us" },
  { name:"RugbyPass TV", url:"https://www.rugbypass.tv", sports:["Rugby Union"], region:"nz" },
  { name:"Olympics", url:"https://olympics.com", sports:["Olympics"], region:"int" },
  { name:"FloSports", url:"https://www.flosports.tv", sports:["Wrestling","Cycling"], region:"us" },
  { name:"ESPN+", url:"https://plus.espn.com", sports:["Football","Hockey","Baseball"], region:"us" },
  { name:"ViX", url:"https://vix.com", sports:["Football","Soccer"], region:"lat" },
  { name:"Fubo", url:"https://www.fubo.tv", sports:["Football","NFL"], region:"us" },
  { name:"beIN SPORTS", url:"https://www.beinsports.com", sports:["Football","Tennis"], region:"qa" },
  { name:"TNT Sports", url:"https://www.tntsports.co.uk", sports:["Football","Boxing"], region:"uk" },
  { name:"Eurosport", url:"https://www.eurosport.com", sports:["Cycling","Tennis","Snooker"], region:"eu" },
  { name:"Roku Sports", url:"https://therokuchannel.roku.com", sports:["Football"], region:"us" },
  { name:"Fanatiz", url:"https://www.fanatiz.com", sports:["Football","South American"], region:"ca" },
  { name:"Tennis Channel", url:"https://www.tennischannel.com", sports:["Tennis"], region:"us" },
  { name:"WST Live", url:"https://www.wst.tv", sports:["Snooker"], region:"uk" },
  { name:"Golf Channel", url:"https://www.nbcsports.com/golf", sports:["Golf"], region:"uk" },
  { name:"World Rugby", url:"https://www.world.rugby", sports:["Rugby"], region:"int" }
];

function pickNextSites(n){
  const list=SPORTS_STREAMING_WEBSITES, total=list.length;
  if(total===0||n<=0) return [];
  const now=Date.now();
  const chosen=[]; const seen=new Set();
  // First pass: pick high-yield sites that are not in dead cooldown
  const boosted=list
    .map((site,i)=>({site,i,score:MEMORY.siteScore.get(site.name)||0}))
    .filter(x=>x.score>0 && now>=(MEMORY.siteDead.get(x.site.name)||0))
    .sort((a,b)=>b.score-a.score);
  for(const x of boosted){
    if(chosen.length>=n) break;
    chosen.push(x.site); seen.add(x.i);
  }
  // Second pass: rotate fairly through remaining non-dead sites
  let idx=((MEMORY.cursor%total)+total)%total;
  let lastPickedIdx=-1; let guard=0;
  while(chosen.length<n && guard<total){
    guard++;
    const cur=((idx%total)+total)%total;
    if(!seen.has(cur)){
      const site=list[cur];
      if(now>=(MEMORY.siteDead.get(site.name)||0)){
        chosen.push(site); seen.add(cur); lastPickedIdx=cur;
      }
    }
    idx=(cur+1)%total;
  }
  if(lastPickedIdx>=0) MEMORY.cursor=(lastPickedIdx+1)%total;
  return chosen;
}

// Fetch helpers ---------------------------------------------------------------
function baseHeaders(referer, cookie, ua){
  const h={ 'User-Agent': ua||UA, 'Accept':'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8', 'Accept-Language':'en-US,en;q=0.9', 'DNT':'1' };
  if(cookie) h['Cookie']=cookie;
  if(referer) h['Referer']=referer;
  return h;
}
async function fetchDocument(url, referer, budget, cookie=''){
  if(!budget.spend('fetch:'+url.slice(0,60))) return null;
  try{
    const res = await fetch(url, { headers: baseHeaders(referer,cookie), redirect:'manual', signal:AbortSignal.timeout(12000) });
    if(res.status>=400) throw new Error('HTTP '+res.status);
    return res;
  }catch(e){ budget.log.push('ERR '+url.slice(0,60)+' '+(e&&e.message)); return null; }
}

async function authenticate(budget){
  try{
    const first = await fetchDocument(GATEWAY,'',budget);
    if(!first) return {host:'',cookie:''};
    const jar=new Map();
    for(const line of first.headers.getSetCookie?.()||[]){
      const [pair]=line.split(';'); const eq=pair.indexOf('=');
      if(eq>0) jar.set(pair.slice(0,eq).trim(),pair.slice(eq+1).trim());
    }
    if(first.status>=300&&first.status<400){
      const loc=first.headers.get('location');
      if(loc) return {host:new URL(loc,GATEWAY).origin,cookie:[...jar.entries()].map(([k,v])=>`${k}=${v}`).join('; ')};
    }
    const gate=await first.text();
    const tokenUrl=/window\.location\.replace\(['"]([^'"]+)['"]\)/.exec(gate)?.[1];
    if(tokenUrl){
      const cookie=[...jar.entries()].map(([k,v])=>`${k}=${v}`).join('; ');
      const second=await fetch(tokenUrl,{headers:{'User-Agent':UA,'Referer':GATEWAY+'/','Cookie':cookie},redirect:'manual',signal:AbortSignal.timeout(12000)});
      for(const line of second.headers.getSetCookie?.()||[]){ const [pair]=line.split(';'); const eq=pair.indexOf('='); if(eq>0) jar.set(pair.slice(0,eq).trim(),pair.slice(eq+1).trim()); }
      const loc=second.headers.get('location');
      if(loc){ const real=new URL(loc,GATEWAY); return {host:real.origin,cookie:[...jar.entries()].map(([k,v])=>`${k}=${v}`).join('; ')}; }
    }
  }catch{}
  return {host:'',cookie:''};
}

function matchLinks(html, base){
  const found=new Set();
  const patterns=[
    /location\.href\s*=\s*['"]((?:play\.php|\/play\.php)[^'"]+)['"]/gi,
    /href\s*=\s*["']((?:play\.php|\/play\.php)[^"']+)["']/gi,
    /["']((?:play\.php|\/play\.php)[^"']+)["']/gi
  ];
  for(const p of patterns){ let m; while((m=p.exec(html))!==null){ try{ found.add(new URL(decodeEntities(m[1]),base+'/').toString()); }catch{} } }
  return found;
}

// Resolver: HLS master -> variant + AES key. Uses budget; safe on failure.
async function resolveStream(entry, budget){
  if(!/^https?:\/\//.test(entry.url)) return entry;
  const isMasterish = /\.m3u8(\?|$)/i.test(entry.url);
  if(!isMasterish) return entry;
  // First pass: GET master, look for EXT-X-KEY and variant selection.
  if(!budget.spend('resolve:'+entry.url.slice(0,40))) return entry;
  let master;
  try{
    const res = await fetch(entry.url,{ headers:baseHeaders(entry.referer,undefined,entry.userAgent||UA), redirect:'follow', signal:AbortSignal.timeout(9000) });
    if(!res.ok) return entry;
    master = await res.text();
  }catch{ return entry; }
  // AES key
  const keyUri = /#EXT-X-KEY:[^\n]*URI=["']([^"']+)["']/i.exec(master)?.[1] || '';
  if(keyUri && !entry.clearkey){
    const abs = (()=>{try{return new URL(keyUri,entry.url).toString();}catch{return keyUri;}})();
    entry.clearkey = ''; // will be filled by a HEAD below if cheap
  }
  // Pick best variant (highest bandwidth) if present
  const variants = [...master.matchAll(/#EXT-X-STREAM-INF:[^\n]*\n([^\n]+?\.m3u8[^\n]*)/g)].map(m=>m[1].trim());
  let chosen=null; let maxBw=-1;
  const infos = [...master.matchAll(/#EXT-X-STREAM-INF:([^\n]*)\n([^\n]+)/g)];
  for(const inf of infos){
    const attrs=inf[1]; const uri=inf[2].trim();
    if(!/\.m3u8(\?|$)/i.test(uri)) continue;
    const bw = parseInt((attrs.match(/BANDWIDTH=(\d+)/i)||[])[1]||'0',10);
    if(bw>maxBw){ maxBw=bw; chosen=uri; }
  }
  if(chosen){ try{ entry.url=new URL(chosen,entry.url).toString(); }catch{} }
  // Fetch key content (cheap GET, no full-body retention) if clearkey empty
  if(keyUri && !entry.clearkey && budget.remaining()>1){
    try{
      const keyRes = await fetch(keyUri,{headers:baseHeaders(entry.referer,undefined,entry.userAgent||UA),redirect:'follow',signal:AbortSignal.timeout(7000)});
      if(keyRes.ok){
        const buf = await keyRes.arrayBuffer();
        const bytes = new Uint8Array(buf);
        let hex=''; for(const b of bytes) hex+=b.toString(16).padStart(2,'0');
        if(hex.length===32) entry.clearkey='default-key:'+hex; // format accepted downstream
      }
    }catch{}
  }
  return entry;
}

// Prober with referrer fallback + tier classification
async function probe(entry, budget){
  const referers = [...new Set([entry.referer||'', '', entry.url.split('/')[2]])].filter(Boolean);
  let lastStatus=0; let lastType='';
  for(const ref of referers){
    if(budget.remaining()<1) break;
    if(!budget.spend('probe:'+entry.url.slice(0,40))) break;
    try{
      const h={ 'User-Agent':entry.userAgent||UA, 'Accept':'*/*' };
      if(ref) h['Referer']=ref;
      const res = await fetch(entry.url,{method:'HEAD',headers:h,redirect:'follow',signal:AbortSignal.timeout(7000)});
      lastStatus=res.status; lastType=(res.headers.get('content-type')||'').toLowerCase();
      if(res.status>=200&&res.status<300){
        if(/video\/|audio\/|application\/vnd\.apple\.mpegurl|application\/dash\+xml|application\/x-mpegurl/i.test(lastType))
          return {tier:0, reason:'video-content'};
        // HEAD sometimes lacks body; do a tiny GET sample
        if(budget.remaining()>1 && budget.spend('probe2:'+entry.url.slice(0,40))){
          const g = await fetch(entry.url,{headers:h,redirect:'follow',signal:AbortSignal.timeout(7000)});
          if(g.ok){
            const head=(await g.text()).slice(0,800);
            if(/#EXTM3U|#EXT-X|m3u8|\.mpd|<MPD/i.test(head)) return {tier:1,reason:'hls-text'};
            if(/video/i.test((g.headers.get('content-type')||''))) return {tier:0,reason:'video-get'};
          }
        }
      }
    }catch(e){ lastStatus=0; }
  }
  // Tier 2 = unconfirmed (may be referrer-gated). Never hard-drop.
  if(lastStatus===403||lastStatus===401) return {tier:2,reason:'auth-gated'};
  return {tier:2,reason:'unprobed'};
}

// EpicSport crawl (multi-mirror failover) -------------------------------------
async function scrapeEpic(env, budget, results, epicEmptyMatches){
  const {host,cookie}=await authenticate(budget);
  const bases = (host?[host]:[]) .concat(MIRRORS);
  let hit=false;
  for(const base of bases){
    const targets=new Set();
    for(const cat of CATEGORY_PATHS){
      const pageUrl = cat?`${base}/${cat}`:base;
      const res = await fetchDocument(pageUrl, base, budget, cookie);
      if(!res) continue;
      if(res.status>=300) continue;
      let html=''; try{html=await res.text();}catch{}
      if(!html||html.length<400) continue;
      for(const l of matchLinks(html,pageUrl)) targets.add(l);
      if(targets.size>=24) break;
    }
    if(targets.size===0) continue;
    const todo=[...targets].filter(u=>!isKnownFresh(u)).slice(0, Number(env.MAX_MATCHES)||14);
    const visited=new Set(); const pending=[];
    for(const playUrl of todo){
      if(budget.remaining()<=PROBE_RESERVE+SECONDARY_RESERVE) break;
      const size0=results.size;
      const res=await fetchDocument(playUrl, base, budget, cookie);
      if(!res) continue;
      if(res.status>=300) continue;
      let html=''; try{html=await res.text();}catch{}
      const ctx={ siteName:'EpicSport', country:'', meta:{matchTitle:''}, results, visited, pending,
                 recurse:(u)=>{ if(!ctx.visited.has(u)&&ctx.results.size<60){ ctx.visited.add(u); ctx.pending.push(fetchDocument(u,playUrl,budget,cookie).then(r=>{ if(r&&r.status<300){ return r.text().then(t=>{ const c={...ctx,results}; extractFromPage(t,u,1,c); }).catch(()=>{});} })); } },
               };
      const match=extractMatch(html,playUrl);
      ctx.meta.matchTitle = match.live?'[LIVE] ':'';
      ctx.meta.matchTitle += match.title;
      extractFromPage(html,playUrl,0,ctx);
      const gained = results.size-size0;
      MEMORY.pageYield.set(playUrl, gained);
      if(gained===0 && epicEmptyMatches && match.title){
        const mk = matchKey(match.title);
        if(mk) epicEmptyMatches.set(mk, { title:(match.live?'[LIVE] ':'')+match.title, league:match.league, teams:match.teams });
      }
    }
    if(pending.length) await Promise.race([Promise.allSettled(pending),new Promise(r=>setTimeout(r,9000))]);
    if(results.size>0){ hit=true; break; }
  }
  return hit;
}

// Secondary sweep -------------------------------------------------------------
async function scrapeSecondarySites(results, budget){
  const n = Math.max(SECONDARY_MIN_PER_RUN, Math.min(budget.remaining()-PROBE_RESERVE, SECONDARY_MAX));
  const targets=pickNextSites(Math.min(n, budget.remaining()-PROBE_RESERVE));
  const stats={contacted:0,yielded:0,dead:0};
  const visited=new Set(); const pending=[];
  for(const site of targets){
    if(results.size>=60) break;
    if(budget.remaining()<=PROBE_RESERVE) break;
    stats.contacted++;
    const size0=results.size;
    let ok=false;
    try{
      const res=await fetchDocument(site.url,'',budget);
      if(!res){
        if(budget.remaining()<=PROBE_RESERVE) break;
        stats.dead++; MEMORY.siteDead.set(site.name,Date.now()+DEAD_COOLDOWN_MS);
        continue;
      }
      if(res.status>=300){ ok=true; continue; }
      let html=''; try{html=await res.text();}catch{}
      if(!html||html.length<400){ ok=true; continue; }
      const match=extractMatch(html,site.url);
      const ctx={ siteName:site.name, country:site.region||'', meta:{matchTitle:(match.live?'[LIVE] ':'')+match.title}, results, visited, pending,
        recurse:(u)=>{ if(!ctx.visited.has(u)&&ctx.results.size<60){ ctx.visited.add(u); ctx.pending.push(fetchDocument(u,site.url,budget).then(r=>{ if(r&&r.status<300){ return r.text().then(t=>{ extractFromPage(t,u,1,{...ctx}); }).catch(()=>{});} })); } },
      };
      extractFromPage(html,site.url,0,ctx);
      ok=true;
    }catch{ /* skip */ }
    const gained=results.size-size0;
    if(ok&&gained>0){ stats.yielded++; MEMORY.siteDead.delete(site.name); MEMORY.siteScore.set(site.name,(MEMORY.siteScore.get(site.name)||0)+gained); MEMORY.siteWins.set(site.name,(MEMORY.siteWins.get(site.name)||0)+1); }
    else if(ok){ /* soft dead: no yield */ MEMORY.siteDead.set(site.name,Date.now()+DEAD_COOLDOWN_MS*0.5); }
    else { stats.dead++; MEMORY.siteDead.set(site.name,Date.now()+DEAD_COOLDOWN_MS); }
  }
  if(pending.length) await Promise.race([Promise.allSettled(pending),new Promise(r=>setTimeout(r,9000))]);
  return stats;
}

// Main cycle ------------------------------------------------------------------
async function runCycle(env){
  const freshWindowMs=STAND_DOWN_MS;
  const dueNow=pickNextSites(SECONDARY_MIN_PER_RUN).length;
  if(MEMORY.lastIngest&&MEMORY.lastAdded>0&&Date.now()-MEMORY.lastIngest<freshWindowMs&&dueNow===0){
    return {scraped:0,alive:0,ingest:0,body:'stand-down (pool fresh, all cooldowns)',source:'none',secondaryStats:null};
  }

  const budget=newCycleBudget();
  const results=new Map();
  const epicEmptyMatches=new Map();

  const epicHit = await scrapeEpic(env, budget, results, epicEmptyMatches);
  const secondaryStats = await scrapeSecondarySites(results, budget);

  let found=[...results.values()];
  const source = epicHit?'epic+secondary':(found.length>0?'secondary':'none');

  // Merge empty EpicSport match metadata into matching secondary streams,
  // deduplicate by URL and by (matchKey + stream host/path), and keep all new ones.
  const seen=new Set(); const seenMatchStream=new Set(); const norm=[];
  for(const rawEntry of found){
    let e = rawEntry;
    let u=e.url; let hostPath='';
    try{ const p=new URL(u); p.hash=''; u=p.toString(); hostPath=p.host+p.pathname; }catch{ hostPath=u; }
    if(!isStreamUrl(u)) continue;

    const mk = matchKey(e.title, e.group);
    const epicMatch = mk ? epicEmptyMatches.get(mk) : null;
    if(epicMatch){
      e = {
        ...e,
        title: epicMatch.title || e.title,
        logo: (!e.logo && epicMatch.league && epicMatch.teams?.[0]) ? `${epicMatch.league}|${slugify(epicMatch.teams[0])}` : e.logo,
        group: (!e.group && epicMatch.teams?.[0]) ? epicMatch.teams[0] : e.group,
        tvgId: (!e.tvgId && epicMatch.league && epicMatch.teams?.[0]) ? `${slugify(epicMatch.league)}.${slugify(epicMatch.teams[0])}${epicMatch.teams[1]?'.v.'+slugify(epicMatch.teams[1]):''}` : e.tvgId,
      };
    }

    const msKey = mk ? `${mk}|${hostPath}` : '';
    if(seen.has(u) || (msKey && seenMatchStream.has(msKey))) continue;
    seen.add(u);
    if(msKey) seenMatchStream.add(msKey);
    norm.push({...e,url:u});
  }
  found=norm;

  if(found.length===0) return {scraped:0,alive:0,ingest:0,body:'nothing to ingest',source,secondaryStats};

  // Resolve (HLS variant + clearkey) for top candidates
  const entries=found.slice(0, Number(env.MAX_ENTRIES)||40);
  for(const e of entries){ if(budget.remaining()<=PROBE_RESERVE) break; await resolveStream(e,budget); }

  // Probe + tier
  const scored=[];
  for(const e of entries){
    if(budget.remaining()<=3) { scored.push({e,tier:2}); continue; }
    const p=await probe(e,budget);
    scored.push({e,...p});
  }
  // sort: tier 0 first, then 1, then 2; within tier, clearkey carriers first
  scored.sort((a,b)=> (a.tier-b.tier) || ((b.e.clearkey?1:0)-(a.e.clearkey?1:0)) );
  let alive=scored.filter(s=>s.tier<2).map(s=>s.e).slice(0, Number(env.MAX_PROBES)||30);
  if(alive.length===0 && scored.length>0) alive=scored.slice(0,5).map(s=>s.e);
  if(alive.length===0) return {scraped:found.length,alive:0,ingest:0,body:'nothing survived probe',source,secondaryStats};

  // Ingest (reserved 1 of the 50)
  try{
    const res=await fetch(env.RENDER_INGEST_URL,{ method:'POST',
      headers:{'Content-Type':'application/json','x-worker-secret':env.WORKER_SECRET||''},
      body:JSON.stringify({entries:alive}), signal:AbortSignal.timeout(15000)
    });
    const body=await res.text();
    let parsed=null; try{parsed=JSON.parse(body);}catch{}
    if(res.ok&&parsed) updateMemoryFromResponse(parsed,source);
    return {scraped:found.length,alive:alive.length,ingest:res.status,body,source,secondaryStats};
  }catch(e){
    return {scraped:found.length,alive:alive.length,ingest:0,body:`ingest failed: ${e&&e.message}`,source,secondaryStats};
  }
}

export default {
  async scheduled(event, env, ctx){
    ctx.waitUntil((async()=>{
      try{
        const r=await runCycle(env);
        const extra=r.secondaryStats?` secondary=${JSON.stringify(r.secondaryStats)} src=${r.source||'none'}`:'';
        console.log(`[SCOUT] scraped=${r.scraped} alive=${r.alive} ingest=${r.ingest} ${r.body}${extra}`);
      }catch(e){ console.error('[SCOUT] cycle failed:',e&&e.message); }
    })());
  },
  async fetch(request, env){
    const url=new URL(request.url);
    if(url.pathname==='/run'){
      if(!env.WORKER_SECRET||request.headers.get('x-worker-secret')!==env.WORKER_SECRET){
        return new Response('Unauthorized',{status:401});
      }
      try{
        const r=await runCycle(env);
        const extra=r.secondaryStats?` | secondary=${JSON.stringify(r.secondaryStats)} src=${r.source||'none'}`:'';
        return new Response(`scraped=${r.scraped} alive=${r.alive} ingest=${r.ingest} ${r.body}${extra}`,{headers:{'Content-Type':'text/plain'}});
      }catch(e){
        return new Response(`error: ${e&&e.message}`,{status:500,headers:{'Content-Type':'text/plain'}});
      }
    }
    return new Response('streamhunt-scout: only cron + /run',{status:404});
  }
};

export { runCycle, scrapeEpic, scrapeSecondarySites, extractPayloads, probe, resolveStream, pickNextSites, SPORTS_STREAMING_WEBSITES, extractMatch };
