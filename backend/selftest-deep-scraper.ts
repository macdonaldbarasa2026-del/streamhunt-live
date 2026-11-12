import { deepHarvest, unwrapRedirect, stripTracking, classifyStream } from './deep-scraper';

const target = 'https://cdn.example.com/live/stream1/index.m3u8?token=abc123';

const b64 = Buffer.from(target).toString('base64');
const b64x2 = Buffer.from(b64).toString('base64');
const xorKey = 'SecureKey123!';
const keyXorB64 = Buffer.from(
  Array.from(target).map((c, i) => c.charCodeAt(0) ^ xorKey.charCodeAt(i % xorKey.length))
).toString('base64');
const byteXorKey = 0x3f;
const hexBlob = Buffer.from(
  Array.from(target).map((c) => c.charCodeAt(0) ^ byteXorKey)
).toString('hex');
const packedJs =
  "eval(function(p,a,c,k,e,d){while(c--)if(k[c])p=p.replace(new RegExp('\\\\b'+c.toString(a)+'\\\\b','g'),k[c]);return p}" +
  "('1?2=3',36,4,'|https://cdn.example.com/live/stream1/index.m3u8|token|abc123'.split('|'),0,{}))";

const html = [
  `<a href="${target}">direct</a>`,
  `var u = atob('${b64}');`,
  `var u2 = atob('${b64x2}');`,
  `location.href = decodeURIComponent('${encodeURIComponent(target)}');`,
  `var hx = '${Array.from(target).map((c) => '\\x' + c.charCodeAt(0).toString(16).padStart(2, '0')).join('')}';`,
  `var un = '${Array.from(target).map((c) => '\\u' + c.charCodeAt(0).toString(16).padStart(4, '0')).join('')}';`,
  `var j = "https:\\/\\/cdn.example.com\\/live\\/stream1\\/index.m3u8?token=abc123";`,
  `var r = '${target.split('').reverse().join('')}';`,
  `var s = String.fromCharCode(${target.split('').map((c) => c.charCodeAt(0)).join(',')});`,
  `var encrypted = "${keyXorB64}"; var decryptionKey = "${xorKey}";`,
  `var payload = "${hexBlob}";`,
  packedJs,
  `var piped = 'https://piped.example.net/hls/two.m3u8?e=1|user-agent=TestUA/1.0|referer=0';`,
  `<iframe src="//rel.example.org/embed/index.m3u8"></iframe>`,
  `<a href="https://www.google.com/url?q=${encodeURIComponent('https://hidden.example.com/live/x.m3u8')}&utm_source=x">redirect</a>`
].join('\n');

const t0 = Date.now();
const found = deepHarvest(html, 'https://page.example.com/watch/1');
const ms = Date.now() - t0;

const byUrl = new Map(found.map((s) => [s.url, s]));
const chainsOf = (needle: string): string[] =>
  [...found.filter((s) => s.url.includes(needle)).flatMap((s) => s.chains)];

const failures: string[] = [];
const expectChain = (name: string, needle: string, chain: string) => {
  const chains = chainsOf(needle);
  if (!chains.some((c) => c === chain || c.startsWith(chain + '>') || c.includes('>' + chain))) {
    failures.push(`${name}: missing chain '${chain}' (got: ${chains.join(', ') || 'none'})`);
  }
};

const direct = byUrl.get(target);
if (!direct || direct.kind !== 'hls' || !direct.chains.includes('raw')) failures.push('raw url missing');

expectChain('base64', target, 'base64');
expectChain('base64x2', target, 'base64>base64-bare');
expectChain('percent', target, 'percent');
expectChain('hex-escape', target, 'hex-escape');
expectChain('unicode-escape', target, 'unicode-escape');
expectChain('json-escape', 'https://cdn.example.com', 'json-escape');
expectChain('reverse', target, 'reverse');
expectChain('fromcharcode', target, 'fromcharcode');
expectChain('key-xor', target, 'key-xor');
expectChain('xor-blob', target, 'hex-blob>xor-0x3f');
expectChain('packer', target, 'packer');

const piped = [...byUrl.keys()].find((u) => u.startsWith('https://piped.example.net/'));
if (!piped) failures.push('piped url missing');
const pipedEntry = piped ? byUrl.get(piped) : undefined;
if (pipedEntry && pipedEntry.userAgent !== 'TestUA/1.0') failures.push(`piped UA lost: '${pipedEntry.userAgent}'`);

if (!byUrl.has('https://rel.example.org/embed/index.m3u8')) failures.push('relative // url missing');
if (!byUrl.has('https://hidden.example.com/live/x.m3u8')) failures.push('google redirect unwrap missing');

const stripped = stripTracking('https://x.com/a.m3u8?utm_source=y&id=2');
if (!stripped.includes('id=2') || stripped.includes('utm_source')) failures.push(`stripTracking: ${stripped}`);
if (unwrapRedirect('https://www.google.com/url?q=https%3A%2F%2Fz.com%2Fa.m3u8') !== 'https://z.com/a.m3u8') failures.push('unwrapRedirect direct call');
if (classifyStream('http://h/x/play.php?id=9') !== 'player') failures.push('classifyStream player');

console.log(`deepHarvest: ${found.length} unique stream urls in ${ms}ms`);
for (const s of found) console.log(`  [${s.kind}] (${s.chains.join(',')}) ${s.url} ua=${s.userAgent || '-'} ref=${s.referer || '-'}`);

if (failures.length) {
  console.error('\nSELFTEST FAILED:');
  for (const f of failures) console.error('  ✗ ' + f);
  process.exit(1);
}
console.log('\nSELFTEST PASSED');
