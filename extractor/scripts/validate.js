(async () => {
  const [url, h] = process.argv.slice(2);
  const headers = JSON.parse(h || '{}');
  const fail = (m) => { console.log('FAIL', m); process.exit(1); };

  const r = await fetch(url, { headers });
  if (r.status !== 200) fail('manifest status ' + r.status);
  const body = await r.text();
  if (!body.startsWith('#EXTM3U')) fail('not a playlist');

  const seg = body.split('\n').find(l => l && !l.startsWith('#'));
  if (!seg) fail('no segment line');

  const abs = new URL(seg, url).href;
  const s = await fetch(abs, { headers });
  if (s.status !== 200) fail('segment status ' + s.status);

  const buf = await s.arrayBuffer();
  if (buf.byteLength < 1000) fail('segment too small: ' + buf.byteLength);
  console.log('OK', buf.byteLength, 'bytes');
})();