const { chromium } = require('playwright-extra');
const stealth = require('puppeteer-extra-plugin-stealth')();
const fs = require('fs'), path = require('path');
chromium.use(stealth);

(async () => {
  const [parent, embed, outDir] = process.argv.slice(2);
  fs.mkdirSync(outDir, { recursive: true });
  const ctx = await chromium.launchPersistentContext(path.join(outDir, 'profile'), {
    headless: false, locale: 'pt-BR', viewport: { width: 1366, height: 768 },
    recordHar: { path: path.join(outDir, 'capture.har'), content: 'embed' },
  });
  await ctx.addInitScript({ path: path.join(__dirname, 'hooks.js') });

  const page = ctx.pages()[0] || await ctx.newPage();
  const seen = [];
  page.on('response', r => {
    const u = r.url();
    if (/\.m3u8(\?|$)|\.mpd(\?|$)/i.test(u)) seen.push({ url: u, status: r.status(), t: Date.now() });
  });

  await page.goto(parent, { waitUntil: 'domcontentloaded' }).catch(() => {});
  await page.waitForTimeout(2500);
  await page.goto(embed, { waitUntil: 'domcontentloaded', referer: parent }).catch(() => {});

  for (let i = 0; i < 3; i++) {
    await page.evaluate(() => {
      const v = document.querySelector('video');
      if (v) { v.muted = true; v.play().catch(() => {}); }
      document.querySelectorAll('iframe').forEach(f => { try { f.contentWindow.postMessage('play', '*'); } catch (e) {} });
    }).catch(() => {});
    await page.waitForTimeout(4000);
  }

  const hooks = await page.evaluate(() => (window.__capDump ? window.__capDump() : '{}')).catch(() => '{}');
  const cookies = await ctx.cookies();
  fs.writeFileSync(path.join(outDir, 'hooks.json'), hooks);
  fs.writeFileSync(path.join(outDir, 'cookies.json'), JSON.stringify(cookies, null, 2));
  fs.writeFileSync(path.join(outDir, 'responses.json'), JSON.stringify(seen, null, 2));
  fs.writeFileSync(path.join(outDir, 'urls.txt'), [parent, embed].join('\n'));

  await ctx.close();
  console.log('done ->', outDir, '| manifests:', seen.length);
})();