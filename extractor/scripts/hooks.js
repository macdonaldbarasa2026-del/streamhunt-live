(() => {
  const out = { manifests: [], requests: [], rtc: false, notes: [] };
  window.__cap = out;

  const push = (u, kind) => {
    if (!u) return;
    const s = String(u);
    if (/\.m3u8(\?|$)|\.mpd(\?|$)/i.test(s)) {
      if (!out.manifests.includes(s)) out.manifests.push(s);
    }
    out.requests.push({ kind, url: s, t: Date.now() });
  };

  // hls.js — the highest-yield hook in the whole scene
  const t1 = setInterval(() => {
    const H = window.Hls;
    if (H && H.prototype && !H.prototype.__cap) {
      const o = H.prototype.loadSource;
      H.prototype.loadSource = function (u) { push(u, 'hls.loadSource'); return o.call(this, u); };
      H.prototype.__cap = 1; out.notes.push('hls hooked');
    }
  }, 150);

  // dash.js
  const t2 = setInterval(() => {
    const D = window.dashjs && window.dashjs.MediaPlayer;
    if (D && D.prototype && !D.prototype.__cap) {
      const o = D.prototype.attachSource;
      if (o) { D.prototype.attachSource = function (u) { push(u, 'dash.attachSource'); return o.apply(this, arguments); }; }
      D.prototype.__cap = 1; out.notes.push('dash hooked');
    }
  }, 300);

  // raw network
  const of = window.fetch;
  if (of) window.fetch = function (i) { try { push(typeof i === 'string' ? i : i && i.url, 'fetch'); } catch (e) {} return of.apply(this, arguments); };
  const ox = XMLHttpRequest.prototype.open;
  XMLHttpRequest.prototype.open = function (m, u) { push(u, 'xhr'); return ox.apply(this, arguments); };

  // media src
  const d = Object.getOwnPropertyDescriptor(HTMLMediaElement.prototype, 'src');
  if (d && d.set) Object.defineProperty(HTMLMediaElement.prototype, 'src', {
    set(v) { push(v, 'media.src'); return d.set.call(this, v); }, get: d.get,
  });

  // webrtc
  const RTC = window.RTCPeerConnection;
  if (RTC) {
    window.RTCPeerConnection = function () { out.rtc = true; out.notes.push('webrtc created'); return new RTC(...arguments); };
    window.RTCPeerConnection.prototype = RTC.prototype;
  }

  window.__capDump = () => JSON.stringify(out, null, 2);
  setTimeout(() => { clearInterval(t1); clearInterval(t2); }, 60000);
})();