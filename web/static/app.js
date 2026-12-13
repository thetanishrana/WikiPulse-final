'use strict';
/* WikiPulse front end. Story titles come from Wikipedia, so they are untrusted: every element is built with
   createElement/textContent and links are checked; no raw HTML is ever injected. */
(() => {
  const REFRESH_MS = 15000;
  const WINDOWS = [[1, '1 hour'], [6, '6 hours'], [24, '24 hours']];
  const NARROW = window.matchMedia('(max-width: 980px)');
  const $ = (id) => document.getElementById(id);
  const params = new URLSearchParams(location.search);

  /* ---------- tiny DOM helpers ---------- */
  function h(tag, attrs, ...kids) {
    const el = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k === 'class') el.className = v;
      else if (k === 'text') el.textContent = v;
      else if (k === 'data') Object.assign(el.dataset, v);
      else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
      else el.setAttribute(k, v === true ? '' : String(v));
    }
    for (const kid of kids.flat()) {
      if (kid == null || kid === false) continue;
      el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
    }
    return el;
  }
  function svg(tag, attrs, ...kids) {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs || {})) if (v != null) el.setAttribute(k, String(v));
    for (const kid of kids.flat()) if (kid != null) el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
    return el;
  }
  const safeHref = (u) => {
    try {
      const x = new URL(u);
      if (x.protocol === 'https:' && (x.hostname.endsWith('.wikipedia.org') || x.hostname === 'www.wikidata.org')) return x.href;
    } catch (_) { /* fall through */ }
    return null;
  };
  const clear = (el) => el.replaceChildren();

  /* ---------- state ---------- */
  const state = {
    data: null, receivedAt: 0, error: false,
    win: WINDOWS.some(([x]) => x === Number(params.get('win'))) ? Number(params.get('win')) : 24,
    langs: new Set((params.get('lang') || '').split(',').filter((x) => /^[a-z]{2,3}$/.test(x))),
    hide: params.get('routine') !== 'show',
    query: (params.get('q') || '').slice(0, 80),
    sel: params.get('s'),
    known: null,
  };

  function syncUrl() {
    const p = new URLSearchParams();
    if (params.get('run')) p.set('run', params.get('run'));
    if (state.win !== 24) p.set('win', state.win);
    if (state.langs.size) p.set('lang', [...state.langs].join(','));
    if (!state.hide) p.set('routine', 'show');
    if (state.query) p.set('q', state.query);
    if (state.sel) p.set('s', state.sel);
    const qs = p.toString();
    history.replaceState(null, '', qs ? `?${qs}` : location.pathname);
  }

  /* ---------- time ---------- */
  const nowMs = () => Date.parse(state.data.generated) + (performance.now() - state.receivedAt);
  const ageMs = (iso) => nowMs() - Date.parse(iso);
  function ago(ms) {
    const m = ms / 60000;
    if (m < 1.5) return 'just now';
    if (m < 90) return `${Math.round(m)} min ago`;
    const hrs = m / 60;
    if (hrs < 36) return `${Math.round(hrs)} h ago`;
    return `${Math.round(hrs / 24)} d ago`;
  }

  /* ---------- filtering ---------- */
  const inWindow = (s) => ageMs(s.lastAlert) <= state.win * 3600000;
  function visible() {
    const q = state.query.trim().toLowerCase();
    return state.data.stories.filter((s) => inWindow(s)
      && (!state.langs.size || s.languages.some((l) => state.langs.has(l)))
      && (!state.hide || !s.routine)
      && (!q || Object.values(s.titles).some((t) => t.toLowerCase().includes(q))));
  }

  /* ---------- pieces ---------- */
  function spark(timeline, cls) {
    const W = 120, H = 44, pad = 4;
    const v = timeline.map((p) => p.editors);
    const max = Math.max(...v, 1), n = v.length;
    const xs = (i) => (n === 1 ? W / 2 : pad + (i / (n - 1)) * (W - 2 * pad));
    const ys = (y) => H - pad - (y / max) * (H - 2 * pad);
    const pts = n === 1 ? [[pad + 6, H / 2], [W - pad - 6, H / 2]] : v.map((y, i) => [xs(i), ys(y)]);
    const line = pts.map(([x, y], i) => `${i ? 'L' : 'M'}${x.toFixed(1)} ${y.toFixed(1)}`).join('');
    const last = pts.length - 1;
    const area = n > 1 ? `${line}L${pts[last][0].toFixed(1)} ${H - pad}L${pts[0][0].toFixed(1)} ${H - pad}Z` : '';
    return svg('svg', { class: `spark ${cls || ''}`, viewBox: `0 0 ${W} ${H}`, 'aria-hidden': 'true', preserveAspectRatio: 'none' },
      area && svg('path', { class: 'area', d: area }),
      svg('path', { class: 'line', d: line }),
      svg('circle', { class: 'end', cx: pts[last][0], cy: pts[last][1], r: 2.8 }));
  }
  function badges(s) {
    const isNew = ageMs(s.firstSeen) < 3600000;
    return h('div', { class: 'badges' },
      isNew && h('span', { class: 'badge new', text: 'New' }),
      s.languages.length > 1 && h('span', { class: 'badge multi', text: `${s.languages.length} languages` }),
      s.languages.map((l) => h('span', { class: 'badge', text: l })));
  }
  const place = (s) => (s.country ? ` · ${s.country}` : '');

  function heroCard(s, i, maxHeat) {
    const fresh = state.known && !state.known.has(s.id);
    return h('button', { class: `card${i === 0 ? ' lead' : ''}${fresh ? ' fresh' : ''}`, type: 'button', data: { id: s.id },
        'aria-current': state.sel === s.id ? 'true' : null, onclick: () => select(s.id) },
      badges(s),
      h('div', { class: 'title', text: s.title }),
      h('div', { class: 'meta', text: `Last alert ${ago(ageMs(s.lastAlert))}${place(s)}` }),
      h('div', { class: 'stat' },
        h('div', { class: 'num' }, String(s.editors), h('small', { text: `people · ${s.edits} edits` })),
        spark(s.timeline)),
      meter(s.heat / maxHeat));
  }
  function meter(frac) {
    const bar = h('i');
    bar.style.width = `${Math.max(6, Math.round(frac * 100))}%`;
    return h('div', { class: 'meter', 'aria-hidden': 'true' }, bar);
  }
  function row(s, rank, maxHeat) {
    const fresh = state.known && !state.known.has(s.id);
    const el = h('button', { class: `row${fresh ? ' fresh' : ''}`, type: 'button', data: { id: s.id },
        'aria-current': state.sel === s.id ? 'true' : null, onclick: () => select(s.id) },
      h('span', { class: 'rank', text: String(rank) }),
      h('div', {},
        h('div', { class: 'title', text: s.title }),
        h('div', { class: 'meta' }, badges(s), h('span', { text: `${ago(ageMs(s.lastAlert))}${place(s)}` }))),
      h('div', { class: 'people' }, h('b', { text: String(s.editors) }), h('span', { text: 'people' })),
      spark(s.timeline));
    el.style.setProperty('--h', String(Math.min(1, s.heat / maxHeat).toFixed(2)));
    return el;
  }

  /* A true time axis: fixed-size time buckets (15 minutes up to 1 day), empty stretches shown as zero. A story that
     lasts all day gets wider buckets so the chart never has more than 16 bars. */
  const BUCKET_STEPS = [1, 2, 4, 8, 12, 24, 48, 96];          // in 15-minute units
  function buckets(timeline) {
    const base = 15 * 60000;
    const t0 = Date.parse(timeline[0].t), t1 = Date.parse(timeline[timeline.length - 1].t);
    const k = BUCKET_STEPS.find((x) => Math.floor((t1 - t0) / (base * x)) + 1 <= 16) || 96;
    const size = base * k, n = Math.floor((t1 - t0) / size) + 1;
    const out = Array.from({ length: n }, (_, i) => ({ t: new Date(t0 + i * size).toISOString(), editors: 0, edits: 0, k }));
    for (const p of timeline) {
      const b = out[Math.floor((Date.parse(p.t) - t0) / size)];
      b.editors = Math.max(b.editors, p.editors); b.edits = Math.max(b.edits, p.edits);
    }
    return out;
  }
  const spanLabel = (k) => (k === 1 ? '15-minute window' : k < 4 ? `${k * 15}-minute stretch` : `${(k * 15) / 60}-hour stretch`);
  function bars(full) {
    const timeline = buckets(full), k = timeline[0].k, n = timeline.length;
    const W = 360, H = 104, top = 16;
    const max = Math.max(...timeline.map((p) => p.editors), 1);
    const slot = (W - 12) / n, bw = Math.max(4, Math.min(40, slot - 5));
    const root = svg('svg', { class: 'bars', viewBox: `0 0 ${W} ${top + H + 22}`, role: 'img',
      'aria-label': `People editing in each ${spanLabel(k)}` });
    const label = (i, anchor, text) => root.append(svg('text', { x: anchor === 'start' ? 6 : anchor === 'end' ? W - 6 : 6 + i * slot + slot / 2, y: top + H + 16, 'text-anchor': anchor }, text));
    timeline.forEach((p, i) => {
      const x = 6 + i * slot + (slot - bw) / 2, bh = p.editors ? Math.max(3, (p.editors / max) * H) : 1.5;
      root.append(svg('rect', { class: 'bar', x, y: top + H - bh, width: bw, height: bh, rx: Math.min(4, bw / 2), 'fill-opacity': p.editors ? null : 0.3 },
        svg('title', {}, p.editors ? `${k > 1 ? 'Up to ' : ''}${p.editors} people, ${p.edits} edits, ${spanLabel(k)} starting ${p.t.slice(11, 16)} UTC` : `Quiet: ${spanLabel(k)} starting ${p.t.slice(11, 16)} UTC`)));
      if (p.editors && n <= 16 && slot > 15) root.append(svg('text', { class: 'val', x: x + bw / 2, y: top + H - bh - 5, 'text-anchor': 'middle' }, String(p.editors)));
    });
    if (k === 1) {
      const every = n > 10 ? 3 : n > 6 ? 2 : 1;
      timeline.forEach((p, i) => { if (i % every === 0) label(i, 'middle', p.t.slice(11, 16)); });
    } else {
      const hrs = (p) => `${Math.round(ageMs(p.t) / 3600000)} h ago`;
      label(0, 'start', hrs(timeline[0]));
      if (n > 4) label(Math.floor(n / 2), 'middle', hrs(timeline[Math.floor(n / 2)]));
      label(n - 1, 'end', 'now');
    }
    return root;
  }
  function why(s) {
    const usual = s.normalEdits < 1 ? 'less than one edit' : `about ${Math.round(s.normalEdits)} edit${Math.round(s.normalEdits) === 1 ? '' : 's'}`;
    const times = Math.round(s.edits / Math.max(s.normalEdits, 0.5));
    return h('div', { class: 'why' }, h('b', { text: 'Why this alerted. ' }),
      `${s.editors} different people made ${s.edits} edits within 15 minutes. A usual quarter-hour for this page is ${usual}${times >= 3 ? `, so this is about ${times}× more than normal` : ''}.`);
  }
  function links(s) {
    const items = s.languages.map((l) => [l, s.titles[l], safeHref(s.urls[l])]);
    if (s.wikidata) items.push(['Wikidata', s.wikidata, safeHref(`https://www.wikidata.org/wiki/${encodeURIComponent(s.wikidata)}`)]);
    return h('div', { class: 'links' }, items.filter((x) => x[2]).map(([tag, label, href]) =>
      h('a', { href, target: '_blank', rel: 'noopener noreferrer' }, h('span', { text: tag.toUpperCase() }), h('em', { text: label }), h('span', { 'aria-hidden': 'true', text: '↗' }))));
  }
  function detail(s) {
    const el = $('detail');
    clear(el);
    if (!s) { el.append(h('div', { class: 'empty' }, h('b', { text: 'Pick a story' }), 'Select a story to see why it alerted.')); return; }
    el.append(badges(s), h('h3', { text: s.title }),
      h('div', { class: 'meta', text: `Last alert ${ago(ageMs(s.lastAlert))}${place(s)} · first seen ${ago(ageMs(s.firstSeen))}` }),
      h('div', { class: 'facts' },
        h('div', {}, h('b', { text: String(s.editors) }), h('span', { text: 'people editing' })),
        h('div', {}, h('b', { text: String(s.edits) }), h('span', { text: 'edits in 15 min' })),
        h('div', {}, h('b', { text: String(s.windows) }), h('span', { text: 'alert windows' }))),
      why(s),
      h('div', { class: 'chart-title', text: 'People editing over time (the most at once, per bar)' }), bars(s.timeline),
      h('div', { class: 'chart-title', text: 'Read it on Wikipedia' }), links(s));
  }

  /* ---------- render ---------- */
  function renderLive() {
    const live = $('live'), text = $('liveText');
    if (!state.data) { live.dataset.state = state.error ? 'error' : 'loading'; text.textContent = state.error ? 'Cannot reach the server' : 'Connecting…'; return; }
    const age = Math.max(0, Math.round((performance.now() - state.receivedAt) / 1000));
    if (state.error) { live.dataset.state = 'error'; text.textContent = `Connection lost · data from ${age < 90 ? `${age} s` : `${Math.round(age / 60)} min`} ago`; return; }
    if (!state.data.live) { live.dataset.state = 'replay'; text.textContent = `Replay · ${state.data.run}`; return; }
    // The detector reports in every few seconds with the newest edit it has read. Alerts can be rare, so their silence
    // proves nothing; a detector that has gone quiet, or edits that stopped arriving, does.
    const h = state.data.health;
    if (h && h.detectorAt) {
      const beatAge = ageMs(h.detectorAt), newest = h.newestEvent ? ageMs(h.newestEvent) : null;
      if (beatAge > h.staleDetectorSeconds * 1000) {
        live.dataset.state = 'stale';
        text.textContent = `Detector not responding · last seen ${ago(beatAge).replace(' ago', '')} ago`;
        return;
      }
      if (newest !== null && newest > h.staleEventMinutes * 60000) {
        live.dataset.state = 'stale';
        text.textContent = `No new edits for ${ago(newest).replace(' ago', '')} · pipeline may be down`;
        return;
      }
      live.dataset.state = age > 60 ? 'stale' : 'live';
      text.textContent = `Live · edits up to ${newest === null ? 'now' : ago(newest)} · ${state.data.alertWindows} alerts in 24 h`;
      return;
    }
    // No heartbeat (an older detector): fall back to alert silence. A long silence may mean the pipeline is down.
    const silent = state.data.lastAlert ? ageMs(state.data.lastAlert) > state.data.staleMinutes * 60000 : state.data.alertWindows === 0;
    if (silent) {
      live.dataset.state = 'stale';
      text.textContent = state.data.lastAlert ? `No alerts for ${ago(ageMs(state.data.lastAlert)).replace(' ago', '')} · pipeline may be down` : 'No alerts yet · pipeline may be down';
      return;
    }
    live.dataset.state = age > 60 ? 'stale' : 'live';
    text.textContent = `Live · updated ${age < 5 ? 'just now' : `${age} s ago`} · ${state.data.alertWindows} alerts in 24 h`;
  }
  function renderControls(hidden) {
    const w = $('win'); clear(w);
    for (const [hrs, label] of WINDOWS) {
      w.append(h('button', { type: 'button', text: label, 'aria-pressed': String(state.win === hrs),
        onclick: () => { state.win = hrs; syncUrl(); render(); } }));
    }
    const c = $('langs'); clear(c);
    for (const l of state.data.languages) {
      const n = state.data.stories.filter((s) => inWindow(s) && (!state.hide || !s.routine) && s.languages.includes(l)).length;
      c.append(h('button', { class: 'chip', type: 'button', 'aria-pressed': String(state.langs.has(l)),
        onclick: () => { state.langs.has(l) ? state.langs.delete(l) : state.langs.add(l); syncUrl(); render(); } },
        h('b', { text: l.toUpperCase() }), h('i', { text: String(n) })));
    }
    $('hidden').textContent = state.hide && hidden ? `(${hidden} hidden)` : '';
    $('routine').checked = state.hide;
  }
  function emptyState(none) {
    const box = h('div', { class: 'empty' });
    if (none) {
      box.append(h('b', { text: 'Quiet right now' }), `No alerts in the last ${state.data.hours} hours. When several people start editing the same article, it shows up here.`);
    } else {
      box.append(h('b', { text: 'No stories match these filters' }), 'Try a longer time window, or show routine pages.',
        h('div', {}, h('button', { type: 'button', text: 'Clear filters', onclick: () => {
          state.langs.clear(); state.query = ''; state.hide = true; state.win = 24; $('q').value = ''; syncUrl(); render(); } })));
    }
    return box;
  }
  function render() {
    renderLive();
    if (!state.data) return;
    const hidden = state.data.stories.filter((s) => inWindow(s) && s.routine).length;
    renderControls(hidden);
    const list = visible();
    if (!list.some((s) => s.id === state.sel)) state.sel = list[0] ? list[0].id : null;
    const maxHeat = Math.max(...list.map((s) => s.heat), 1);
    const active = document.activeElement && document.activeElement.dataset ? document.activeElement.dataset.id : null;

    const hero = $('hero'), feed = $('list');
    clear(hero); clear(feed);
    if (!list.length) {
      hero.append(emptyState(!state.data.stories.length));
      $('h-feed').textContent = 'All stories';
    } else {
      list.slice(0, 3).forEach((s, i) => hero.append(heroCard(s, i, maxHeat)));
      list.slice(3).forEach((s, i) => feed.append(row(s, i + 4, maxHeat)));
      $('h-feed').textContent = `All stories (${list.length})`;
    }
    detail(list.find((s) => s.id === state.sel) || null);
    state.known = new Set(state.data.stories.map((s) => s.id));
    if (active) { const again = [...document.querySelectorAll('[data-id]')].find((e) => e.dataset.id === active); if (again) again.focus({ preventScroll: true }); }
  }
  function select(id) {
    state.sel = id; syncUrl(); render();
    if (NARROW.matches) $('detail').scrollIntoView({ behavior: 'smooth', block: 'start' });
  }
  function skeleton() {
    const hero = $('hero'); clear(hero);
    for (let i = 0; i < 3; i++) hero.append(h('div', { class: 'skeleton', 'aria-hidden': 'true' }));
  }

  /* ---------- data ---------- */
  let inflight = false;
  async function load() {
    if (inflight) return;
    inflight = true;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 10000);
    try {
      const run = params.get('run');
      const res = await fetch(`/api/stories?hours=24${run ? `&run=${encodeURIComponent(run)}` : ''}`, { signal: ctrl.signal, headers: { Accept: 'application/json' } });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      state.data = await res.json(); state.receivedAt = performance.now(); state.error = false;
      $('banner').hidden = true;
    } catch (_) {
      state.error = true;
      const b = $('banner');
      b.hidden = false; b.textContent = state.data ? 'Lost the connection. Showing the last data and retrying.' : 'Could not load stories. Retrying…';
    } finally { clearTimeout(timer); inflight = false; render(); }
  }

  /* ---------- theme ---------- */
  const THEMES = ['auto', 'light', 'dark'];
  function themeIcon(t) {
    const paths = { auto: 'M12 3a9 9 0 1 0 0 18V3z', light: 'M12 4V2m0 20v-2m8-8h2M2 12h2m13.7-5.7 1.4-1.4M4.9 19.1l1.4-1.4m0-11.4L4.9 4.9m14.2 14.2-1.4-1.4M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8z', dark: 'M20 14.5A8 8 0 0 1 9.5 4a8 8 0 1 0 10.5 10.5z' };
    return svg('svg', { viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 1.8, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, svg('path', { d: paths[t] }));
  }
  function applyTheme(t) {
    document.documentElement.dataset.theme = t;
    const b = $('theme'); clear(b); b.append(themeIcon(t));
    b.title = `Theme: ${t}. Click to change.`;
  }
  function initTheme() {
    let t = 'auto';
    try { const s = localStorage.getItem('wp-theme'); if (THEMES.includes(s)) t = s; } catch (_) { /* storage may be blocked */ }
    applyTheme(t);
    $('theme').addEventListener('click', () => {
      t = THEMES[(THEMES.indexOf(t) + 1) % THEMES.length]; applyTheme(t);
      try { localStorage.setItem('wp-theme', t); } catch (_) { /* ignore */ }
    });
  }

  /* ---------- start ---------- */
  function init() {
    initTheme();
    const q = $('q'); q.value = state.query;
    q.addEventListener('input', () => { state.query = q.value.slice(0, 80); syncUrl(); render(); });
    q.addEventListener('keydown', (e) => { if (e.key === 'Escape') { q.value = ''; state.query = ''; syncUrl(); render(); q.blur(); } });
    $('routine').addEventListener('change', (e) => { state.hide = e.target.checked; syncUrl(); render(); });
    document.addEventListener('keydown', (e) => {
      if (e.key === '/' && !/^(INPUT|TEXTAREA)$/.test(document.activeElement.tagName)) { e.preventDefault(); q.focus(); }
    });
    document.addEventListener('visibilitychange', () => { if (!document.hidden) load(); });
    skeleton(); renderLive();
    load();
    setInterval(() => { if (!document.hidden) load(); }, REFRESH_MS);
    setInterval(renderLive, 1000);
  }
  init();
})();
