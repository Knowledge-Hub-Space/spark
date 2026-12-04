/* Engine dùng chung cho các trang kiến trúc chuyển động. Mỗi trang định nghĩa SPEC trong arch/<tên>.js.
   SPEC = {title, lead, W, H, groups, nodes, edges, options:[{id,label,on}], scenarios:[{id,label,build(opts)}]}
   build trả về {E, lab, dim, init}; mọi thứ là hàm của thời gian T nên tua được. */
const NS = 'http://www.w3.org/2000/svg';
const sv = (tag, a = {}, ...kids) => { const e = document.createElementNS(NS, tag); for (const k in a) e.setAttribute(k, a[k]); kids.forEach(c => e.append(c)); return e; };
const COL = {v4: 'var(--v4)', ctl: 'var(--sky)', data: 'var(--mint)', meta: 'var(--honey)', res: 'var(--ink)', fail: 'var(--coral)'};
const KC = Object.assign({client: 'var(--mint)', drv: 'var(--lilac)', exe: 'var(--honey)', store: 'var(--store)', st: 'var(--pink)'}, SPEC.kc || {});

/* Bảng dữ liệu SuperMart (đúng như 03-core-flow mục 0.1 và các lab). */
const OR = [[1, 'S1', 'Sua', 10, '2026-10-02', 0], [2, 'S2', 'Banh', 5, '2026-10-03', 0], [3, 'S1', 'Sua', 20, '2026-09-15', 0], [4, 'S3', 'Sua', 7, '2026-10-05', 0],
  [9, 'S4', 'Sua', 12, '2026-10-10', 1], [10, 'S1', 'Sua', 15, '2026-10-11', 1], [11, 'S2', 'Nuoc', 3, '2026-08-01', 1], [12, 'S3', 'Banh', 11, '2026-10-12', 1],
  [5, 'S2', 'Sua', 8, '2026-10-06', 2], [6, 'S1', 'Banh', 6, '2026-10-07', 2], [7, 'S4', 'Banh', 9, '2026-10-08', 2], [8, 'S3', 'Nuoc', 4, '2026-10-09', 2]];
const ordRows = fileFmt => OR.map((r, i) => [i === 0 || OR[i - 1][5] !== r[5] ? fileFmt(r[5]) : '', r[0], r[1], r[2], r[3].toFixed(1), r[4], r[4] < '2026-10-01' ? 'ngoài quý, bị loại' : '']);
const TBL = {
  orders: {name: 'orders: 3 file Parquet, 12 hóa đơn', cols: ['File → partition', 'order_id', 'store_id', 'product_id', 'amount', 'order_date', 'ghi chú'], rows: ordRows(p => `part-${p} → P${p}`)},
  ordersS: {name: 'orders: 3 file JSON ghi lần lượt (streaming), 12 hóa đơn', cols: ['File → partition', 'order_id', 'store_id', 'product_id', 'amount', 'order_date', 'ghi chú'], rows: ordRows(p => `batch${p}.json → P${p}`)},
  stores: {name: 'stores: 1 file, 4 dòng', cols: ['store_id', 'region'], rows: [['S1', 'Bac'], ['S2', 'Bac'], ['S3', 'Nam'], ['S4', 'Nam']]},
  jsO: {name: 'orders của thí nghiệm join_switch.py: 4 dòng (2 partition)', cols: ['order_id', 'store_id', 'amount'], rows: [[1, 'S1', '10.0'], [2, 'S2', '5.0'], [3, 'S3', '7.0'], [4, 'S4', '8.0']]},
  state: {name: 'sổ state sau 3 batch (giá trị đã đo ở kết quả)', cols: ['region (khóa)', 'tổng amount'], rows: [['Bac', '44.0'], ['Nam', '43.0']]}
};
const NODES = SPEC.nodes, EDGES = SPEC.edges;
const v4x = (o, badges) => o.v4 ? {badges, ribbon: 'SPARK 4.x'} : {badges: [], ribbon: ''};
function mk() { const E = []; const f = (t, d, edge, label, kind, o = {}) => { E.push({t, d, edge, label, kind, ...o}); return t + d; }; return [E, f]; }

document.title = SPEC.title;
$('#h1').textContent = SPEC.title; $('#lead').innerHTML = SPEC.lead;
const svg = $('#svg'); svg.setAttribute('viewBox', `0 0 ${SPEC.W} ${SPEC.H}`);
$('#bgr').setAttribute('width', SPEC.W); $('#bgr').setAttribute('height', SPEC.H);
const gG = $('#gG'), gE = $('#gE'), gN = $('#gN'), gP = $('#gP'), gB = $('#gB');
SPEC.groups.forEach(([t, x, y, w, h]) => gG.append(sv('g', {class: 'grp'}, sv('rect', {x, y, width: w, height: h, rx: 18}), (() => { const e = sv('text', {x: x + 16, y: y + 22}); e.textContent = t; return e; })())));
const EL = {}, NL = {};
const side = (n, s, o = 0) => { const N = NODES[n]; return s === 'l' ? [N.x, N.y + N.h / 2 + o] : s === 'r' ? [N.x + N.w, N.y + N.h / 2 + o] : s === 't' ? [N.x + N.w / 2 + o, N.y] : [N.x + N.w / 2 + o, N.y + N.h]; };
const TV = {l: [-1, 0], r: [1, 0], t: [0, -1], b: [0, 1]};
function pathOf(e) {
  const a = side(e.a, e.sa, e.ao || 0), b = side(e.b, e.sb, e.bo || 0);
  if (e.line) return `M${a} L${b}`;
  if (e.c) return `M${a} C${e.c[0]} ${e.c[1]} ${b}`;
  const k = Math.max(50, Math.hypot(a[0] - b[0], a[1] - b[1]) * .45), ta = TV[e.sa], tb = TV[e.sb];
  return `M${a} C${a[0] + ta[0] * k},${a[1] + ta[1] * k} ${b[0] + tb[0] * k},${b[1] + tb[1] * k} ${b}`;
}
for (const id in EDGES) { const p = sv('path', {class: 'edge', d: pathOf(EDGES[id])}); gE.append(p); EL[id] = p; }
for (const id in NODES) {
  const n = NODES[id], g = sv('g', {class: 'node', transform: `translate(${n.x},${n.y})`});
  const iy = (n.h - 28) / 2;
  g.append(sv('rect', {class: 'bx', width: n.w, height: n.h, rx: 12}), sv('rect', {x: 10, y: iy, width: 28, height: 28, rx: 8, fill: KC[n.k], opacity: .9}));
  const ab = sv('text', {x: 24, y: iy + 19, 'text-anchor': 'middle', fill: 'var(--canvas)', 'font-size': 14, 'font-weight': 800}); ab.textContent = n.ab;
  const ty = n.h > 60 ? 27 : 28, t = sv('text', {class: 't', x: 48, y: ty}), s1 = sv('text', {class: 's', x: 48, y: ty + 18}), s2 = sv('text', {class: 's', x: 48, y: ty + 31});
  g.append(ab, t, s1, s2); g.onclick = () => select(id);
  gN.append(g); NL[id] = {g, t, s1, s2, tx: n.t, sx: n.s};
}

/* nút kịch bản và tùy chọn */
const OPTS = {};
(SPEC.options || []).forEach(o => { OPTS[o.id] = o.on !== false; const cb = h('input', {type: 'checkbox', id: 'o_' + o.id}); cb.checked = OPTS[o.id]; cb.onchange = () => { OPTS[o.id] = cb.checked; load(scName); setPlay(true); }; $('#opts').append(h('span', {id: 'ol_' + o.id, style: 'display:inline-flex;align-items:center;gap:4px'}, h('label', {}, cb, ' ' + o.label), o.info ? h('button', {class: 'oi', title: 'Giải thích: lựa chọn này thay đổi gì', 'aria-label': 'Giải thích ' + o.label, onclick: () => openInfo(o)}, 'i') : null)); });
SPEC.scenarios.forEach(s => $('#sc').append(h('button', {id: 's_' + s.id, onclick: () => { sel = null; load(s.id); setPlay(true); }}, s.label)));

let SC, scName = SPEC.scenarios[0].id, T = 0, playing = false, last = 0, hold = 0, sel = null, speed = 1;
const PK = [], BD = [];
function load(name) {
  scName = name;
  SC = SPEC.scenarios.find(s => s.id === name).build({...OPTS});
  SC.E.sort((a, b) => a.t - b.t);
  SC.total = Math.max(...SC.E.map(e => e.t + e.d)) + 1.2;
  SC.used = new Set(SC.E.map(e => e.edge).filter(Boolean));
  SC.chg = [];
  SC.E.forEach(e => { if (e.set) for (const n in e.set) SC.chg.push({at: e.t + e.d, n, p: e.set[n]}); });
  SC.chg.sort((a, b) => a.at - b.at);
  SC.lab = SC.lab || {}; SC.dim = SC.dim || []; SC.init = SC.init || {};
  $('#tl').max = SC.total;
  (SPEC.options || []).forEach(o => { const el = $('#ol_' + o.id); if (el) el.style.display = !o.for || o.for.includes(name) ? '' : 'none'; });
  SPEC.scenarios.forEach(s => $('#s_' + s.id).classList.toggle('on', s.id === name));
  gP.innerHTML = ''; PK.length = 0; gB.innerHTML = ''; BD.length = 0;
  SC.badges = SC.badges || []; SC.hide = SC.hide || [];
  const cnt = {};
  SC.badges = SC.badges.filter(b => NODES[b.n]);
  SC.badges.forEach(b => { if (b.at == null) { const e = SC.E.find(e => e.title && e.title.startsWith(b.step)); b.at = e ? e.t : 0; } });
  SC.badges.forEach(b => {
    const N = NODES[b.n], i = cnt[b.n] = (cnt[b.n] || 0), w = b.text.length * 6.4 + 16; cnt[b.n]++;
    const col = b.rn ? 'var(--rn)' : 'var(--v4)';
    const g = sv('g', {class: 'bd', transform: `translate(${Math.max(4, N.x + N.w - w + 8)},${N.y - 10 - i * 20})`}, sv('rect', {width: w, height: 17, rx: 8.5, fill: b.rn ? 'var(--rn-bg2)' : 'var(--v4-bg)', stroke: col, 'stroke-width': 1.4, 'stroke-dasharray': b.rn ? '3 2' : ''}));
    const t = sv('text', {x: w / 2, y: 12, 'text-anchor': 'middle', fill: b.rn ? 'var(--rn-text)' : 'var(--v4-text)'}); t.textContent = b.text; g.append(t);
    gB.append(g); BD.push({b, g});
  });
  $('#rib').textContent = SC.ribbon || ''; $('#lg4').style.display = SC.badges.length ? '' : 'none';
  const lg = $('#log'); lg.innerHTML = '';
  const steps = []; SC.E.forEach(e => { if (e.title) steps.push({t: e.t, title: e.title, txt: e.text ? [e.text] : []}); else if (e.text && steps.length) steps[steps.length - 1].txt.push(e.text); });
  steps.forEach(st => lg.append(h('li', {'data-t': st.t, onclick: () => { T = st.t; render(); }}, h('b', {}, st.title), ...st.txt.map(x => h('span', {}, x)))));
  const sc0 = SPEC.scenarios.find(s => s.id === name);
  $('#ovt').textContent = sc0.label;
  $('#ovp').textContent = (typeof sc0.purpose === 'function' ? sc0.purpose({...OPTS}) : sc0.purpose) || '';
  const q = typeof sc0.query === 'function' ? sc0.query({...OPTS}) : sc0.query;
  $('#ovq').textContent = q || '(kịch bản này không có câu query ở client)';
  const tb = $('#ovtb'); tb.innerHTML = '';
  (sc0.tables || []).forEach(k => { const T0 = TBL[k]; tb.append(h('div', {class: 'tn'}, T0.name), h('table', {class: 'dt'}, h('tr', {}, ...T0.cols.map(c => h('th', {}, c))), ...T0.rows.map(r => h('tr', {class: r[r.length - 1] && /bị loại/.test(r[r.length - 1]) ? 'out' : ''}, ...r.map(c => h('td', {}, String(c))))))); });
  if (!(sc0.tables || []).length) tb.append(h('p', {}, sc0.noTable || ''));
  const dl = $('#ovd'); dl.innerHTML = ''; (typeof sc0.data === 'function' ? sc0.data({...OPTS}) : (sc0.data || [])).forEach(x => dl.append(h('li', {}, x)));
  T = 0; render();
}
const ease = x => x < .5 ? 2 * x * x : 1 - Math.pow(-2 * x + 2, 2) / 2;
function render() {
  const np = {}; for (const id in NODES) np[id] = {t: NODES[id].t, s: NODES[id].s, c: ''};
  for (const id in SC.lab) Object.assign(np[id], SC.lab[id]);
  for (const id in SC.init) Object.assign(np[id], {s: SC.init[id].s});
  SC.chg.forEach(c => { if (c.at <= T) { if (c.p.s !== undefined) np[c.n].s = c.p.s; if (c.p.c !== undefined) np[c.n].c = c.p.c; } });
  const act = new Set(), eon = new Set();
  SC.E.forEach((e, i) => {
    const on = T >= e.t && T < e.t + e.d;
    if (e.edge && on) { const E = EDGES[e.edge]; eon.add(e.edge); act.add(E.a); act.add(E.b); EL[e.edge].style.stroke = COL[e.kind]; }
    if (on && e.act) e.act.forEach(n => act.add(n));
    let pk = PK[i];
    if (e.edge && on) {
      if (!pk) {
        pk = PK[i] = {g: sv('g', {class: 'pk'}), c1: sv('circle', {r: 4, opacity: .35}), c2: sv('circle', {r: 7, filter: 'url(#glow)'}), tx: sv('text', {'text-anchor': 'middle'})};
        pk.tx.textContent = e.label; pk.g.append(pk.c1, pk.c2, pk.tx); gP.append(pk.g);
      }
      const P = EL[e.edge], L = P.getTotalLength(), pr = ease((T - e.t) / e.d) * (e.stop || 1), at = x => P.getPointAtLength(e.rev ? L * (1 - x) : L * x);
      const p = at(pr), q = at(Math.max(0, pr - .08));
      pk.g.style.display = ''; pk.c2.setAttribute('fill', COL[e.kind]); pk.c1.setAttribute('fill', COL[e.kind]);
      pk.c2.setAttribute('cx', p.x); pk.c2.setAttribute('cy', p.y); pk.c1.setAttribute('cx', q.x); pk.c1.setAttribute('cy', q.y);
      pk.tx.setAttribute('x', Math.min(SPEC.W - 90, Math.max(90, p.x))); pk.tx.setAttribute('y', p.y - 13);
      pk.g.style.opacity = e.stop && (T - e.t) / e.d > .8 ? Math.max(0, 1 - ((T - e.t) / e.d - .8) * 5) : 1;
    } else if (pk) pk.g.style.display = 'none';
  });
  for (const id in EL) { EL[id].classList.toggle('on', eon.has(id)); EL[id].style.display = SC.used.has(id) ? '' : 'none'; if (!eon.has(id)) EL[id].style.stroke = ''; }
  const v4n = new Set(); BD.forEach(x => { const on = T >= x.b.at; x.g.style.opacity = on ? 1 : 0; if (on) v4n.add(x.b.n); });
  for (const id in NL) {
    const n = NL[id], p = np[id], ls = String(p.s).split('|');
    n.t.textContent = p.t; n.s1.textContent = ls[0]; n.s2.textContent = ls[1] || '';
    n.g.style.display = SC.hide.includes(id) ? 'none' : '';
    n.g.setAttribute('class', 'node' + (v4n.has(id) ? ' v4' : '') + (SC.dim.includes(id) ? ' dim' : '') + (act.has(id) ? ' on' : '') + (p.c === 'dead' ? ' dead' : '') + (p.c === 'ok' ? ' ok' : '') + (sel === id ? ' sel' : ''));
  }
  let cur = null, txt = null;
  SC.E.forEach(e => { if (e.t <= T) { if (e.title) cur = e; if (e.text) txt = e; } });
  $$('#log li').forEach(li => { const c = cur && +li.dataset.t === cur.t; li.classList.toggle('cur', c); li.classList.toggle('done', !c && cur && +li.dataset.t < cur.t); if (c && playing) li.scrollIntoView({block: 'nearest'}); });
  $('#tl').value = T; $('#tm').textContent = `${T.toFixed(1)} / ${SC.total.toFixed(1)} s`;
  { const fail = SC.E.some(e => e.kind === 'fail' && T >= e.t && T < e.t + e.d + 1.2);
    const nb = BD.filter(x => T >= x.b.at && T < x.b.at + 2.4).pop();
    const m = fail ? 'alarm' : nb ? 'curious' : T >= SC.total - 1.3 && T > 0 ? 'happy' : T === 0 ? 'idle' : playing ? 'run' : 'curious';
    mood(m, nb && !fail ? '4.x khác ở đây: ' + nb.b.text : cur ? cur.title : 'Bấm Chạy để bắt đầu'); }
  if (sel) select(sel, true); else idle();
}
function select(id, quiet) {
  sel = id; idleSig = ''; if (!quiet) render();
  $('#it').textContent = NL[id].t.textContent;
  const box = $('#ix'), st = String(NL[id].s1.textContent + ' ' + NL[id].s2.textContent).trim();
  const sig = id + '|' + st + '|' + scName + JSON.stringify(OPTS); if (box.dataset.sig === sig) return; box.dataset.sig = sig;
  box.innerHTML = ''; box.append(h('div', {}, NODES[id].d + '  Trạng thái: ' + st + '.'));
  const bs = SC.badges.filter(b => b.n === id);
  if (bs.length) box.append(h('div', {class: 'v4box'}, h('b', {}, 'Khác ở Spark 4.x'), h('ul', {}, ...bs.map(b => h('li', {}, b.text + ' ', h('span', {class: 'tg' + (b.rn ? ' rn' : '')}, b.rn ? 'theo release notes' : 'đã chạy'))))));
  if (SC.dim.includes(id)) box.append(h('div', {class: 'dimnote'}, 'Ô này không tham gia kịch bản đang xem.'));
  box.append(h('button', {class: 'back', onclick: () => { sel = null; box.dataset.sig = ''; render(); }}, 'Bỏ chọn'));
}
let idleSig = '';
function defaultHint(o, on) {
  if (/4\.x|4\.0/.test(o.label)) return on ? 'Ô có huy hiệu cam là chỗ khác 3.x; bấm vào ô đó (hoặc chọn bên dưới) để đọc chi tiết.' : 'Bật để thấy các nút và huy hiệu chỉ có ở 4.x.';
  return on ? 'Đang bật.' : 'Đang tắt.';
}
function idle() {
  const sig = scName + JSON.stringify(OPTS) + (sel || ''); if (sig === idleSig) return; idleSig = sig;
  $('#it').textContent = 'Thành phần';
  const box = $('#ix'); box.dataset.sig = ''; box.innerHTML = '';
  box.append(h('div', {html: emptyCat('Bấm vào một ô trên sơ đồ để xem nó làm gì.', 'curious')}));
  const opts = (SPEC.options || []).filter(o => !o.for || o.for.includes(scName));
  if (opts.length) box.append(h('ul', {class: 'oh'}, ...opts.map(o => { const on = OPTS[o.id]; return h('li', {}, h('b', {class: on ? 'on' : ''}, o.label + ': ' + (on ? 'bật' : 'tắt')), ' ', o.hint ? o.hint(on, scName) : defaultHint(o, on)); })));
  const seen = new Set(), chips = SC.badges.filter(b => !seen.has(b.n + b.text) && seen.add(b.n + b.text));
  if (chips.length) box.append(h('div', {class: 'chips'}, ...chips.map(b => h('button', {class: 'bchip' + (b.rn ? ' rn' : ''), onclick: () => select(b.n)}, NL[b.n].t.textContent + ': ' + b.text))));
}
function frame(ts) {
  if (playing) {
    const dt = Math.min(.1, (ts - last) / 1000) * speed; last = ts;
    if (hold > 0) hold -= dt; else { T += dt; if (T >= SC.total) { if ($('#loop').checked) { T = 0; hold = 1; } else { T = SC.total; setPlay(false); } } }
    render();
  }
  requestAnimationFrame(frame);
}
function setPlay(p) { playing = p; last = performance.now(); $('#play').textContent = p ? 'Dừng' : 'Chạy'; }
$('#play').onclick = () => { if (!playing && T >= SC.total) T = 0; setPlay(!playing); };
$('#rst').onclick = () => { T = 0; render(); };
$('#tl').oninput = e => { T = +e.target.value; render(); };
$('#spd').onchange = e => { speed = +e.target.value; };
function openInfo(o) {
  const I = o.info(scName, {...OPTS});
  setPlay(false);
  $('#oit').textContent = 'Lựa chọn: ' + o.label;
  $('#oip').textContent = I.intro || '';
  const tag = t => t ? h('span', {class: 'tg' + (t === 'rn' ? ' rn' : '')}, t === 'rn' ? 'theo release notes' : 'đã chạy') : null;
  const tb = $('#oitb'); tb.innerHTML = '';
  tb.append(h('table', {class: 'cmp'}, h('tr', {}, h('th', {}, 'Điểm thay đổi'), h('th', {}, I.offHead || 'Khi tắt'), h('th', {}, I.onHead || 'Khi bật')),
    ...I.rows.map(r => h('tr', {}, h('td', {}, h('b', {}, r[0])), h('td', {}, r[1]), h('td', {class: 'on'}, r[2], tag(r[3]))))));
  const w = $('#oiw'); w.innerHTML = ''; (I.watch || []).forEach(x => w.append(h('li', {}, x)));
  $('#oi').hidden = false;
}
const ovOpen = v => { $('#ov').hidden = !v; if (v) setPlay(false); };
$('#ovb').onclick = () => ovOpen(true);
$('#oix').onclick = () => { $('#oi').hidden = true; };
$('#oi').onclick = ev => { if (ev.target.id === 'oi') $('#oi').hidden = true; };
$('#ovx').onclick = () => ovOpen(false);
$('#ov').onclick = e => { if (e.target.id === 'ov') ovOpen(false); };
document.addEventListener('keydown', e => { if (e.key === 'Escape') { ovOpen(false); $('#oi').hidden = true; } });
load(scName); setPlay(true); requestAnimationFrame(frame);
