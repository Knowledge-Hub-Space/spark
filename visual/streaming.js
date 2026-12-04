nav('streaming.html');
/* Thời gian mỗi pha: số đo thật của batch đầu trên 3.5.5 (triggerExecution). */
const PH = [['latestOffset', 60], ['walCommit', 26], ['queryPlanning', 130], ['getBatch', 37], ['addBatch', 1853], ['commitOffsets', 27]];
/* Cộng riêng theo region của từng file = tổng partial của Task 1.0/1.1/1.2 ở trang Core flow. */
const FILES = [
  {name: 'batch0.json', tag: 'P0', d: {Bac: 15, Nam: 7}},
  {name: 'batch1.json', tag: 'P1', d: {Bac: 15, Nam: 23}},
  {name: 'batch2.json', tag: 'P2', d: {Bac: 14, Nam: 13}}];
const SP = {Bac: 0, Nam: 1};   /* phần state: gán minh họa */
const STAGES = ['Hỏi nguồn, ghi offsets/N', 'Lập plan (có StateStoreRestore/Save)', 'getBatch: DataFrame từ file trong offsets/N',
  'Stage map: cộng riêng theo region', 'Exchange: shuffle theo region', 'Stage reduce: đọc sổ, cộng, ghi sổ, ghi sink', 'Ghi commits/N'];
let S, timer = null, auto = true, armed = false, ver = '3.5.5';
const fmt = ms => (ms / 1000).toFixed(1) + ' s';
const trig = () => +$('#trig').value * 1000;
const sums = files => { const o = {Bac: 0, Nam: 0}; files.forEach(n => { const f = FILES.find(x => x.name === n); o.Bac += f.d.Bac; o.Nam += f.d.Nam; }); return o; };
const log = m => { S.logs.push(`[${fmt(S.t)}] ${m}`); };

function init() {
  clearInterval(timer);
  S = {t: 0, nextTrig: trig(), files: [], nextId: 0, offsets: [], commits: [], deltas: [], live: {Bac: 0, Nam: 0}, comm: {Bac: 0, Nam: 0},
    screen: null, run: null, dead: false, logs: [], newK: new Set(), chg: null, idle: 0, flash: ''};
  armed = false; setCrash();
  log('Truy vấn khởi động. Đã ghi checkpoint/metadata.');
  if (auto) timer = setInterval(() => { tick(100); draw(); }, 100);
  draw();
}

function drop(i) {
  const f = FILES[i];
  if (S.files.some(x => x.name === f.name)) return;
  S.files.push({name: f.name, tag: f.tag, arr: S.t, batch: null, t0: null, scr: null});
  log(`Cửa hàng ghi ${f.name} vào thư mục nguồn.`);
  draw();
}

function poll() {
  S.nextTrig += trig();
  const nf = S.files.filter(f => f.batch == null);
  if (!nf.length) { S.idle++; S.flash = 'Trigger rỗng'; log('Trigger: driver hỏi nguồn, không có file mới (khoảng 5 ms). Không tạo batch, không tốn batch id.'); return; }
  const id = S.nextId;
  nf.forEach(f => { f.batch = id; f.t0 = S.t; });
  S.run = {id, files: nf.map(f => f.name), phase: 0, rem: PH[0][1], replay: false};
  begin(0);
}

function begin(p) {
  const r = S.run; S.newK = new Set();
  if (p === 0) log(`Batch ${r.id}: latestOffset thấy file mới: ${r.files.join(', ')}.`);
  if (p === 1) { S.offsets.push({id: r.id, files: r.files}); S.newK.add('o' + r.id); S.newK.add('s' + r.id); log(`walCommit: ghi offsets/${r.id} TRƯỚC khi chạy.`); }
  if (p === 2) log(r.replay ? 'queryPlanning: lập lại plan (offsets/N đã có sẵn, không hỏi nguồn lại).' : 'queryPlanning: lập plan có StateStoreRestore và StateStoreSave.');
  if (p === 3) log('getBatch: tạo DataFrame đọc đúng các file đã ghi trong offsets.');
  if (p === 4) log('addBatch: chạy các stage; cộng riêng, shuffle theo region, gộp vào sổ.');
  if (p === 5) log(`commitOffsets: ghi commits/${r.id}.`);
}

function done(p) {
  const r = S.run;
  if (p === 4) {
    const old = {...S.comm}, add = sums(r.files);
    S.live = {Bac: old.Bac + add.Bac, Nam: old.Nam + add.Nam};
    S.chg = {Bac: [old.Bac, S.live.Bac], Nam: [old.Nam, S.live.Nam]};
    if (!S.deltas.includes(r.id)) S.deltas.push(r.id);
    S.newK.add('d' + r.id); S.newK.add('chg'); if (!S.smeta) { S.smeta = true; S.newK.add('sm'); }
    S.screen = {...S.live};
    r.files.forEach(n => { const f = S.files.find(x => x.name === n); if (f.scr == null) f.scr = S.t; });
    log(`addBatch xong: state/0/*/${r.id + 1}.delta ghi, màn hình: Bac ${S.live.Bac}, Nam ${S.live.Nam}.`);
    if (armed) {
      armed = false; setCrash(); S.dead = true; S.live = {...S.comm}; r.phase = 5; r.rem = PH[5][1];
      log(`DRIVER CHẾT. Có offsets/${r.id}, chưa có commits/${r.id}. Sổ trong RAM mất.`);
      return;
    }
  }
  if (p === 5) {
    S.commits.push(r.id); S.newK = new Set(['c' + r.id]); S.comm = {...S.live}; S.nextId = r.id + 1; S.run = null;
    log(`Batch ${r.id} hoàn tất.`); return;
  }
  r.phase = p + 1; r.rem = PH[p + 1][1]; begin(p + 1);
}

function tick(dt) {
  S.t += dt;
  if (S.dead) return;
  if (S.run) {
    S.run.rem -= dt;
    while (S.run && S.run.rem <= 0 && !S.dead) { const carry = S.run.rem; done(S.run.phase); if (S.run && !S.dead) S.run.rem += carry; }
  } else if (S.t >= S.nextTrig) poll();
}

function step() {
  if (!S.run || S.dead) return;
  S.t += Math.max(0, S.run.rem); S.run.rem = 0; done(S.run.phase); draw();
}
function restart() {
  if (!S.dead) return;
  const r = S.run; S.dead = false; S.live = {...S.comm}; S.nextTrig = Math.max(S.nextTrig, S.t);
  log(`Khởi động lại: thấy offsets/${r.id} nhưng không có commits/${r.id}, chạy lại ĐÚNG các file đó từ sổ phiên bản trước.`);
  r.replay = true; r.phase = 2; r.rem = PH[2][1]; S.newK = new Set(); begin(2); draw();
}
function setCrash() { $('#crash').textContent = 'Giả lập chết giữa đợt kế tiếp: ' + (armed ? 'BẬT' : 'tắt'); $('#crash').classList.toggle('on', armed); }

/* ----- vẽ ----- */
const phBox = $('#phases');
PH.forEach(([n, ms]) => phBox.append(h('div', {class: 'ph', style: `flex:${Math.max(ms, 150)} 1 0`}, h('b', {}, n), ms + ' ms')));
function stage() {
  const r = S.run; if (!r || S.dead) return -1;
  if (r.phase <= 1) return 0; if (r.phase === 2) return 1; if (r.phase === 3) return 2;
  if (r.phase === 4) { const f = 1 - r.rem / PH[4][1]; return f < .35 ? 3 : f < .65 ? 4 : 5; }
  return 6;
}
function draw() {
  /* nguồn */
  const fb = $('#files'); fb.innerHTML = '';
  if (!S.files.length) fb.append(h('div', {html: emptyCat('Chưa có file nào. Hãy thả một file.', 'idle')}));
  S.files.forEach(f => fb.append(h('div', {class: 'file ' + (f.batch == null ? 'new' : 'done')}, f.name, h('span', {class: 'tag'}, f.tag),
    h('span', {class: 'st'}, f.batch == null ? 'chưa xử lý' : `trong batch ${f.batch}`))));
  ['d0', 'd1', 'd2'].forEach((id, i) => $('#' + id).disabled = S.files.some(f => f.name === FILES[i].name));
  /* màn hình */
  const sc = $('#screen'); sc.innerHTML = '<tr><th>Region</th><th>Doanh thu</th></tr>';
  ['Bac', 'Nam'].forEach(k => sc.append(h('tr', {}, h('td', {}, k), h('td', {}, S.screen ? String(S.screen[k]) : '-'))));
  /* trạng thái */
  const st = $('#status'), r = S.run;
  mood(S.dead ? 'alarm' : r ? 'run' : S.commits.length ? 'happy' : 'idle', S.dead ? 'Driver chết giữa batch ' + r.id : r ? 'Đang chạy batch ' + r.id + ': ' + PH[r.phase][0] : 'Chờ trigger kế tiếp');
  if (S.dead) { st.className = 'dead'; st.textContent = `Driver chết giữa batch ${r.id}. Bấm "Khởi động lại truy vấn".`; }
  else if (r) { st.className = 'busy'; st.textContent = `Đang chạy batch ${r.id}${r.replay ? ' (chạy lại)' : ''}: ${PH[r.phase][0]}`; }
  else { st.className = ''; st.textContent = (S.flash ? S.flash + '. ' : '') + `Chờ trigger kế tiếp (còn ${fmt(Math.max(0, S.nextTrig - S.t))})`; }
  $('#clk').style.width = (r || S.dead ? 100 : Math.max(0, Math.min(100, (1 - (S.nextTrig - S.t) / trig()) * 100))) + '%';
  $$('#phases .ph').forEach((el, i) => {
    const p = r ? r.phase : -1;
    el.classList.toggle('on', !!r && !S.dead && i === p);
    el.classList.toggle('done', !!r && (i < p || (S.dead && i <= 4)));
  });
  $('#poll').disabled = !!r || S.dead;
  $('#next').disabled = auto || !r || S.dead;
  $('#restart').disabled = !S.dead;
  /* luồng */
  const cur = stage(), fl = $('#flow'); fl.innerHTML = '';
  STAGES.forEach((t, i) => { if (i) fl.append(h('span', {class: 'arr'}, '→')); fl.append(h('div', {class: 'b' + (i === cur ? ' on' : '')}, t)); });
  /* dòng dữ liệu */
  const rows = $('#rows'); rows.innerHTML = '';
  if (!r) rows.append(h('span', {style: 'color:var(--muted)'}, 'Không có batch đang chạy.'));
  else if (r.phase < 3) r.files.forEach(n => rows.append(h('span', {}, 'sẽ đọc ' + n)));
  else if (cur < 5 && cur !== 6 && r.phase < 5) r.files.forEach(n => { const f = FILES.find(x => x.name === n); ['Bac', 'Nam'].forEach(k => rows.append(h('span', {class: k.toLowerCase()}, `${f.tag} ${k} +${f.d[k]}`))); });
  else { const add = sums(r.files); ['Bac', 'Nam'].forEach(k => rows.append(h('span', {class: k.toLowerCase()}, `${k}: sổ ${S.comm[k]} + ${add[k]} = ${S.comm[k] + add[k]}`))); }
  const lg = $('#log'); lg.textContent = S.logs.join('\n'); lg.scrollTop = lg.scrollHeight;
  /* checkpoint */
  const T = $('#tree'); T.innerHTML = '';
  const ln = (t, k, miss) => T.append(h('div', {}, h('span', {class: (k && S.newK.has(k) ? 'new ' : '') + (miss ? 'miss' : '')}, t)));
  ln('checkpoint/'); ln('  metadata');
  ln('  offsets/'); S.offsets.forEach(o => ln(`    ${o.id}   ← ${o.files.join(', ')}`, 'o' + o.id));
  ln('  sources/0/'); S.offsets.forEach(o => ln(`    ${o.id}`, 's' + o.id));
  ln('  state/0/');
  if (S.deltas.length) {
    [0, 1].forEach(p => { ln(`    ${p}/`); S.deltas.forEach(id => ln(`      ${id + 1}.delta` + (S.commits.includes(id) ? '' : '   (batch chưa commit)'), 'd' + id, !S.commits.includes(id))); });
    if (ver === '4.0.0') ln('    _metadata   (chỉ có từ 4.0)', 'sm');
  }
  ln('  commits/'); S.commits.forEach(id => ln(`    ${id}`, 'c' + id));
  if (S.dead && r) ln(`    ${r.id}   ← THIẾU`, null, true);
  /* state */
  const sb = $('#state'); sb.innerHTML = '<tr><th>Khóa</th><th>Giá trị</th><th>Phần</th></tr>';
  ['Bac', 'Nam'].forEach(k => {
    const up = S.newK.has('chg') && S.chg;
    sb.append(h('tr', {}, h('td', {}, k), h('td', {class: up ? 'up' : ''}, up ? `${S.chg[k][0]} → ${S.chg[k][1]}` : String(S.live[k])), h('td', {}, 'state ' + SP[k])));
  });
  $('#smeta').textContent = (S.commits.length ? `Phiên bản đã commit: v${S.commits[S.commits.length - 1] + 1}. ` : 'Chưa có phiên bản nào được commit. ')
    + (S.dead ? 'RAM đã mất; sẽ nạp lại từ đĩa. ' : 'Bản đang dùng nằm trong RAM executor, mỗi batch ghi một file .delta ra đĩa. ') + '(Gán khóa vào phần state là minh họa.)';
  /* độ trễ */
  const L = $('#lat'); L.innerHTML = '';
  const dn = S.files.filter(f => f.scr != null);
  if (!dn.length) L.append('Thả một file để đo trong phiên mô phỏng này.');
  dn.forEach(f => {
    const w = f.t0 - f.arr, e = f.scr - f.t0, sc2 = 100 / 12000;
    L.append(h('div', {}, `${f.name}: chờ trigger ${fmt(w)} + chạy batch ${fmt(e)} = ${fmt(w + e)}`),
      h('div', {style: 'display:flex;margin:3px 0 8px'}, h('div', {class: 'lat', style: `width:${Math.max(2, w * sc2)}%;background:var(--muted)`}, 'chờ'), h('div', {class: 'lat', style: `width:${Math.max(2, e * sc2)}%;background:var(--accent)`}, 'chạy')));
  });
}

/* ----- nút ----- */
[0, 1, 2].forEach(i => $('#d' + i).onclick = () => drop(i));
$('#poll').onclick = () => { if (S.run || S.dead) return; S.t = Math.max(S.t, S.nextTrig); poll(); draw(); };
$('#next').onclick = step;
$('#crash').onclick = () => { armed = !armed; setCrash(); };
$('#restart').onclick = restart;
$('#reset').onclick = init;
$('#trig').onchange = () => { S.nextTrig = S.t + trig(); draw(); };
function setMode(a) {
  auto = a; $('#mAuto').classList.toggle('on', a); $('#mMan').classList.toggle('on', !a);
  clearInterval(timer); if (a) timer = setInterval(() => { tick(100); draw(); }, 100); draw();
}
$('#mAuto').onclick = () => setMode(true);
$('#mMan').onclick = () => setMode(false);
function setVer(v) { ver = v; $('#v35').classList.toggle('on', v === '3.5.5'); $('#v40').classList.toggle('on', v === '4.0.0'); draw(); }
$('#v35').onclick = () => setVer('3.5.5');
$('#v40').onclick = () => setVer('4.0.0');
$('#readst').onclick = () => {
  const o = $('#stout');
  if (ver === '3.5.5') { o.textContent = '[DATA_SOURCE_NOT_FOUND] Failed to find the data source: statestore.\n(Nguồn dữ liệu này chưa có ở 3.5.5; số đo thật.)'; return; }
  if (!S.commits.length) { o.textContent = 'Chưa có batch nào commit, chưa có gì để đọc.'; return; }
  o.textContent = 'key        value   partition_id\n' + ['Bac', 'Nam'].map(k => `{${k}}`.padEnd(10) + ` ${String(S.comm[k]).padEnd(7)} ${SP[k]}`).join('\n') + `\n(đọc phiên bản đã commit v${S.commits[S.commits.length - 1] + 1}; cột và giá trị minh họa)`;
};
init();
