nav('shuffle-files.html');
let ex = 1, red = null;
const be64 = n => Array.from({length: 8}, (_, i) => ((n >>> (8 * (7 - i))) & 255).toString(16).padStart(2, '0')).join(' ');

function filesFor(exchange) {
  if (exchange === 1) {
    return [0, 1, 2].map(t => {
      const m = MAP1[t];
      const segs = SEG_BYTES1[m].map((b, p) => ({p, b, keys: DERIVED.partials.filter(x => x.task === t && x.pk === p).map(x => x.key.replace('|', '·') + '=' + x.sum)}));
      return {m, exec: EXEC.t1[t], segs, name: `shuffle_0_${m}_0`, task: `Task 1.${t}`};
    });
  }
  return [0, 1, 2, 3].map(k => {
    const m = MAP2[k];
    const keys = DERIVED.finals.filter(f => f.pk === k).map(f => f.key.replace('|', '·') + '=' + f.sum);
    const segs = [0, 1, 2, 3].map(p => ({p, b: p === 2 ? FILE_BYTES2[m] : 0, keys: p === 2 ? keys : []}));
    return {m, exec: EXEC.t2[k], segs, name: `shuffle_1_${m}_0`, task: `Task 2.${k}`};
  });
}

const tabs = $('#tabs');
[[1, 'Exchange #1 (map = Stage 1, reduce = Stage 2)'], [2, 'Exchange #2 (map = Stage 2, reduce = Stage 3)']].forEach(([v, t]) =>
  tabs.append(h('button', {'data-v': v, onclick: () => { ex = v; red = null; draw(); }}, t)));

function reducers() {
  const box = $('#reds');
  box.innerHTML = '';
  for (let k = 0; k < 4; k++) {
    const e = ex === 1 ? EXEC.t2[k] : EXEC.t3[k];
    box.append(h('button', {class: red === k ? 'on' : '', onclick: () => { red = k; draw(); }}, `Task ${ex === 1 ? 2 : 3}.${k} (${e})`));
  }
}

function draw() {
  $$('#tabs button').forEach(b => b.classList.toggle('on', +b.dataset.v === ex));
  reducers();
  const F = filesFor(ex), root = $('#files');
  root.innerHTML = '';
  F.forEach(f => {
    const total = f.segs.reduce((a, s) => a + s.b, 0);
    const off = [0];
    f.segs.forEach(s => off.push(off[off.length - 1] + s.b));
    const bar = h('div', {class: 'bar'}, ...f.segs.map(s => h('div', {
      class: `seg p${s.p} ${s.b ? '' : 'empty'} ${red !== null && red !== s.p ? 'dim' : ''} ${red === s.p ? 'sel' : ''}`,
      id: `s_${f.m}_${s.p}`, style: s.b ? `flex:${s.b} 1 0` : '',
      title: `p${s.p}: ${s.b} B ${s.keys.join(', ')}`,
      'data-b': s.b,
      onclick: () => { red = s.p; draw(); }
    }, h('b', {}, 'p' + s.p), h('span', {}, s.b ? s.b + ' B' : '0'),
       s.keys.length ? h('span', {style: 'font-size:.62rem;opacity:.9'}, s.keys.join(' | ')) : null)));
    const idx = h('div', {class: 'idx'}, ...off.map((o, i) =>
      h('span', {class: red !== null && (i === red || i === red + 1) ? 'hi' : '', title: be64(o)}, `offset[${i}]=${o}`)));
    root.append(h('div', {class: 'file'},
      h('div', {},
        h('div', {class: 'nm'}, f.name + '.data'),
        h('div', {class: 'nm', style: 'color:var(--muted)'}, f.name + '.index'),
        h('div', {}, h('span', {class: 'tag ' + f.exec.toLowerCase()}, f.exec), ' ', h('span', {class: 'tag'}, f.task + ' · mapId ' + f.m)),
        h('div', {style: 'font-size:.75rem;color:var(--muted)'}, `.data ${total} B, .index 40 B`)),
      h('div', {}, bar, idx)));
  });
  plan(F);
}

function plan(F) {
  const box = $('#plan');
  if (red === null) { box.innerHTML = '<h3>Kế hoạch đọc</h3>' + emptyCat('Chọn một reduce task ở trên.', 'curious'); mood('idle', 'Chọn một reduce task'); return; }
  const re = ex === 1 ? EXEC.t2[red] : EXEC.t3[red];
  mood('curious', 'Reduce task đọc đoạn p' + red + ' của mọi file');
  let loc = 0, rem = 0;
  const rows = [];
  F.forEach(f => {
    const off = [0];
    f.segs.forEach(s => off.push(off[off.length - 1] + s.b));
    const len = f.segs[red].b, local = f.exec === re;
    if (len) { if (local) loc += len; else rem += len; }
    rows.push(`<tr><td class="mono">${f.name}</td><td>${f.exec}</td><td class="mono">[${off[red]}, ${off[red + 1]})</td><td>${len} B</td><td>${len === 0 ? 'bỏ qua (rỗng)' : (local ? 'đọc đĩa local' : '<b>fetch qua mạng</b>')}</td></tr>`);
  });
  const measured = ex === 1 ? READ_BYTES.t2[red] : READ_BYTES.t3[red];
  const ok = measured && measured[0] === loc && measured[1] === rem;
  box.innerHTML = `<b>Task ${ex === 1 ? 2 : 3}.${red} (trên ${re}) đọc đoạn p${red} của ${F.length} file</b>
   <table class="t" style="margin-top:6px"><tr><th>File</th><th>Ở executor</th><th>Khoảng .data</th><th>Dài</th><th>Cách đọc</th></tr>${rows.join('')}</table>
   <p>Tổng: <b>local ${loc} B</b>, <b>remote ${rem} B</b>${measured ? ` (số đo thật: local ${measured[0]} B, remote ${measured[1]} B: ${ok ? 'khớp' : 'khác'})` : ''}.</p>
   <p style="color:var(--muted)">Driver (MapOutputTracker) cho biết file nào ở executor nào và kích thước từng đoạn; việc đọc diễn ra trực tiếp giữa executor, không qua driver.</p>`;
}

$('#clr').onclick = () => { red = null; draw(); };
$('#go').onclick = () => {
  if (red === null) return;
  const fly = $('#fly');
  fly.innerHTML = '';
  const target = $('#plan').getBoundingClientRect();
  $$('.seg.sel').filter(s => +s.dataset.b > 0).forEach((s, i) => {
    const r = s.getBoundingClientRect();
    const t = h('div', {class: 'token'}, `p${red} ${s.dataset.b} B`);
    t.style.left = r.left + 'px';
    t.style.top = r.top + 'px';
    fly.append(t);
    if (REDUCED) return;
    const a = t.animate([{transform: 'translate(0,0)', opacity: 1}, {transform: `translate(${target.left + 30 - r.left}px,${target.top + 10 - r.top}px)`, opacity: .9}],
      {duration: 1100, delay: i * 180, easing: 'cubic-bezier(.2,.7,.2,1)', fill: 'forwards'});
    a.onfinish = () => { t.style.display = 'none'; };
  });
};
draw();
