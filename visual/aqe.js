nav('aqe.html');
/* ----- tab ----- */
const TABS = [['v1', 'Gộp partition nhỏ'], ['v2', 'Đổi SortMergeJoin thành Broadcast'], ['v3', 'Tách partition lệch']];
TABS.forEach(([id, t], i) => $('#tabs').append(h('button', {'data-v': id, class: i === 0 ? 'on' : '', onclick: () => {
  TABS.forEach(([x]) => $('#' + x).classList.toggle('hide', x !== id));
  $$('#tabs button').forEach(b => b.classList.toggle('on', b.dataset.v === id));
}}, t)));

/* ----- 1. gộp partition ----- */
const SEG = [7, 8, 9].map(m => SEG_BYTES1[m]);            /* [file][p] */
const PTOT = [0, 1, 2, 3].map(p => SEG.reduce((a, f) => a + f[p], 0));  /* 172, 172, 0, 304 */
function coalesce(target) {
  const groups = []; let cur = null;
  PTOT.forEach((sz, p) => {
    if (cur && cur.size + sz <= target) { cur.ps.push(p); cur.size += sz; }
    else { cur = {ps: [p], size: sz}; groups.push(cur); }
  });
  return groups;
}
function draw1() {
  const t = +$('#tgt').value;
  $('#tgtv').textContent = t >= 648 ? `${t} B (lớn hơn tổng 648 B)` : `${t} B`;
  const groups = coalesce(t), box = $('#parts');
  box.innerHTML = '';
  groups.forEach(g => {
    const inner = h('div', {class: 'grp'}, ...g.ps.map(p => h('div', {class: 'pcol'},
      h('div', {class: 'stack'}, ...[0, 1, 2].map(f => h('div', {class: 'f' + [7, 8, 9][f], style: `height:${SEG[f][p] / 304 * 160}px`, title: `shuffle_0_${[7, 8, 9][f]}_0 đoạn p${p}: ${SEG[f][p]} B`}))),
      h('div', {class: 'mono'}, 'p' + p), h('div', {style: 'font-size:.75rem'}, PTOT[p] + ' B'))));
    box.append(h('div', {}, inner, h('div', {class: 'lab'}, g.ps.length > 1 ? 'gộp thành 1 task' : '1 task')));
  });
  const tr = $('#tasks'); tr.innerHTML = '';
  groups.forEach((g, i) => tr.append(h('div', {class: 'tk'}, h('b', {}, `Task 2.${i}`), ` đọc p${g.ps[0]}` + (g.ps.length > 1 ? `..p${g.ps[g.ps.length - 1]}` : ''), ` của cả 3 file`, h('br'),
    `${g.size} B`, g.ps.length > 1 ? h('span', {class: 'badge', style: 'margin-left:6px'}, 'AQEShuffleRead coalesced') : null)));
  let msg = `Stage 2 có <b>${groups.length} task</b> thay vì 4. File shuffle của Stage 1 <b>không đổi</b>; mỗi task đọc một khoảng liền kề của mỗi file (vì các partition gộp nằm cạnh nhau trong .data).`;
  if (t >= 648) msg += ' Đây là trường hợp mặc định đã đo: 1 task đọc 648 B, và Stage 3 cũng còn 1 task (tổng 6 task thay vì 12).';
  else if (groups.length === 3 && t === 200) msg += ' Khớp số đo: 3 task đọc 172 / 172 / 304 B; Stage 3 vẫn 1 task (đo được).';
  else msg += ' Giá trị này chỉ là mô phỏng của trang, chưa đo bằng lab.';
  $('#vsum').innerHTML = `<p>${msg}</p>`;
}
$('#tgt').oninput = draw1;
$('#p1mb').onclick = () => { $('#tgt').value = 700; draw1(); };
$('#p200').onclick = () => { $('#tgt').value = 200; draw1(); };
draw1();

/* ----- 2. đổi join ----- */
const J = {off: true};
function draw2() {
  $('#aqeOff').classList.toggle('on', J.off); $('#aqeOn').classList.toggle('on', !J.off);
  $('#j_stages').textContent = J.off
? `Stage map A (orders)   : đọc, hash(store_id) % N, ghi .data + .index  --+
Stage map B (stores)   : đọc, hash(store_id) % N, ghi .data + .index  --+--> Stage reduce
 (hai stage map chạy song song, độc lập)                                   Task k: lấy đoạn pk của CẢ HAI
                                                                            bảng qua mạng, sort từng phía,
                                                                            merge theo store_id`
: `Stage map A (orders)   : đã chạy, KHÔNG chạy lại        --+
Stage map B (stores)   : đã chạy, KHÔNG chạy lại        --+--> AQE nhận kích thước thật từ MapStatus
                                                              stores nhỏ hơn ngưỡng broadcast
Stage reduce (mới)     : stores: đọc local reader -> driver -> broadcast
                          orders: mỗi task đọc đoạn shuffle ngay trên executor của nó (AQEShuffleRead local)
                          tra bảng băm, KHÔNG sort, KHÔNG merge`;
  $('#j_plan').textContent = J.off
? `Plan đầu (cũng là plan chạy khi AQE tắt)
SortMergeJoin
:- Exchange hashpartitioning(store_id)     (phía orders)
+- Exchange hashpartitioning(store_id)     (phía stores)`
: `Plan cuối (isFinalPlan=true)
BroadcastHashJoin BuildLeft
:- BroadcastQueryStage
:  +- BroadcastExchange
:     +- AQEShuffleRead local
:        +- ShuffleQueryStage 0
:           +- Exchange hashpartitioning(store_id)
+- AQEShuffleRead local
   +- ShuffleQueryStage 1
      +- Exchange hashpartitioning(store_id)`;
  $('#j_note').innerHTML = J.off
? '<b>SortMergeJoin chia thành 3 stage:</b> hai stage map (mỗi bảng một stage) và một stage reduce. Cơ chế ghi và đọc file giống Exchange #1 và #2 ở trang Core flow.'
: '<b>Hai Exchange vẫn còn:</b> lúc AQE có số liệu thì shuffle write của cả hai phía đã xong, không hủy được. Cái tiết kiệm được là sort, merge, và việc fetch qua mạng ở stage reduce. Khi đọc từ Parquet (biết kích thước từ file), plan là BroadcastHashJoin ngay từ đầu và AQE không có gì để đổi.';
}
$('#aqeOff').onclick = () => { J.off = true; draw2(); };
$('#aqeOn').onclick = () => { J.off = false; draw2(); };
draw2();

/* ----- 3. skew ----- */
let split = false;
function draw3() {
  const nA = +$('#nA').value, nB = +$('#nB').value, gA = Math.max(1, Math.min(nA, +$('#gA').value));
  const A = Array.from({length: nA}, (_, i) => `A${7 + i}`), B = Array.from({length: nB}, (_, i) => `B${1 + i}`);
  const seg = (arr, c) => arr.map(x => h('span', {class: 'fileseg ' + c}, `p3 của ${x}`));
  const box = $('#skew'); box.innerHTML = '';
  if (!split) {
    box.append(h('div', {class: 'tk', style: 'margin-top:8px'}, h('b', {}, 'Task 2.3 (1 task, quá lớn)'), h('br'),
      'đọc đoạn p3 của cả ' + (nA + nB) + ' file, rồi sort và merge: ', ...seg(A, 'A'), ...seg(B, 'B')));
  } else {
    const groups = []; for (let i = 0; i < nA; i += gA) groups.push(A.slice(i, i + gA));
    box.append(h('p', {}, `Stage reduce có ${3 + groups.length} task: Task 2.0, 2.1, 2.2 giữ nguyên và ${groups.length} task con thay cho Task 2.3 (chạy song song, có thể ở executor khác nhau).`));
    groups.forEach((g, i) => box.append(h('div', {class: 'sub', style: 'margin:6px 0'}, h('b', {}, `Task con ${i + 1} của p3`), h('br'),
      'Phía orders (được chia): ', ...seg(g, 'A'), h('br'), 'Phía stores (được nhân bản): ', ...seg(B, 'B'))));
    box.append(h('p', {style: 'font-size:.85rem;color:var(--muted)'}, `Đoạn p3 của stores được đọc ${groups.length} lần (mỗi task con một lần). Chi phí đó là cái giá của việc tách, và chỉ rẻ khi phía còn lại nhỏ.`));
  }
}
['nA', 'nB', 'gA'].forEach(id => $('#' + id).oninput = draw3);
$('#skewSplit').onclick = () => { split = true; draw3(); };
$('#skewReset').onclick = () => { split = false; draw3(); };
draw3();
