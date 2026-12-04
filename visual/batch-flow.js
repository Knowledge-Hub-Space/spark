nav('batch-flow.html');
const opt = {exec:false, fail:false};
const K = k => k.replace('|','·');
const PLAN = {
 client:`code (lazy): orders.filter(...).join(stores, "store_id")
  .groupBy("region","product_id").agg(sum("amount"))
  .withColumn("rk", row_number().over(Window.partitionBy("region").orderBy(desc("revenue"))))
  .filter("rk <= 2")
Chưa có dữ liệu nào được đọc. Chỉ khi gặp action (collect/write) mới chạy tiếp.`,
 A:`[A] Logical plan (chưa nói gì về cách chạy)
Filter (rk <= 2)
└─ Window [row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk]
   └─ Aggregate [region, product_id], [sum(amount) AS revenue]
      └─ Join Inner (store_id = store_id)
         ├─ Filter (order_date >= 2026-10-01)
         │  └─ Relation orders [5 cột] parquet
         └─ Relation stores [store_id, region] parquet`,
 B:`[B] Optimized: Catalyst viết lại cây
1. Thêm isnotnull(store_id), isnotnull(order_date): join inner loại khóa NULL nên lọc sớm
2. Column pruning: order_id không dùng nên bị bỏ, chỉ còn 3 cột đi tiếp
3. WindowGroupLimit: "chỉ lấy rank <= 2" nên mỗi nhóm giữ 2 dòng, cắt TRƯỚC khi shuffle
Filter ngày được đẩy xuống scan (PushedFilters).`,
 C:`[C] Physical plan (AQE tắt)
*(5) Filter (rk <= 2)
+- Window [row_number() ... AS rk]
   +- WindowGroupLimit [region], [revenue DESC], row_number(), 2, Final
      +- *(4) Sort [region ASC, revenue DESC]
         +- Exchange hashpartitioning(region, 4)                 === SHUFFLE #2 ===
            +- WindowGroupLimit ... Partial
               +- *(3) Sort [region ASC, revenue DESC]
                  +- *(3) HashAggregate(sum)                      cộng cuối
                     +- Exchange hashpartitioning(region, product_id, 4)   === SHUFFLE #1 ===
                        +- *(2) HashAggregate(partial_sum)        cộng tạm
                           +- *(2) BroadcastHashJoin [store_id], Inner
                              :- *(2) Filter(...) <- FileScan orders
                              +- BroadcastExchange <- FileScan stores`,
 D:`[D] DAG: cắt tại mỗi Exchange
JOB A  Stage 0 (1 task): scan stores -> driver -> broadcast
JOB B  Stage 1 (3 task): scan orders -> filter -> join(broadcast) -> partial_sum  | ghi shuffle #1
       Stage 2 (4 task): đọc shuffle #1 -> sum cuối -> sort -> WindowGroupLimit Partial | ghi shuffle #2
       Stage 3 (4 task): đọc shuffle #2 -> sort -> WindowGroupLimit -> Window -> Filter -> kết quả
Số task: stage đọc file = số input partition (3); stage sau Exchange = spark.sql.shuffle.partitions (4).`,
 E:`[E] Executor nhận việc
Driver (TaskScheduler) giao task cho slot trống của các executor.
Mỗi task: nhận (binary plan + partition + vị trí shuffle block) -> chạy -> ghi shuffle file hoặc kết quả -> báo driver.
Task không biết gì về task khác; mọi trao đổi đi qua shuffle.`,
};
const PHASES=[['client','Client'],['A','[A] Logical'],['B','[B] Optimized'],['C','[C] Physical'],['D','[D] DAG'],['E','[E] Task']];
let curPlan='client';
PHASES.forEach(([k,n],i)=>{
  if(i) $('#pipe').append(h('span',{class:'arr'},'→'));
  $('#pipe').append(h('button',{'data-k':k,onclick:()=>{curPlan=k;showPlan();}},n));
});
$('#pipe').append(h('span',{class:'arr'},'⋯'),h('a',{href:'aqe.html'},'[F] AQE: trang riêng'));
function showPlan(){ $('#plantext').textContent=PLAN[curPlan]; $$('#pipe button').forEach(b=>b.classList.toggle('on',b.dataset.k===curPlan)); }
showPlan();

/* ===== dựng canvas ===== */
const cv = $('#canvas');
const col = (title,...k) => h('div',{class:'col'},h('h3',{},title),...k);
const slotOf = id => $('#'+id);
function taskBox(st,k){
  const id=`t${st}_${k}`;
  return h('div',{class:'box task',id:'box_'+id,onclick:()=>showTask(st,k)},
    h('h4',{},h('span',{},`Task ${st}.${k}`),h('span',{},h('span',{class:'tag ex',id:'ex_'+id}),' ',h('span',{class:'tag',id:'tid_'+id}))),
    h('div',{class:'slot',id}), h('div',{class:'note',id:'note_'+id}));
}
function fileBox(map,exchange){
  const segs=[0,1,2,3].map(p=>h('div',{class:'seg'},h('span',{class:'lbl',id:`lbl_f${map}_p${p}`},'p'+p),h('div',{class:'slot',id:`f${map}_p${p}`})));
  return h('div',{class:'box file',id:'box_f'+map,onclick:()=>showFile(map,exchange)},
    h('h4',{},h('span',{class:'mono'},`shuffle_${exchange-1}_${map}_0`),h('span',{class:'tag ex',id:'exf_'+map})), ...segs, h('div',{class:'note',id:'note_f'+map}));
}
const storage=['P0','P1','P2'].map((p,i)=>h('div',{class:'box',id:'box_'+p},h('h4',{},`part-${i}.parquet`,h('span',{class:'tag'},'4 dòng')),h('div',{class:'slot',id:p})));
cv.append(
  col('Storage',...storage,h('div',{class:'box',id:'box_stores'},h('h4',{},'stores.parquet',h('span',{class:'tag'},'4 dòng')),h('div',{class:'slot',id:'stores'}))),
  col('Stage 1 (3 task)',h('div',{class:'dagstage',id:'dag1'},...[0,1,2].map(k=>taskBox(1,k)))),
  col('Exchange #1: file shuffle',...[7,8,9].map(m=>fileBox(m,1))),
  col('Stage 2 (4 task)',h('div',{class:'dagstage',id:'dag2'},...[0,1,2,3].map(k=>taskBox(2,k)))),
  col('Exchange #2: file shuffle',...[10,11,12,13].map(m=>fileBox(m,2))),
  col('Stage 3 (4 task)',h('div',{class:'dagstage',id:'dag3'},...[0,1,2,3].map(k=>taskBox(3,k)))),
  col('Kết quả (về driver)',h('div',{class:'box',id:'box_result'},h('h4',{},'rk <= 2'),h('div',{class:'slot',id:'result'}))),
);
Object.entries(STORE_REGION).forEach(([st,r])=>$('#stores').append(h('span',{class:'chip raw '+(r==='Bac'?'bac':'nam'),style:'cursor:default'},`${st}→${r}`)));
const limbo=h('div',{id:'limbo',hidden:true}); document.body.append(limbo);

/* ===== chip ===== */
const chips={};
function mk(id,cls,ids,labelFn){ const e=h('span',{class:'chip '+cls,id:'c_'+id,hidden:true,onclick:()=>traceChip(id)}); chips[id]={el:e,ids,labelFn,cls}; limbo.append(e); }
DERIVED.raw.forEach(o=>mk('o'+o.id,'raw',[o.id],S=>S.joined&&o.kept?`#${o.id} ${o.region}·${o.prod} ${o.amt}`:`#${o.id} ${o.store}·${o.prod} ${o.amt} ${o.date.slice(5)}`));
DERIVED.partials.forEach(p=>mk(`p${p.task}_${p.key}`,'part',p.ids,()=>`${K(p.key)} = ${p.sum}`));
DERIVED.finals.forEach(f=>mk('f_'+f.key,'fin',f.ids,S=>`${K(f.key)} = ${f.sum}`+(S.ranked?` · rk${f.rk}`:'')));
const pid=(p)=>`p${p.task}_${p.key}`, fid=f=>'f_'+f.key;
const partOfFinal = f=>f.pk;
const regCls = k => k.startsWith('Bac')?'bac':'nam';

/* ===== steps ===== */
function buildSteps(){
  const ST=[];
  const add=(s)=>ST.push(s);
  add({short:'Dữ liệu',title:'Dữ liệu nằm trên storage',desc:'12 hóa đơn trong 3 file Parquet (P0, P1, P2). Mỗi file sẽ trở thành một input partition. Bảng <code>stores</code> chỉ có 4 dòng. Hai hóa đơn #3 (tháng 9) và #11 (tháng 8) nằm ngoài quý 4, sẽ bị lọc.',src:'03-core-flow 0.1',
    apply:S=>{S.phase='client'; DERIVED.raw.forEach(o=>S.place['o'+o.id]='P'+o.part); S.stores=true;}});
  add({short:'Plan',title:'Client gửi truy vấn, driver dựng plan [A] đến [D]',desc:'Code chỉ xây cây (lazy). Khi có action, driver chạy Parse, Analyze, Optimize, chọn Physical plan, rồi cắt DAG tại mỗi Exchange: 1 stage broadcast và 3 stage chính. <b>Nhấn các nhãn [A] đến [E] ở trên</b> để xem plan thật của từng bước.',src:'03-core-flow 1.2 đến 1.5',
    apply:S=>{S.phase='D'; S.dag=true; S.activeBoxes.push('dag1','dag2','dag3');}});
  add({short:'Stage 0',title:'Stage 0: broadcast bảng stores',desc:'Bảng nhỏ được đọc về driver rồi phát cho mọi executor (BroadcastExchange). Nhờ vậy <b>orders không phải shuffle để join</b>.',src:'03-core-flow 1.4, 1.5',
    apply:S=>{S.bcast=true; S.activeBoxes.push('box_stores');}});
  add({short:'Stage 1 đọc',title:'Stage 1: 3 task, mỗi task đọc một file',desc:'Số task của stage đọc file bằng số input partition (3). Task 1.k đọc file P<i>k</i>. Các hóa đơn bay từ storage vào task của mình.',src:'03-core-flow 1.7 Stage 1',
    apply:S=>{S.phase='E'; DERIVED.raw.forEach(o=>S.place['o'+o.id]=`t1_${o.part}`); [0,1,2].forEach(k=>S.activeBoxes.push('box_t1_'+k));}});
  add({short:'Filter',title:'Filter: order_date >= 2026-10-01',desc:'Hai hóa đơn ngoài quý bị loại ngay trong task (đơn #3 ở Task 1.0, đơn #11 ở Task 1.1). Task 1.2 giữ cả 4. Spark còn đẩy filter này xuống scan để bỏ qua cả row group không khớp.',src:'03-core-flow 1.7',
    apply:S=>{DERIVED.raw.filter(o=>!o.kept).forEach(o=>S.cls['o'+o.id].add('dropped'));}});
  add({short:'Join',title:'Join với bản broadcast của stores: gắn region',desc:'Mỗi task tra <code>store_id</code> trong bản broadcast nằm sẵn ở executor. S1 và S2 thuộc <span style="color:var(--bac)"><b>Bac</b></span>, S3 và S4 thuộc <span style="color:var(--nam)"><b>Nam</b></span>. Dòng bị loại biến mất.',src:'03-core-flow 1.7',
    apply:S=>{S.joined=true; DERIVED.raw.filter(o=>!o.kept).forEach(o=>S.hide['o'+o.id]=true);}});
  add({short:'Cộng tạm',title:'partial_sum: cộng tạm theo (region, product) trong từng task',desc:'Mỗi task cộng các dòng cùng khóa của <b>riêng mình</b> để giảm dữ liệu trước khi shuffle. Task 1.0 còn 3 khóa, Task 1.1 còn 3, Task 1.2 còn 4: từ 10 dòng xuống 10 tổng tạm (chưa gộp được vì khóa chưa gặp nhau).',src:'03-core-flow 1.7',
    apply:S=>{DERIVED.raw.filter(o=>o.kept).forEach(o=>S.hide['o'+o.id]=true); DERIVED.partials.forEach(p=>{S.place[pid(p)]=`t1_${p.task}`;});}});
  add({short:'Shuffle write #1',title:'Shuffle write #1: mỗi task ghi 1 file chia thành 4 đoạn',desc:'Mỗi tổng tạm được đưa vào đoạn <code>p = hash(region, product) % 4</code> của file shuffle của task. Mỗi task ghi <b>một file .data và một file .index</b>, không phải 4 file. Số byte là số đo thật. Driver ghi nhớ file nằm ở executor nào (MapStatus).',src:'03-core-flow 1.7, lab shuffle_files.py',
    apply:S=>{S.bytes1=true; S.ms1=true; DERIVED.partials.forEach(p=>{S.place[pid(p)]=`f${MAP1[p.task]}_p${p.pk}`;}); [7,8,9].forEach(m=>S.activeBoxes.push('box_f'+m));}});
  ST.push(...(opt.fail?failSteps():[]));
  add({short:'Shuffle read #1',title:'Stage 2: task k kéo đoạn pk từ CẢ 3 file',desc:'Stage 2 có 4 task (spark.sql.shuffle.partitions). Task 2.k hỏi driver "đoạn p<i>k</i> nằm ở đâu" rồi lấy đoạn p<i>k</i> của file 7, 8, 9. Task 2.2 không có gì để đọc. File của Stage 1 <b>vẫn nằm trên đĩa</b> executor.'+(opt.exec&&!opt.fail?' <b>Xem tag local/remote trên từng task.</b>':''),src:'03-core-flow 1.7 Stage 2, executors.py',
    apply:S=>{S.phase='E'; S.read1=true; DERIVED.partials.forEach(p=>{S.place[pid(p)]=`t2_${p.pk}`;}); [0,1,2,3].forEach(k=>S.activeBoxes.push('box_t2_'+k));}});
  add({short:'Cộng cuối',title:'sum cuối: gộp các tổng tạm cùng khóa',desc:'Giờ mọi tổng tạm cùng khóa đã về cùng một task nên cộng được: (Bac,Sua) = 10 + 15 + 8 = 33. Đây chính là lý do cần shuffle: <b>các mảnh của cùng một khóa nằm rải ở nhiều task</b>.',src:'03-core-flow 1.7',
    apply:S=>{DERIVED.partials.forEach(p=>S.hide[pid(p)]=true); DERIVED.finals.forEach(f=>S.place[fid(f)]=`t2_${f.pk}`);}});
  add({short:'Shuffle write #2',title:'Sort, WindowGroupLimit (Partial), rồi shuffle write #2 theo region',desc:'Exchange #2 phân phối theo <code>hash(region) % 4</code>. Cả Bac và Nam đều rơi vào <b>p2</b>, nên mọi dữ liệu nằm ở đoạn p2 của mỗi file (86, 86, 113, 0 byte). Mỗi task giữ tối đa 2 dòng mỗi region trước khi ghi nên ở đây chưa cắt dòng nào.',src:'03-core-flow 1.7 Stage 2 và S2.c',
    apply:S=>{S.bytes2=true; S.ms2=true; DERIVED.finals.forEach(f=>S.place[fid(f)]=`f${MAP2[f.pk]}_p2`); [10,11,12,13].forEach(m=>S.activeBoxes.push('box_f'+m));}});
  add({short:'Stage 3',title:'Stage 3: task 3.2 kéo đoạn p2 của CẢ 4 file',desc:'Vì <code>PARTITION BY region</code> cần mọi dòng cùng region ở cùng chỗ, và hash(region) cho p2, <b>chỉ Task 3.2 có dữ liệu</b>; 3.0, 3.1, 3.3 rỗng. Đây là gốc của skew: tải dồn vào ít task khi có ít region.',src:'03-core-flow 1.7 Stage 3',
    apply:S=>{S.read2=true; DERIVED.finals.forEach(f=>S.place[fid(f)]='t3_2'); [0,1,2,3].forEach(k=>S.activeBoxes.push('box_t3_'+k));}});
  add({short:'Rank',title:'Sort theo region, revenue DESC; rank; lọc rk <= 2',desc:'Mỗi region xếp theo doanh thu giảm dần: Bac (Sua 33, Banh 11); Nam (Banh 20, Sua 19, Nuoc 4). Dòng <b>(Nam, Nuoc) hạng 3 bị loại</b> bởi <code>rk <= 2</code>.',src:'03-core-flow 1.7',
    apply:S=>{S.ranked=true; DERIVED.finals.filter(f=>f.rk>2).forEach(f=>S.cls[fid(f)].add('dropped'));}});
  add({short:'Kết quả',title:'Kết quả về driver: 4 dòng',desc:'Khớp đáp án ở 0.3: Bac-Sua 33 (hạng 1), Bac-Banh 11 (2), Nam-Banh 20 (1), Nam-Sua 19 (2). Khối lượng dữ liệu qua các bước: 12, 10, 10, 10, 5, 5, 4 dòng.',src:'03-core-flow 0.3, 1.8',
    apply:S=>{DERIVED.finals.forEach(f=>{ if(f.rk<=2) S.place[fid(f)]='result'; else S.hide[fid(f)]=true; }); S.done=true;}});
  return ST;
}
function failSteps(){ return [
 {short:'E1 chết',title:'Sự cố (minh họa): executor E1 chết sau Stage 1',desc:'E1 đang giữ file shuffle của Task 1.0 và Task 1.2 (<code>shuffle_0_7_0</code>, <code>shuffle_0_9_0</code>). Chúng mất cùng executor. <b>Đây là minh họa theo mục 1.9; lab không ép được executor chết giữa hai stage.</b> Spark không lưu kết quả trung gian ở nơi nào khác.',src:'03-core-flow 1.9',
   apply:S=>{S.lost={f7:1,f9:1}; DERIVED.partials.filter(p=>p.task!==1).forEach(p=>S.hide[pid(p)]=true); S.cls['box_f7'].add('warn');S.cls['box_f9'].add('warn');}},
 {short:'FetchFailed',title:'Task 2.x báo FetchFailed; driver đánh dấu MapStatus mất',desc:'Khi Task 2.k cố lấy đoạn từ file đã mất, nó báo <code>FetchFailed</code>. DAGScheduler xóa các map output đó khỏi MapOutputTracker và biết cần chạy lại stage cha, nhưng <b>chỉ những task bị mất</b>.',src:'03-core-flow 1.9',
   apply:S=>{S.ms1lost=true; [0,1,2,3].forEach(k=>S.cls['box_t2_'+k].add('warn'));}},
 {short:'Chạy lại',title:'Driver chạy lại CHỈ Task 1.0 và 1.2 (trên executor còn sống)',desc:'Task 1.1 (file ở E0) còn nguyên nên không chạy lại. Hai task kia đọc lại P0, P2, lọc, join, cộng tạm và ghi lại file shuffle. Lineage (công thức) cho phép dựng lại; không cần bản sao. <b>Tính an toàn của việc chạy lại phụ thuộc task có tất định không</b>: xem trang Phiên bản (N7).',src:'03-core-flow 1.9, N7',
   apply:S=>{S.lost={}; S.retry=true; S.ms1lost=false; DERIVED.partials.filter(p=>p.task!==1).forEach(p=>S.hide[pid(p)]=false);}},
];}

/* ===== trạng thái và render ===== */
let trace=null; let detailSel=null;
function initState(){
  const cls=new Proxy({}, {get:(t,k)=>t[k]||(t[k]=new Set())});
  return {place:{}, hide:{}, cls, activeBoxes:[], phase:'client', joined:false, ranked:false};
}
function render(S,i,prev){
  const retried = S.retry;
  /* chip */
  Object.entries(chips).forEach(([id,c])=>{
    const target = S.place[id] ? document.getElementById(S.place[id]) : null;
    const hidden = !target || S.hide[id]===true;
    c.el.textContent = c.labelFn(S);
    c.el.className='chip '+c.cls;
    if (c.cls==='raw' && S.joined){ const o=DERIVED.raw.find(x=>'o'+x.id===id); if(o&&o.kept) c.el.classList.add(o.region==='Bac'?'bac':'nam'); }
    if ((c.cls==='part'||c.cls==='fin')) c.el.classList.add(regCls(id.includes('Bac')?'Bac':'Nam'));
    S.cls[id].forEach(x=>c.el.classList.add(x));
    if (trace){ const hit=c.ids.some(x=>trace.has(x)); c.el.classList.add(hit?'trace':'dim'); }
    if (hidden){ c.el.hidden=true; }
    else if (c.el.hidden){ target.appendChild(c.el); c.el.hidden=false; if(!REDUCED) c.el.animate([{opacity:0,transform:'scale(.6)'},{opacity:1,transform:'none'}],{duration:ANIM_MS*.7}); }
    else flipMove(c.el,target);
  });
  /* hộp */
  $$('.box').forEach(b=>b.classList.remove('active','warn'));
  $$('.dagstage').forEach(b=>b.classList.toggle('show',!!S.dag));
  S.activeBoxes.forEach(id=>{const b=document.getElementById(id); if(b) b.classList.add('active');});
  Object.entries(S.cls).forEach(([k,set])=>{ if(k.startsWith('box_')) set.forEach(x=>document.getElementById(k)?.classList.add(x)); });
  /* nhãn task / file */
  [1,2,3].forEach(st=>[0,1,2,3].forEach(k=>{
    const id=`t${st}_${k}`, exEl=document.getElementById('ex_'+id); if(!exEl) return;
    let ex=EXEC['t'+st][k]; if(retried && st===1 && k!==1) ex='E0';
    exEl.textContent=ex; exEl.className='tag ex '+ex.toLowerCase();
    document.getElementById('tid_'+id).textContent='TID '+TID['t'+st][k];
    $('#box_'+id).classList.remove('e0','e1'); $('#box_'+id).classList.add(ex.toLowerCase());
    let note='';
    if(st===1&&S.bytes1){ const m=MAP1[k]; note=`ghi ${SEG_BYTES1[m].reduce((a,b)=>a+b,0)} B`+(retried&&k!==1?' (chạy lại)':''); }
    if(st===2&&S.read1&&opt.exec&&!opt.fail){ const [l,r]=READ_BYTES.t2[k]; note=(l+r)?`local ${l} B · remote ${r} B`:'không có gì để đọc'; }
    if(st===2&&S.bytes2){ note=(note?note+' | ':'')+`ghi ${FILE_BYTES2[MAP2[k]]} B`; }
    if(st===3&&S.read2&&opt.exec&&!opt.fail&&k===2){ note='local 199 B · remote 86 B'; }
    if(st===3&&S.read2&&k!==2) note='rỗng';
    document.getElementById('note_'+id).textContent=note;
  }));
  [7,8,9,10,11,12,13].forEach(m=>{
    const ex = m<=9 ? EXEC.t1[Object.keys(MAP1).find(k=>MAP1[k]===m)] : EXEC.t2[Object.keys(MAP2).find(k=>MAP2[k]===m)];
    let e=ex; if(retried && (m===7||m===9)) e='E0';
    const t=document.getElementById('exf_'+m); t.textContent=e; t.className='tag ex '+e.toLowerCase();
    $('#box_f'+m).classList.remove('e0','e1'); $('#box_f'+m).classList.add(e.toLowerCase());
    const show = m<=9 ? S.bytes1 : S.bytes2;
    [0,1,2,3].forEach(p=>{ const l=document.getElementById(`lbl_f${m}_p${p}`);
      const b = m<=9 ? SEG_BYTES1[m][p] : (p===2?FILE_BYTES2[m]:0);
      l.textContent = show ? `p${p} ${b}B` : 'p'+p; l.style.opacity = show&&b===0 ? .4 : 1; });
    [0,1,2,3].forEach(p=>{ const b = m<=9 ? SEG_BYTES1[m][p] : (p===2?FILE_BYTES2[m]:0); const rd = m<=9 ? S.read1 : S.read2; document.getElementById(`lbl_f${m}_p${p}`).parentNode.classList.toggle('kept', !!rd && b>0 && !(S.lost&&S.lost['f'+m])); });
    const fb = m<=9 ? SEG_BYTES1[m].reduce((a,b)=>a+b,0) : FILE_BYTES2[m];
    document.getElementById('note_f'+m).textContent = show ? (m<=9?`.data ${fb} B + .index 40 B`:(fb?`.data ${fb} B + .index 40 B`:'chỉ có .index (0 dòng)')) : '';
    if (S.lost && S.lost['f'+m]) { $('#box_f'+m).classList.add('warn'); document.getElementById('note_f'+m).textContent='MẤT cùng executor'; }
  });
  $('#canvas').classList.toggle('execview',opt.exec); $('#canvas').classList.toggle('noexec',!opt.exec);
  /* pipeline */
  curPlan = S.phase; showPlan();
  /* driver */
  const rows=[];
  if(S.ms1){ rows.push(['Shuffle 0 (Exchange #1)']); [[7,0],[8,1],[9,2]].forEach(([m,k])=>{ let e=EXEC.t1[k]; if(retried&&k!==1)e='E0'; const lost=S.ms1lost&&k!==1; rows.push([`map ${m} @ ${e}`, lost?'MẤT':SEG_BYTES1[m].join(' / ')+' B', lost]); }); }
  if(S.ms2){ rows.push(['Shuffle 1 (Exchange #2)']); [10,11,12,13].forEach(m=>{ const k=Object.keys(MAP2).find(x=>MAP2[x]===m); rows.push([`map ${m} @ ${EXEC.t2[k]}`, FILE_BYTES2[m]+' B (p2)']); }); }
  $('#driver').innerHTML = rows.length ? rows.map(r=>r.length===1?`<div style="margin-top:6px"><b>${r[0]}</b></div>`:`<div class="${r[2]?'lostrow':''}">${r[0]} : ${r[1]}</div>`).join('')+'<div style="margin-top:6px;color:var(--muted)">Driver giữ vị trí và kích thước từng đoạn; executor giữ chính file.</div>' : '<span style="color:var(--muted)">Chưa có shuffle nào được ghi.</span>';
  refreshDetail();
}
const stepper = new Stepper({mount:$('#stepper'), steps:buildSteps(), initState, render, info:$('#info')});
$('#optExec').onclick=e=>{opt.exec=!opt.exec; e.target.classList.toggle('on',opt.exec); stepper.go(stepper.i,true);};
$('#optFail').onclick=e=>{opt.fail=!opt.fail; e.target.classList.toggle('on',opt.fail); stepper.setSteps(buildSteps(),false); };

/* ===== tương tác ===== */
function traceChip(id){
  const c=chips[id]; const set=new Set(c.ids);
  trace = (trace && c.ids.every(x=>trace.has(x)) && trace.size===set.size) ? null : set;
  stepper.go(stepper.i,true); showLineage(c);
}
function showLineage(c){
  const box=$('#lineage');
  if(!trace){ box.innerHTML='<h3>Lần theo một hóa đơn</h3>'+emptyCat('Nhấn vào một hóa đơn hoặc một tổng để thấy đường đi của nó qua các stage.','curious'); return; }
  const L=[]; const ids=[...trace];
  if(ids.length===1){
    const o=DERIVED.raw.find(x=>x.id===ids[0]);
    L.push(`Hóa đơn <b>#${o.id}</b>: cửa hàng ${o.store}, ${o.prod}, ${o.amt}, ngày ${o.date}. Nằm trong file P${o.part}, do <b>Task 1.${o.part}</b> đọc.`);
    if(!o.kept){ L.push(`<span class="x">Bị loại ở filter</span>: ngày ${o.date} nhỏ hơn 2026-10-01. Không đi tiếp.`); }
    else{
      const key=o.region+'|'+o.prod, p=DERIVED.partials.find(x=>x.task===o.part&&x.key===key), f=DERIVED.finals.find(x=>x.key===key);
      L.push(`Join: ${o.store} thuộc region <b>${o.region}</b>.`);
      L.push(`Cộng tạm trong Task 1.${o.part}: <b>${K(key)} = ${p.sum}</b> (gồm đơn ${p.ids.map(x=>'#'+x).join(', ')}).`);
      L.push(`Shuffle write #1: ghi vào <code>shuffle_0_${MAP1[o.part]}_0</code>, đoạn <b>p${p.pk}</b>.`);
      L.push(`Shuffle read #1: <b>Task 2.${f.pk}</b> kéo đoạn p${f.pk} của cả 3 file; cộng cuối <b>${K(key)} = ${f.sum}</b> (từ ${f.ids.length} đơn: ${f.ids.map(x=>'#'+x).join(', ')}).`);
      L.push(`Shuffle write #2: Task 2.${f.pk} ghi vào <code>shuffle_1_${MAP2[f.pk]}_0</code>, đoạn p2.`);
      L.push(`Stage 3: Task 3.2 xếp hạng trong region ${o.region}: <b>rk ${f.rk}</b>` + (f.rk<=2?' (nằm trong kết quả).':' <span class="x">(bị loại bởi rk <= 2)</span>.'));
    }
  } else {
    L.push(`Tổng này gộp từ các hóa đơn: ${ids.map(x=>'#'+x).join(', ')}. Các ô đang được tô sáng là những ô có chung hóa đơn nguồn.`);
  }
  box.innerHTML='<h3>Lần theo một hóa đơn</h3><ol style="padding-left:18px;margin:4px 0">'+L.map(x=>`<li>${x}</li>`).join('')+'</ol><button onclick="trace=null;stepper.go(stepper.i,true);showLineage()">Bỏ tô sáng</button>';
}
function showTask(st,k){ detailSel={t:'task',st,k}; refreshDetail(); }
function showFile(m,ex){ detailSel={t:'file',m,ex}; refreshDetail(); }
function refreshDetail(){
  const d=$('#detail'); if(!detailSel){return;}
  if(detailSel.t==='task'){
    const {st,k}=detailSel, ex=EXEC['t'+st][k], tid=TID['t'+st][k];
    const info = {
      1:`Đọc file P${k} (4 dòng), lọc, join broadcast, cộng tạm, ghi shuffle #1 (${SEG_BYTES1[MAP1[k]].reduce((a,b)=>a+b,0)} B).`,
      2:`Kéo đoạn p${k} từ file 7, 8, 9 (${READ_BYTES.t2[k][0]} B local, ${READ_BYTES.t2[k][1]} B remote), cộng cuối, sort, WindowGroupLimit Partial, ghi shuffle #2 (${FILE_BYTES2[MAP2[k]]} B).`,
      3:k===2?'Kéo đoạn p2 của cả 4 file (199 B local, 86 B remote), sort, WindowGroupLimit, Window, filter rk <= 2, trả 4 dòng về driver.':'Không có dữ liệu để đọc (đoạn p'+k+' rỗng ở mọi file), kết thúc ngay.'}[st];
    d.innerHTML=`<h3>Task ${st}.${k}</h3><table class="t"><tr><th>Executor</th><td>${ex} (đo được)</td></tr><tr><th>TID</th><td>${tid}</td></tr></table><p>${info}</p><p style="color:var(--muted)">Kết quả nằm ở <b>đĩa executor ${ex}</b> (nếu là file shuffle), không đi qua driver. Bộ nhớ của task (bảng băm, buffer) được giải phóng khi task kết thúc.</p>`;
  } else {
    const {m,ex}=detailSel; const seg=ex===1?SEG_BYTES1[m]:[0,0,FILE_BYTES2[m],0];
    const off=[0]; seg.forEach(b=>off.push(off[off.length-1]+b));
    d.innerHTML=`<h3>shuffle_${ex-1}_${m}_0 (mapId = TID ${m})</h3>
    <p>Một file <code>.data</code> chứa 4 đoạn nối nhau theo thứ tự p0..p3, và một file <code>.index</code> chứa 5 offset (8 byte mỗi offset, big-endian).</p>
    <table class="t"><tr><th>đoạn</th>${[0,1,2,3].map(p=>`<th>p${p}</th>`).join('')}</tr><tr><th>byte</th>${seg.map(b=>`<td>${b}</td>`).join('')}</tr><tr><th>offset bắt đầu</th>${off.slice(0,4).map(b=>`<td>${b}</td>`).join('')}</tr></table>
    <p class="mono">.index = [${off.join(', ')}]</p>
    <p>Reduce task k đọc <code>.index</code> để biết đoạn pk bắt đầu và kết thúc ở đâu trong <code>.data</code>, rồi đọc đúng khoảng đó. Xem trang <a href="shuffle-files.html">File shuffle</a>.</p>`;
  }
}
