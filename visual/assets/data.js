/* Dữ liệu SuperMart dùng chung cho mọi trang. Số liệu đo lấy từ docs/03-core-flow.md (lab 05_supermart_flow). */
const ORDERS = [
  {id:1, store:'S1', prod:'Sua',  amt:10, date:'2026-10-02', part:0},
  {id:2, store:'S2', prod:'Banh', amt:5,  date:'2026-10-03', part:0},
  {id:3, store:'S1', prod:'Sua',  amt:20, date:'2026-09-15', part:0},
  {id:4, store:'S3', prod:'Sua',  amt:7,  date:'2026-10-05', part:0},
  {id:9, store:'S4', prod:'Sua',  amt:12, date:'2026-10-10', part:1},
  {id:10,store:'S1', prod:'Sua',  amt:15, date:'2026-10-11', part:1},
  {id:11,store:'S2', prod:'Nuoc', amt:3,  date:'2026-08-01', part:1},
  {id:12,store:'S3', prod:'Banh', amt:11, date:'2026-10-12', part:1},
  {id:5, store:'S2', prod:'Sua',  amt:8,  date:'2026-10-06', part:2},
  {id:6, store:'S1', prod:'Banh', amt:6,  date:'2026-10-07', part:2},
  {id:7, store:'S4', prod:'Banh', amt:9,  date:'2026-10-08', part:2},
  {id:8, store:'S3', prod:'Nuoc', amt:4,  date:'2026-10-09', part:2},
];
const STORE_REGION = {S1:'Bac', S2:'Bac', S3:'Nam', S4:'Nam'};
/* Exchange #1: hash(region, product) % 4, đo được ở shuffle_files.py */
const PART_OF_KEY = {'Nam|Banh':0, 'Bac|Banh':1, 'Bac|Sua':3, 'Nam|Nuoc':3, 'Nam|Sua':3};
/* Kích thước từng đoạn (byte) của file shuffle #1: map 7, 8, 9 (đo được) */
const SEG_BYTES1 = {7:[0,86,0,100], 8:[86,0,0,100], 9:[86,86,0,104]};
/* Exchange #2: toàn bộ dữ liệu rơi vào p2; kích thước file map 10..13 (đo được) */
const FILE_BYTES2 = {10:86, 11:86, 12:113, 13:0};
const MAP1 = {0:7, 1:8, 2:9};          /* task Stage 1 -> mapId (TID) */
const MAP2 = {0:10, 1:11, 2:13, 3:12}; /* task Stage 2 (k) -> mapId; task 2.3 là TID 12, task 2.2 là TID 13 */
/* Vị trí executor trong lần chạy local-cluster[2,2,1024] (executors.py) */
const EXEC = {
  t1:{0:'E1',1:'E0',2:'E1'},
  t2:{0:'E1',1:'E0',2:'E0',3:'E1'},
  t3:{0:'E1',1:'E0',2:'E1',3:'E0'},
};
/* Đọc shuffle (byte) local / remote của từng task, đo được */
const READ_BYTES = {
  t2:{0:[86,86], 1:[0,172], 2:[0,0], 3:[204,100]},
  t3:{2:[199,86]},
};
const TID = {t1:{0:7,1:8,2:9}, t2:{0:10,1:11,2:13,3:12}, t3:{0:15,1:16,2:14,3:17}};

function derive(){
  const kept = ORDERS.filter(o => o.date >= '2026-10-01');
  const raw = ORDERS.map(o => ({...o, region:STORE_REGION[o.store], kept:o.date >= '2026-10-01'}));
  const partials = [];          /* {task, key, sum, ids, pk} */
  for (let t=0;t<3;t++){
    const m = {};
    kept.filter(o=>o.part===t).forEach(o=>{
      const key = STORE_REGION[o.store]+'|'+o.prod;
      (m[key] = m[key] || {task:t, key, sum:0, ids:[], pk:PART_OF_KEY[key]});
      m[key].sum += o.amt; m[key].ids.push(o.id);
    });
    Object.values(m).forEach(p=>partials.push(p));
  }
  const finals = {};            /* key -> {key,sum,ids,pk} */
  partials.forEach(p=>{
    const f = (finals[p.key] = finals[p.key] || {key:p.key, sum:0, ids:[], pk:p.pk});
    f.sum += p.sum; f.ids.push(...p.ids);
  });
  const ranks = {};
  Object.values(finals).forEach(f=>{ (ranks[f.key.split('|')[0]] = ranks[f.key.split('|')[0]] || []).push(f); });
  Object.values(ranks).forEach(a=>{ a.sort((x,y)=>y.sum-x.sum); a.forEach((f,i)=>f.rk=i+1); });
  return {raw, partials, finals:Object.values(finals).sort((a,b)=>a.key.localeCompare(b.key)||a.rk-b.rk), ranks};
}
const DERIVED = derive();

/* Tự kiểm: số liệu suy ra phải khớp bảng đo trong tài liệu */
function selfCheck(){
  const errs = [];
  const seg = {0:[0,0,0,0],1:[0,0,0,0],2:[0,0,0,0]};
  DERIVED.partials.forEach(p=>{ seg[p.task][p.pk]++; });
  /* số khóa trong từng đoạn: kích thước đo được tương ứng (0 | 1 khóa 86 | 2 khóa 100/104) */
  const expectKeys = {0:[0,1,0,2],1:[1,0,0,2],2:[1,1,0,2]};
  for (let t=0;t<3;t++) if (JSON.stringify(seg[t])!==JSON.stringify(expectKeys[t])) errs.push('segment keys t'+t+' '+seg[t]);
  const fin = Object.fromEntries(DERIVED.finals.map(f=>[f.key,f.sum]));
  const exp = {'Bac|Sua':33,'Bac|Banh':11,'Nam|Banh':20,'Nam|Sua':19,'Nam|Nuoc':4};
  if (JSON.stringify(Object.entries(exp).sort())!==JSON.stringify(Object.entries(fin).sort())) errs.push('finals '+JSON.stringify(fin));
  const top = DERIVED.finals.filter(f=>f.rk<=2).map(f=>f.key+'='+f.sum+'#'+f.rk).sort().join();
  if (top!=='Bac|Banh=11#2,Bac|Sua=33#1,Nam|Banh=20#1,Nam|Sua=19#2') errs.push('top2 '+top);
  return errs;
}
if (typeof module !== 'undefined') module.exports = {ORDERS, DERIVED, selfCheck};
