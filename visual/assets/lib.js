/* Hàm dùng chung: tạo phần tử, di chuyển có hoạt ảnh (FLIP), bộ điều khiển bước. */
if (window.parent !== window) document.documentElement.classList.add('embedded');
const $ = (s, r=document) => r.querySelector(s);
const $$ = (s, r=document) => [...r.querySelectorAll(s)];
function h(tag, attrs={}, ...kids){
  const e = document.createElement(tag);
  for (const [k,v] of Object.entries(attrs||{})){
    if (v===false || v==null) continue;
    if (k==='class') e.className = v;
    else if (k==='html') e.innerHTML = v;
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v===true ? '' : v);
  }
  kids.flat().forEach(c => { if (c!=null && c!==false) e.append(c.nodeType ? c : document.createTextNode(c)); });
  return e;
}
const REDUCED = matchMedia('(prefers-reduced-motion: reduce)').matches;
let ANIM_MS = 650;
/* Chuyển node sang container mới; nếu node đã hiển thị thì chạy hoạt ảnh bay từ vị trí cũ. */
function flipMove(node, target){
  if (node.parentNode === target) return;
  const first = node.getBoundingClientRect();
  const wasVisible = !node.hidden && first.width > 0;
  target.appendChild(node);
  if (REDUCED) return;
  const last = node.getBoundingClientRect();
  if (wasVisible){
    const dx = first.left - last.left, dy = first.top - last.top;
    if (dx || dy) node.animate([{transform:`translate(${dx}px,${dy}px)`,zIndex:5},{transform:'none',zIndex:5}],{duration:ANIM_MS,easing:'cubic-bezier(.2,.7,.2,1)'});
  } else {
    node.animate([{opacity:0,transform:'scale(.6)'},{opacity:1,transform:'none'}],{duration:ANIM_MS*.7});
  }
}

/* Mèo: mặt mèo nhỏ với vài biểu cảm; mood() báo biểu cảm cho shell (index.html) khi trang được nhúng. */
function catSvg(m = 'idle', size = 48) {
  const E = {
    idle: '<path d="M14 25q3 3 6 0M28 25q3 3 6 0" fill="none" stroke="var(--ink)" stroke-width="2.2" stroke-linecap="round"/>',
    run: '<g class="ey"><ellipse cx="17" cy="24" rx="2.6" ry="3.4" fill="var(--ink)"/><ellipse cx="31" cy="24" rx="2.6" ry="3.4" fill="var(--ink)"/><circle cx="17.9" cy="23" r=".9" fill="var(--panel)"/><circle cx="31.9" cy="23" r=".9" fill="var(--panel)"/></g>',
    happy: '<path d="M14 26q3-5 6 0M28 26q3-5 6 0" fill="none" stroke="var(--ink)" stroke-width="2.2" stroke-linecap="round"/><ellipse cx="13" cy="30" rx="3" ry="1.8" fill="var(--accent)" opacity=".5"/><ellipse cx="35" cy="30" rx="3" ry="1.8" fill="var(--accent)" opacity=".5"/>',
    alarm: '<circle cx="17" cy="24" r="4.2" fill="var(--ink)"/><circle cx="31" cy="24" r="4.2" fill="var(--ink)"/><circle cx="17" cy="24.5" r="1.1" fill="var(--panel)"/><circle cx="31" cy="24.5" r="1.1" fill="var(--panel)"/><path d="M40 12q2.6 3.4 0 5.4q-2.6-2-0-5.4z" fill="#7db7ff"/>',
    curious: '<g class="ey"><ellipse cx="17" cy="24" rx="2.6" ry="3.2" fill="var(--ink)"/><ellipse cx="31" cy="24" rx="3.3" ry="4" fill="var(--ink)"/><circle cx="18.2" cy="23" r=".9" fill="var(--panel)"/><circle cx="32.4" cy="22.6" r="1.2" fill="var(--panel)"/></g>'
  }[m] || '';
  const mouth = m === 'happy' ? '<path d="M20 33q4 5.5 8 0z" fill="var(--panel)"/><path d="M22.4 35.4q1.6 1.4 3.2 0q-1.6-1-3.2 0z" fill="var(--accent)"/>'
    : m === 'alarm' ? '<ellipse cx="24" cy="35" rx="2" ry="2.6" fill="var(--panel)"/>'
    : '<path d="M24 31.4v1.6M21 34q3 2 3-1.2M27 34q-3 2-3-1.2" fill="none" stroke="var(--ink)" stroke-width="1.5" stroke-linecap="round"/>';
  const tilt = m === 'curious' ? ' transform="rotate(-7 24 26)"' : '';
  const flat = m === 'alarm' ? '<path d="M8 20L5 8l9 6zM40 20l3-12-9 6z" fill="var(--panel)" stroke="var(--ink)" stroke-width="2.2" stroke-linejoin="round" opacity=".0"/>' : '';
  const q = m === 'curious' ? '<text x="39" y="12" font-size="11" font-weight="800" fill="var(--accent)" font-family="ui-rounded,system-ui">?</text>' : m === 'idle' ? '<text x="36" y="12" font-size="9" font-weight="800" fill="var(--accent)" font-family="ui-rounded,system-ui">z</text>' : '';
  return `<svg class="cat" data-m="${m}" viewBox="0 0 48 48" width="${size}" height="${size}" aria-hidden="true"><g${tilt}><path d="M8 20L10 4l11 8q3-.6 6 0l11-8 2 16q2 14-16 20Q6 34 8 20z" fill="var(--panel2)" stroke="var(--ink)" stroke-width="2.4" stroke-linejoin="round"/><path d="M12 8l5 4-5 3zM36 8l-5 4 5 3z" fill="var(--accent)"/>${flat}${E}<path d="M22 29h4l-2 2.4z" fill="var(--accent)"/>${mouth}<path d="M9 29l-6-1M9 32l-6 2M39 29l6-1M39 32l6 2" stroke="#8f98ab" stroke-width="1.4" stroke-linecap="round"/></g>${q}</svg>`;
}
/* Ảnh mèo con ngơ ngác kèm ??? nhấp nhô: dùng ở các hộp thoại bấm từ dấu i. */
function catLying(w = 92) {
  return `<span class="catpic" style="width:${w}px"><span class="qs"><i>?</i><i>?</i><i>?</i></span><img src="assets/cat-confused.jpg" width="${w}" height="${w}" alt="Mèo con ngơ ngác"></span>`;
}
let _mood = '';
function mood(m, tip = '') {
  const k = m + '|' + tip; if (k === _mood) return; _mood = k;
  if (window.parent !== window) window.parent.postMessage({spark: 'mood', m, tip}, '*');
}
function emptyCat(text, m = 'idle') { return `<div class="empty"><span>${catSvg(m, 54)}</span><p>${text}</p></div>`; }
document.addEventListener('DOMContentLoaded', () => { document.querySelectorAll('[data-lying]').forEach(e => { e.innerHTML = catLying(+e.dataset.lying || 92); }); });
document.addEventListener('DOMContentLoaded', () => document.querySelectorAll('[data-empty]').forEach(e => { e.innerHTML = emptyCat(e.dataset.empty, e.dataset.mood || 'idle'); }));

function setSpeed(ms){ ANIM_MS = ms; }

/* Bộ điều khiển: steps = [{title, apply(S), desc, src}]; initState() trả trạng thái rỗng; render(S, i, prev) vẽ. */
class Stepper {
  constructor({mount, steps, initState, render, info}){
    this.mount = mount; this.steps = steps; this.initState = initState; this.renderFn = render; this.info = info;
    this.i = 0; this.timer = null; this.speed = 1;
    this.build(); this.go(0);
  }
  setSteps(steps, keep=true){ const i=this.i; this.steps=steps; this.buildList(); this.go(keep ? Math.min(i, steps.length-1) : 0, true); }
  build(){
    const m = this.mount; m.innerHTML = '';
    this.prevB = h('button',{onclick:()=>this.go(this.i-1)},'Bước trước');
    this.playB = h('button',{class:'primary',onclick:()=>this.toggle()},'Chạy tự động');
    this.nextB = h('button',{onclick:()=>this.go(this.i+1)},'Bước sau');
    this.resetB = h('button',{onclick:()=>{this.stop();this.go(0)}},'Về đầu');
    this.range = h('input',{type:'range',min:0,max:this.steps.length-1,value:0,oninput:e=>{this.stop();this.go(+e.target.value)}});
    this.spd = h('select',{onchange:e=>{this.speed=+e.target.value; setSpeed(650/this.speed); if(this.timer){this.stop();this.play();}}},
      h('option',{value:.5},'Chậm'), h('option',{value:1,selected:true},'Vừa'), h('option',{value:2},'Nhanh'));
    this.cnt = h('span',{class:'badge'},'');
    m.append(h('div',{class:'controls'}, this.resetB,this.prevB,this.playB,this.nextB,this.range,this.cnt,h('label',{},'Tốc độ ',this.spd)));
    this.list = h('div',{class:'steplist'}); m.append(this.list); this.buildList();
  }
  buildList(){
    this.list.innerHTML=''; this.range.max=this.steps.length-1;
    this.steps.forEach((s,k)=>this.list.append(h('button',{title:s.title,onclick:()=>{this.stop();this.go(k)}}, (k)+'. '+(s.short||s.title))));
  }
  go(i, force=false){
    i = Math.max(0, Math.min(this.steps.length-1, i));
    const prev = this.i; if (i===prev && !force && this.rendered) return;
    this.i = i; const S = this.initState();
    for (let k=0;k<=i;k++) this.steps[k].apply(S);
    this.rendered = true;
    this.renderFn(S, i, prev);
    this.range.value = i; this.cnt.textContent = `Bước ${i}/${this.steps.length-1}`;
    this.prevB.disabled = i===0; this.nextB.disabled = i===this.steps.length-1;
    $$('button',this.list).forEach((b,k)=>{ b.classList.toggle('cur',k===i); b.classList.toggle('past',k<i); });
    if (this.info){ const s=this.steps[i]; this.info.innerHTML=''; this.info.append(h('h2',{},`${i}. ${s.title}`), h('div',{html:s.desc||''}), s.src?h('div',{class:'src'},'Nguồn: '+s.src):null); }
    { const s = this.steps[i], last = this.steps.length - 1;
      mood(i === 0 ? 'idle' : i === last ? 'happy' : /chết|lỗi|mất|FetchFailed/i.test(s.title) ? 'alarm' : this.timer ? 'run' : 'curious', s.title); }
    if (i===this.steps.length-1) this.stop();
  }
  play(){ this.playB.textContent='Dừng'; if(this.i===this.steps.length-1) this.go(0); this.timer=setInterval(()=>this.go(this.i+1), 2600/this.speed); }
  stop(){ if(this.timer){clearInterval(this.timer);this.timer=null;} this.playB.textContent='Chạy tự động'; }
  toggle(){ this.timer ? this.stop() : this.play(); }
}
function nav(active){
  if (window.parent !== window) return;   /* nhúng trong index.html: thanh tab của trang tổng quan thay cho header */
  const pages=[['index.html','Tổng quan'],['batch-flow.html','1. Core flow (batch)'],['shuffle-files.html','2. File shuffle'],['aqe.html','3. AQE'],['streaming.html','4. Streaming'],['versions.html','5. Phiên bản 3.x và 4.x']];
  const t = h('header',{class:'top'}, h('span',{class:'brand'},'Spark: flow trực quan'));
  pages.forEach(([u,n])=>t.append(h('a',{href:u,class:u===active?'on':''},n)));
  document.body.prepend(t);
}
