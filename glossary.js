/* 术语表：把文字里的专业术语变成可点的小按钮，点开看全称、中文、怎么读、白话。数据在 data/glossary.json */
(()=>{
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let G=null,RE=null,MAP={},ld=null;
function build(){MAP={};const ms=[];for(const g of G)for(const m of g.m){MAP[esc(m)]=g;ms.push(esc(m))}
  ms.sort((a,b)=>b.length-a.length);
  RE=ms.length?new RegExp(ms.map(m=>{const e=m.replace(/[.*+?^${}()|[\]\\]/g,'\\$&');return /^[A-Za-z0-9]/.test(m)?`(?<![A-Za-z0-9_])${e}(?![A-Za-z0-9_])`:m==='去重'?e+'(?![传试新写])':e}).join('|'),'g'):null}
function load(){if(G)return Promise.resolve(G);if(!ld)ld=Promise.all([fetch('data/glossary.json',{cache:'no-cache'}).then(r=>r.json()).catch(()=>[]),Say.load()]).then(([d])=>{G=d;build();css();return G});return ld}
/* html 已经转义过；只替换标签外的文字。seen：同一块里每个术语只标第一次 */
function link(html,seen){if(!RE)return html;seen=seen||new Set();
  return String(html).replace(/(<[^>]+>)|([^<]+)/g,(all,tag,text)=>tag?tag:text.replace(RE,m=>{const g=MAP[m];if(!g||seen.has(g.t))return m;seen.add(g.t);return `<button type="button" class="gl" data-gl="${esc(g.t)}">${m}</button>`}))}
function find(text){if(!RE)return [];const out=[],seen=new Set();for(const m of esc(text).matchAll(RE)){const g=MAP[m[0]];if(g&&!seen.has(g.t)){seen.add(g.t);out.push(g)}}return out}
const get=t=>G&&G.find(g=>g.t===t);
const card=g=>`<div class="gl-h"><b>${esc(g.t)}</b>${g.full&&g.full!==g.t?`<span>${esc(g.full)}</span>`:''}</div><div class="gl-zh">${esc(g.zh)}</div>${Say.line(g.au,g.say,'gl-say')}<p>${esc(g.plain)}</p>`;
let pop=null;
function show(btn){const g=get(btn.dataset.gl);if(!g)return;hide();
  pop=document.createElement('div');pop.className='gl-pop';pop.setAttribute('role','dialog');pop.innerHTML=card(g)+'<button type="button" class="gl-x" aria-label="关闭">✕</button>';
  document.body.appendChild(pop);const r=btn.getBoundingClientRect();const w=Math.min(340,innerWidth-16);pop.style.width=w+'px';
  let x=Math.min(Math.max(8,r.left),innerWidth-w-8);let y=r.bottom+6;if(y+pop.offsetHeight>innerHeight-8)y=Math.max(8,r.top-pop.offsetHeight-6);
  pop.style.left=x+'px';pop.style.top=y+'px';btn.setAttribute('aria-expanded','true');pop._b=btn}
function hide(){if(pop){if(pop._b)pop._b.setAttribute('aria-expanded','false');pop.remove();pop=null}}
document.addEventListener('click',e=>{const b=e.target.closest('.gl');if(b){e.preventDefault();e.stopPropagation();if(pop&&pop._b===b)return hide();return show(b)}
  if(pop&&(!pop.contains(e.target)||e.target.closest('.gl-x')))hide()},true);
document.addEventListener('keydown',e=>{if(e.key==='Escape')hide()});
addEventListener('scroll',hide,{passive:true});
function css(){if(document.getElementById('gl-css'))return;const s=document.createElement('style');s.id='gl-css';s.textContent=`
.gl{all:unset;cursor:pointer;border-bottom:1px dotted currentColor;text-underline-offset:3px}
.gl:hover,.gl:focus-visible{color:#f7e463;outline:none}
.gl.chip{border:1px solid #2d3b7a;border-radius:10px;padding:2px 8px;font-size:12.5px;margin:2px 4px 2px 0;display:inline-block}
.gl-pop{position:fixed;z-index:9999;background:#0f1736;color:#e8ecff;border:1px solid #3a4a94;border-radius:12px;padding:12px 14px 10px;box-shadow:0 10px 30px #0008;font-size:13.5px;line-height:1.55}
.gl-pop p{margin:6px 0 0}.gl-h b{font-size:16px;margin-right:8px}.gl-h span{color:#a9b2d9;font-size:12.5px}
.gl-zh{color:#7dd3fc;margin-top:2px}.gl-say{margin-top:6px;color:#f7e463}
.gl-x{all:unset;position:absolute;top:6px;right:10px;cursor:pointer;color:#8d97c7}
.glp input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:10px;border:1px solid var(--line,#2d3b7a);background:var(--panel,#121a3c);color:inherit;font-size:15px;margin:8px 0 12px}
.glp-list{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:10px}
.glp-it{background:var(--panel,#121a3c);border:1px solid var(--line,#2d3b7a);border-radius:12px;padding:10px 12px;font-size:13.5px;line-height:1.5}
.glp-it p{margin:6px 0 0}.glp-it .gl-say{color:var(--yel,#f7e463)}.glp-it .gl-zh{color:var(--teal,#7dd3fc)}.glp-it .gl-h span{color:var(--dim,#a9b2d9)}`;document.head.appendChild(s)}
function page(el){const draw=q=>{q=(q||'').trim().toLowerCase();const L=G.filter(g=>!q||[g.t,g.full,g.zh,g.plain,...g.m].join(' ').toLowerCase().includes(q));
    el.querySelector('.glp-list').innerHTML=L.map(g=>`<div class="glp-it">${card(g)}</div>`).join('')||'<p class="hint">没找到。</p>';el.querySelector('.glp-n').textContent=`${L.length} / ${G.length} 个`};
  el.innerHTML=`<div class="glp"><input type="search" placeholder="搜：SLA、幂等、shuffle、怎么读…" aria-label="搜索术语"><p class="hint glp-n"></p><div class="glp-list"></div></div>`;
  const inp=el.querySelector('input');inp.addEventListener('input',()=>draw(inp.value));draw('')}
window.Gloss={load,link,find,get,card,page,esc};
})();
