/* 背景小抄：题目旁边自动摆出能拿来算的背景（H100 多大、中等模型是什么、一天多少秒…）。数据 data/primer.json，由 tools/make_primer.py 生成 */
(()=>{
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const gl=s=>window.Gloss&&Gloss.link?Gloss.link(esc(s)):esc(s);
let P=null,ld=null,HE={},TK={};
const say=t=>Say.btn(t);   // 发音按钮和播放在 say.js
const TAG={hard:['硬数字','厂商规格 / 官方限额，可以直接当已知条件用'],rule:['经验值','经验量级，面试时报一个区间、说明是假设就行']};
const J=(u,o)=>fetch(u,o).then(r=>r.ok?r.json():null).catch(()=>null);
function load(){if(P)return Promise.resolve(P);if(!ld)ld=Promise.all([J('data/primer.json'),J('data/primer_en.json'),J('data/how_en.json'),Say.load(),Gloss.load()]).then(([d,en,he])=>{P=d||[];HE=he||{};
  for(const c of P){c._re=c.kw.map(k=>new RegExp(k,'i'));c.en=(en||{})[c.id]||null}css();return P});return ld}
/* 面试怎么说：一章一个文件，打开那章才取 */
let TX=null;const TG={};
function loadTalk(key){if(!TX)TX=J('data/talk/index.json').then(a=>new Set(a||[]));return TG[key]||(TG[key]=TX.then(s=>s.has(key)?J('data/talk/'+key+'.json'):null).then(t=>{if(t)Object.assign(TK,t);else delete TG[key]}))}
const howEn=id=>HE[id]||null;
const E=(s,t)=>s?`<span class="pm-en" lang="en">${esc(s)}${say(t||s)}</span>`:'';
const get=id=>P&&P.find(c=>c.id===id);
function match(text,n,f){if(!P)return [];n=n||4;
  return P.filter(f||(c=>!c.cmp)).map(c=>({c,s:c._re.filter(r=>r.test(text)).length*c.w})).filter(x=>x.s>=1).sort((a,b)=>b.s-a.s).slice(0,n).map(x=>x.c)}
/* 对比卡：几个方案各一句「是什么」+ 什么时候选；名字能点着听 */
function cmp(c,open){return `<details class="pm-c" data-pmc="${esc(c.id)}"${open?' open':''}><summary><span class="pm-cat">${esc(c.cat)}</span><b>${esc(c.title)}</b></summary>
  <p class="pm-one">${gl(c.one)}</p><dl class="pm-cmp">${c.cmp.map(([k,w,u])=>{const g=Gloss.get(k);return `<div><dt>${Gloss.link(esc(k))}${g?say(g.au):''}</dt><dd>${esc(w)}<br><span>选它：${esc(u)}</span></dd></div>`}).join('')}</dl></details>`}
/* 题里出现的名词，选项里的排前面（要比的就是它们） */
function words(text,opts){const seen=new Set(),L=[];for(const g of [...Gloss.find(opts||''),...Gloss.find(text)])if(!seen.has(g.t)){seen.add(g.t);L.push(g)}
  if(!L.length)return '';const it=g=>`<div class="pm-w">${Gloss.card(g)}</div>`;
  return `<div class="pm-h pm-wh">这题里的词</div>${L.slice(0,6).map(it).join('')}${L.length>6?`<details class="pm-more"><summary>还有 ${L.length-6} 个词</summary>${L.slice(6).map(it).join('')}</details>`:''}`}
/* 参考答案里的「面试怎么说」：原理 → 方案 → 代价 → 追问，英文一句一句能听 */
function talk(id,f){let t=TK[id];if(!t)return '';if(f)t={...t,zh:t.zh.map(([h,ps])=>[f(h),ps.map(f)]),follow:t.follow.map(a=>a.map(f))};
  return `<details class="pm-talk" open><summary>面试怎么说：从原理讲到方案</summary>${t.zh.map(([h,ps])=>`<h4>${esc(h)}</h4>${ps.map(p=>`<p>${gl(p)}</p>`).join('')}`).join('')}
  <h4>追问怎么接</h4><dl>${t.follow.map(([q,a])=>`<dt>${esc(q)}</dt><dd>${gl(a)}</dd>`).join('')}</dl></details>
  <details class="pm-talk" lang="en"><summary>Say it in English（约 ${Math.max(1,Math.round(t.en.join(' ').split(' ').length/65)/2)} 分钟，逐句可听）</summary><ol>${t.en.map(x=>`<li>${esc(x)}${say(x)}</li>`).join('')}</ol></details>`}
function card(c,open){if(c.cmp)return cmp(c,open);const e=c.en||{},en=(a,i)=>(e[a]||[])[i];
  return `<details class="pm-c" data-pmc="${esc(c.id)}"${open?' open':''}><summary><span class="pm-cat">${esc(c.cat)}</span><b>${esc(c.title)}</b>${e.title?`<span class="pm-en pm-ent" lang="en">${esc(e.title)}${say(e.title)}</span>`:''}</summary>
  <p class="pm-one">${gl(c.one)}${E(e.one)}</p>
  <table class="pm-t">${c.nums.map(([k,v,t],i)=>{const n=en('nums',i)||[];return `<tr><th>${gl(k)}${n[0]?`<span class="pm-en" lang="en">${esc(n[0])}</span>`:''}</th><td>${gl(v)} <span class="pm-tag ${t}" title="${esc(TAG[t][1])}">${TAG[t][0]}</span>${E(n[1],n[0]+': '+n[1])}</td></tr>`}).join('')}</table>
  ${c.how.length?`<div class="pm-h">怎么算 <span class="pm-en" lang="en">How to calculate</span></div><ul class="pm-l">${c.how.map((x,i)=>`<li>${gl(x)}${E(en('how',i))}</li>`).join('')}</ul>`:''}
  ${c.ex.length?`<div class="pm-ex"><div class="pm-h">手算一遍 <span class="pm-en" lang="en">Worked example</span></div><ol class="pm-l">${c.ex.map((x,i)=>`<li>${gl(x)}${E(en('ex',i))}</li>`).join('')}</ol></div>`:''}
  <p class="pm-when"><b>什么时候用：</b>${gl(c.when)}${E(e.when)}</p>
  ${c.see.length?`<div class="pm-see">相关：${c.see.map(id=>{const s=get(id);return s?`<button type="button" class="pm-chip" data-pm="${esc(id)}">${esc(s.title)}</button>`:''}).join('')}</div>`:''}
  </details>`}
const legend=`<p class="pm-leg"><span class="pm-tag hard">硬数字</span> 厂商规格 / 官方限额　<span class="pm-tag rule">经验值</span> 面试报区间就行</p>`;
/* 题目旁边那一栏 */
function side(text,o){o=o||{};
  if(o.concept){const all=text+' '+(o.opts||''),K=match(all,2,c=>c.cmp),N=match(text,3),w=words(text,o.opts);if(!K.length&&!w&&!N.length)return '';
    return `<aside class="pm-side" aria-label="背景小抄"><div class="pm-hd"><b>背景小抄</b><span>先看懂这题里的词</span></div>
     <div class="pm-list">${K.map((c,i)=>card(c,i===0)).join('')}</div>${w}
     ${N.length?`<details class="pm-more"><summary>要算数时用的小抄（${N.length}）</summary>${legend}${N.map(c=>card(c)).join('')}</details>`:''}
     <button type="button" class="pm-all" data-act="primer">翻全部 ${P.length} 张小抄 →</button></aside>`}
  const L=match(text,o.n||4);if(!L.length&&!o.always)return '';
  return `<aside class="pm-side" aria-label="背景小抄"><div class="pm-hd"><b>背景小抄</b><span>${L.length?'这题用得上 · 当小白也能算':'这题没有专门的背景'}</span></div>${legend}
   <div class="pm-list">${L.map((c,i)=>card(c,i===0&&o.open!==false)).join('')}</div>
   <button type="button" class="pm-all" data-act="primer">翻全部 ${P.length} 张小抄 →</button></aside>`}
/* 题目里那一行「不懂这些数？」 */
function chips(text,n){const L=match(text,n||4);if(!L.length)return '';
  return `<p class="pm-inline">不懂这些数？背景小抄：${L.map(c=>`<button type="button" class="pm-chip" data-pm="${esc(c.id)}">${esc(c.title)}</button>`).join('')}</p>`}
function openCard(id){const c=get(id);if(!c)return;
  const host=document.querySelector('.pm-side:not(.hidden) .pm-list, .pmp-list');if(!host)return;
  let el=host.querySelector(`[data-pmc="${id}"]`);
  if(!el){host.insertAdjacentHTML('afterbegin',card(c,true));el=host.firstElementChild}
  el.open=true;el.classList.remove('pm-flash');void el.offsetWidth;el.classList.add('pm-flash');
  const r=el.getBoundingClientRect();if(r.top<0||r.top>innerHeight-80)el.scrollIntoView({behavior:'smooth',block:'start'})}
document.addEventListener('click',e=>{const b=e.target.closest('[data-pm]');if(!b)return;e.preventDefault();openCard(b.dataset.pm)});
/* 全部小抄页 */
function page(el){const cats=[...new Set(P.map(c=>c.cat))];let cat='';
  const draw=()=>{const q=el.querySelector('input').value.trim().toLowerCase();
    const L=P.filter(c=>(!cat||c.cat===cat)&&(!q||JSON.stringify([c.title,c.one,c.when,c.nums,c.how,c.ex,c.en,c.cmp]).toLowerCase().includes(q)));
    el.querySelector('.pmp-list').innerHTML=L.map(c=>card(c,!!q)).join('')||'<p class="hint">没找到。</p>';
    el.querySelector('.pmp-n').textContent=`${L.length} / ${P.length} 张`;
    el.querySelectorAll('.pmp-cats button').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.c===cat)))};
  el.innerHTML=`<div class="pmp">${legend}<input type="search" placeholder="搜：H100、显存、一天多少秒、Redis、积压、KV cache、throughput…" aria-label="搜索小抄">
   <div class="pmp-cats"><button type="button" data-c="">全部</button>${cats.map(c=>`<button type="button" data-c="${esc(c)}">${esc(c)}</button>`).join('')}</div>
   <p class="hint pmp-n"></p><div class="pmp-list"></div></div>`;
  el.querySelector('input').addEventListener('input',draw);
  el.querySelector('.pmp-cats').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;cat=b.dataset.c;draw()});
  draw()}
function css(){if(document.getElementById('pm-css'))return;const s=document.createElement('style');s.id='pm-css';s.textContent=`
.pm-wrap{display:grid;grid-template-columns:minmax(0,1fr);gap:18px;max-width:1240px;margin:0 auto}
@media(min-width:1180px){.pm-wrap{grid-template-columns:minmax(0,820px) 390px;justify-content:center;align-items:start}
 .pm-wrap>.pm-side{position:sticky;top:12px;max-height:calc(100vh - 24px);overflow:auto}}
.pm-side{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:14px 14px 10px;font-size:14px;line-height:1.55;align-self:start}
.pm-hd b{font-size:18px;margin-right:8px}.pm-hd span{color:var(--dim);font-size:13px}
.pm-leg{margin:6px 0 10px;color:var(--dim);font-size:12.5px}
.pm-c{border:1px solid var(--line);border-radius:12px;padding:8px 12px;margin:0 0 8px;background:var(--panel2)}
.pm-c>summary{cursor:pointer;list-style:none;display:flex;flex-wrap:wrap;gap:2px 8px;align-items:baseline;min-height:32px;padding:2px 0}
.pm-c>summary::-webkit-details-marker{display:none}
.pm-c>summary::before{content:'▸';color:var(--dim);transition:transform .15s}.pm-c[open]>summary::before{transform:rotate(90deg)}
.pm-cat{font-size:11.5px;color:var(--teal);white-space:nowrap}
.pm-c b{font-size:15px}
.pm-say{font:inherit;display:inline-flex;align-items:center;justify-content:center;vertical-align:-3px;width:26px;height:26px;margin-left:4px;padding:0;border-radius:50%;border:1px solid var(--line);background:var(--panel);color:var(--teal);cursor:pointer}
.pm-say:hover{border-color:var(--yel)}.pm-say.on{background:var(--yel);color:#0b1433;border-color:var(--yel)}
@media(pointer:coarse){.pm-say{width:32px;height:32px}}
.pm-en{display:block;color:var(--dim);font-size:.9em;line-height:1.45;margin-top:1px;font-weight:400}
.pm-h .pm-en{display:inline;margin-left:6px}.pm-ent{flex-basis:100%;padding-left:16px}
.pm-t th .pm-en{white-space:normal;max-width:9em}
.pm-one{margin:6px 0 8px}
.pm-cmp{margin:0}.pm-cmp>div{display:grid;grid-template-columns:8.6em minmax(0,1fr);gap:10px;padding:7px 0;border-top:1px solid var(--line)}
.pm-cmp dt{font-weight:700;overflow-wrap:anywhere}.pm-cmp dd{margin:0}.pm-cmp dd span{color:var(--dim)}
.pm-wh{margin:12px 0 6px}.pm-w{border-top:1px solid var(--line);padding:9px 2px}.pm-w p{margin:4px 0 0}
.pm-w .gl-say{color:var(--yel)}.pm-w .gl-zh{color:var(--teal)}.pm-w .gl-h span{color:var(--dim)}
.pm-more{border-top:1px solid var(--line);margin-top:6px}.pm-more>summary{cursor:pointer;padding:10px 2px;color:var(--dim)}
.pm-talk{border-left:3px solid var(--teal);padding:2px 0 2px 14px;margin:14px 0}.pm-talk>summary{cursor:pointer;font-weight:700;padding:6px 0}
.pm-talk h4{margin:14px 0 4px}.pm-talk p{margin:4px 0}.pm-talk dt{font-weight:700;margin-top:8px}.pm-talk dd{margin:2px 0 0}.pm-talk li{margin:7px 0}
.pm-t{width:100%;border-collapse:collapse;font-size:13.5px}
.pm-t th{text-align:left;font-weight:700;padding:5px 8px 5px 0;vertical-align:top;white-space:nowrap;width:1%;color:var(--ink)}
.pm-t td{padding:5px 0;border-bottom:1px dashed var(--line)}.pm-t tr:last-child td{border-bottom:0}
.pm-tag{display:inline-block;font-size:11px;border-radius:6px;padding:0 6px;margin-left:2px;white-space:nowrap;vertical-align:1px;cursor:help}
.pm-tag.hard{background:color-mix(in srgb,var(--ok) 18%,transparent);color:var(--ok)}
.pm-tag.rule{background:color-mix(in srgb,var(--warn) 18%,transparent);color:var(--warn)}
.pm-h{font-weight:700;margin:10px 0 2px;font-size:13.5px}
.pm-l{margin:2px 0;padding-left:20px}.pm-l li{margin:2px 0}
.pm-ex{background:var(--panel);border-left:3px solid var(--yel);border-radius:8px;padding:4px 10px 6px;margin:8px 0}
.pm-when{margin:8px 0 4px;color:var(--dim);font-size:13px}
.pm-see{margin:6px 0 2px;font-size:13px;color:var(--dim)}
.pm-chip{font:inherit;font-size:13px;background:var(--panel);color:var(--ink);border:1px solid var(--line);border-radius:999px;padding:3px 10px;margin:3px 4px 3px 0;cursor:pointer;min-height:30px}
.pm-chip:hover{border-color:var(--yel)}
.pm-inline{font-size:14px;color:var(--dim);margin:8px 0}
.pm-all{font:inherit;width:100%;background:none;border:1px dashed var(--line);color:var(--dim);border-radius:10px;padding:8px;cursor:pointer;min-height:40px;margin-top:2px}
.pm-all:hover{color:var(--ink);border-color:var(--yel)}
.pm-flash{animation:pmf 1.2s}@keyframes pmf{0%{box-shadow:0 0 0 3px var(--yel)}100%{box-shadow:0 0 0 0 transparent}}
.pmp input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:10px;border:1px solid var(--line);background:var(--panel);color:inherit;font-size:15px;margin:8px 0}
.pmp-cats{display:flex;flex-wrap:wrap;gap:6px}
.pmp-cats button{font:inherit;font-size:14px;background:var(--panel);color:var(--ink);border:1px solid var(--line);border-radius:999px;padding:5px 12px;cursor:pointer;min-height:34px}
.pmp-cats button[aria-pressed=true]{background:var(--yel);color:#0b1433;border-color:var(--yel)}
.pmp-list{display:grid;grid-template-columns:repeat(auto-fill,minmax(360px,1fr));gap:10px;align-items:start}
@media(max-width:420px){.pmp-list{grid-template-columns:minmax(0,1fr)}}
.pmp-list .pm-c{margin:0;font-size:14px;line-height:1.55}`;document.head.appendChild(s)}
window.Primer={talk,loadTalk,load,match,side,chips,card,page,get,openCard,howEn,say};
})();
