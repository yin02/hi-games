/* 题目配图：每道适合的题下面放一张系统设计图。数据在 data/figs/<章节 key>.json，格式见 tools/FIGS.md。
   Figs.mount(el, key, qid) 画「答题前」的图；Figs.reveal() 在出答案后解锁「改之后」和面试官追问。
   图上只标关键路径的数字，其余点组件 / 连线才显示。 */
(()=>{
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const clone=o=>JSON.parse(JSON.stringify(o));
const CACHE={};
const W=760,NW=126,NH=58,CX=172,CY=112,PADX=20,PADY=38;
/* 题目里会用到、搭建器目录里没有的组件 */
const EXTRA={browser:{label:'浏览器',c:'#7dd3fc',sh:'U'},counter:{label:'计数器',c:'#ff8fa3',sh:'#'},note:{label:'',c:'#a9b2d9',sh:''}};
const typeInfo=t=>(window.Builder&&Builder.CAT&&Builder.CAT[t])||EXTRA[t]||{label:t,c:'#a9b2d9',sh:'?'};
const cloudType=t=>t==='counter'?'cache':t;
let cur=null,want=false; /* 当前挂着的图；want：图还在加载时就出了答案 */

/* data/figs/index.json 列出有配图的章节，没列的不去请求（免得每章一个 404） */
let IDX=null;const index=()=>IDX||(IDX=fetch('data/figs/index.json').then(r=>r.ok?r.json():[]).catch(()=>[]));
function load(key){if(!CACHE[key])CACHE[key]=index().then(L=>L.includes(key)?fetch(`data/figs/${key}.json`).then(r=>r.ok?r.json():null):null).catch(()=>null);return CACHE[key]}
function css(){if(document.getElementById('fig-css'))return;const s=document.createElement('style');s.id='fig-css';s.textContent=`
.fig{border:1px solid var(--line);border-radius:14px;background:var(--panel);margin:12px 0;padding:10px 12px 12px}
.fig-top{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:6px}
.fig-top b{font-size:14px}.fig-top .sp{flex:1}
.fig-seg{display:inline-flex;border:1px solid var(--line);border-radius:999px;overflow:hidden}
.fig-seg button{all:unset;cursor:pointer;padding:4px 10px;font-size:13px;color:var(--dim)}
.fig-seg button[aria-pressed=true]{background:var(--panel2);color:var(--ink);font-weight:700}
.fig-btn{all:unset;cursor:pointer;border:1px solid var(--line);border-radius:999px;padding:4px 12px;font-size:13px;color:var(--ink);background:var(--panel2)}
.fig-btn:focus-visible,.fig-seg button:focus-visible{outline:2px solid var(--yel)}
.fig-btn.hot{border-color:var(--ok);color:var(--ok)}
.fig-scroll{overflow-x:auto;-webkit-overflow-scrolling:touch}
.fig svg{display:block;width:100%;height:auto}
.fig-swipe{font-size:12px;color:var(--dim);text-align:center;margin:2px 0 0}
.fig .nd{cursor:pointer}.fig .nd rect.bx{fill:var(--panel2);stroke:var(--line);stroke-width:1}
.fig .nd:hover rect.bx,.fig .nd.fx-sel rect.bx{stroke:var(--ink)}
.fig .nd.fx-bad rect.bx{stroke:var(--red);stroke-width:2.5}
.fig .nd.fx-chg rect.bx{stroke:var(--ok);stroke-width:2.5}
.fig .nd.fx-over rect.bx{stroke:var(--red);stroke-width:2.5;fill:color-mix(in srgb,var(--red) 14%,var(--panel2))}
.fig .nd.fx-walk rect.bx{stroke:var(--yel);stroke-width:2.5}
.fig .nd.fx-opt rect.bx{stroke-dasharray:5 4}
.fig .nl{font:700 13.5px/1 system-ui,"Noto Sans SC",sans-serif;fill:var(--ink)}
.fig .ns{font:12px/1 system-ui,"Noto Sans SC",sans-serif;fill:var(--dim)}
.fig .nb{font:700 11px/1 system-ui,sans-serif}
.fig .ed{fill:none;stroke:var(--dim);stroke-width:1.3;opacity:.75}
.fig .ed.hot{stroke:var(--ink);stroke-width:2.2;opacity:1}
.fig .ed.dash{stroke-dasharray:6 5}
.fig .ed.fx-chg{stroke:var(--ok);opacity:1}
.fig .ed.fx-bad{stroke:var(--red);opacity:1}
.fig .eh{fill:none;stroke:transparent;stroke-width:14;cursor:pointer}
.fig .el{font:12px/1 system-ui,"Noto Sans SC",sans-serif;fill:var(--ink);paint-order:stroke;stroke:var(--panel);stroke-width:4px;stroke-linejoin:round}
.fig .el.dim{fill:var(--dim)}
.fig .dot{fill:var(--yel)}
.fig-msg{font-size:14px;margin:8px 0 0;min-height:1.2em}
.fig-msg.ok{color:var(--ok)}.fig-msg.no{color:var(--red)}
.fig-info{margin-top:8px;border-top:1px dashed var(--line);padding-top:8px;font-size:14px;line-height:1.65}
.fig-info h4{margin:0 0 4px;font-size:15px}.fig-info p{margin:3px 0}
.fig-info .k{color:var(--dim);display:inline-block;min-width:4.5em}
.fig-info .svc{color:var(--teal)}
.fig-walk{list-style:none;padding:0;margin:6px 0 0;font-size:13.5px}
.fig-walk li{display:grid;grid-template-columns:4.5em 1fr;gap:8px;padding:2px 0;color:var(--dim)}
.fig-walk li.on{color:var(--ink)}.fig-walk li b{color:var(--yel);font-variant-numeric:tabular-nums}
.fig-fu{margin-top:10px;border:1px solid var(--warn);border-radius:12px;padding:10px 12px}
.fig-fu h4{margin:0 0 6px;font-size:15px;color:var(--warn)}
.fig-fu .o{display:block;width:100%;text-align:left;margin:6px 0;padding:8px 10px;border-radius:10px;border:1px solid var(--line);background:var(--panel2);color:var(--ink);font:inherit;cursor:pointer}
.fig-fu .o.great{border-color:var(--ok)}.fig-fu .o.bad,.fig-fu .o.good{border-color:var(--red)}
.fig-fu .o small{display:block;color:var(--dim);margin-top:3px}
.fig-legend{font-size:12px;color:var(--dim);margin-top:4px}
@media(prefers-reduced-motion:reduce){.fig .dot{transition:none!important}}`;document.head.appendChild(s)}

/* ---------- 状态：答题前的图 + 补丁 ---------- */
function apply(base,p){const f=clone(base);if(!p)return f;
  const drop=new Set(p.drop||[]);f.nodes=f.nodes.filter(n=>!drop.has(n.id));f.edges=f.edges.filter(e=>!drop.has(e.a)&&!drop.has(e.b)&&!drop.has(e.a+'>'+e.b));
  for(const [id,v] of Object.entries(p.set||{})){const n=f.nodes.find(x=>x.id===id);if(n)Object.assign(n,v,{chg:v.chg!==false})}
  for(const [id,v] of Object.entries(p.eset||{})){const e=f.edges.find(x=>x.a+'>'+x.b===id);if(e)Object.assign(e,v,{chg:v.chg!==false})}
  for(const n of p.add||[])f.nodes.push({...n,chg:true});
  for(const e of p.addE||[])f.edges.push({...e,chg:true});
  if(p.walk)f.walk=p.walk;if(p.note)f.note=p.note;
  return f}
/* 按估算宽度截断（中文约 12px、英文约 6.6px），完整文字在悬停和点开里 */
const fit=(t,max)=>{t=String(t||'');let w=0,o='';for(const c of t){w+=c.charCodeAt(0)>255?12:6.6;if(w>max-8){return o+'…'}o+=c}return o};
const pos=n=>({x:PADX+n.x*CX,y:PADY+n.y*CY});
function anchor(n,m){const a=pos(n),b=pos(m);const ax=a.x+NW/2,ay=a.y+NH/2,bx=b.x+NW/2,by=b.y+NH/2;
  const dx=bx-ax,dy=by-ay;
  const cut=(cx,cy,ddx,ddy)=>{const tx=ddx?(NW/2)/Math.abs(ddx):1e9,ty=ddy?(NH/2)/Math.abs(ddy):1e9;const t=Math.min(tx,ty);return [cx+ddx*t,cy+ddy*t]};
  const [x1,y1]=cut(ax,ay,dx,dy),[x2,y2]=cut(bx,by,-dx,-dy);return {x1,y1,x2,y2}}
/* 直线会穿过别的组件时改走弧线：往两侧各试几档弯度，挑第一条不碰任何框的 */
function hitsBox(P,others){for(const o of others){const q=pos(o),L=q.x-8,R=q.x+NW+8,T=q.y-8,B=q.y+NH+8;
    for(let i=1;i<24;i++){const [x,y]=P(i/24);if(x>L&&x<R&&y>T&&y<B)return true}}return false}
function route(a,b,nodes){const g=anchor(a,b),others=nodes.filter(n=>n!==a&&n!==b);
  const line=t=>[g.x1+(g.x2-g.x1)*t,g.y1+(g.y2-g.y1)*t];
  if(!hitsBox(line,others))return {...g,d:null};
  const A=pos(a),B=pos(b),ax=A.x+NW/2,ay=A.y+NH/2,bx=B.x+NW/2,by=B.y+NH/2,mx=(ax+bx)/2,my=(ay+by)/2,len=Math.hypot(bx-ax,by-ay)||1,px=-(by-ay)/len,py=(bx-ax)/len;
  for(const k of [50,-50,80,-80,115,-115,150,-150]){const cx=mx+px*k*2,cy=my+py*k*2;
    /* 端点按指向控制点的方向切到框边 */
    const cut=(ox,oy,tx,ty)=>{const dx=tx-ox,dy=ty-oy,t=Math.min(dx?(NW/2)/Math.abs(dx):1e9,dy?(NH/2)/Math.abs(dy):1e9);return [ox+dx*t,oy+dy*t]};
    const [x1,y1]=cut(ax,ay,cx,cy),[x2,y2]=cut(bx,by,cx,cy);
    const Q=t=>[(1-t)*(1-t)*x1+2*(1-t)*t*cx+t*t*x2,(1-t)*(1-t)*y1+2*(1-t)*t*cy+t*t*y2];
    if(!hitsBox(Q,others)){const [lx,ly]=Q(0.5);return {x1,y1,x2,y2,d:`M${x1} ${y1} Q${cx} ${cy} ${x2} ${y2}`,lx,ly}}}
  return {...g,d:null}}

/* 整张图（答题前 / 改之后 / 追问）一起算出用到的最小行列，空着的上排、左列不留白，切换视图时位置也不跳 */
function offs(st){if(st.off)return st.off;const F=st.F,a=apply(F,F.after),all=[F,a];if(F.follow)all.push(apply(a,F.follow.after));
  const ns=all.flatMap(x=>x.nodes);return st.off={x:Math.min(...ns.map(n=>n.x)),y:Math.min(...ns.map(n=>n.y))}}
function svg(f,st){
  const o=offs(st);if(o.x||o.y)f={...f,nodes:f.nodes.map(n=>({...n,x:n.x-o.x,y:n.y-o.y}))};
  const N=Object.fromEntries(f.nodes.map(n=>[n.id,n]));
  const rows=Math.max(...f.nodes.map(n=>n.y))+1,cols=Math.max(...f.nodes.map(n=>n.x))+1;
  const H=PADY+(rows-1)*CY+NH+26,VW=Math.max(W,PADX*2+(cols-1)*CX+NW);
  const cl=st.cloud;
  const sub=n=>{if(cl!=='gen'&&!n.keepSub){const S=window.Builder&&Builder.SHORT&&Builder.SHORT[cl];const s=S&&S[cloudType(n.t)];if(s)return s+(n.n?' '+n.n:'')}return (n.sub||'')+(n.n&&!(n.sub||'').includes(n.n)?' '+n.n:'')};
  const showLab=e=>e.hot||st.showAll||st.sel==='e:'+e.a+'>'+e.b;
  let es='',ls='',yLo=Infinity,yHi=-Infinity;
  for(const e of f.edges){const a=N[e.a],b=N[e.b];if(!a||!b)continue;const g=route(a,b,f.nodes);if(g.d){const m=g.d.match(/-?[\d.]+/g).map(Number);const cy=m[3],y1=m[1],y2=m[5],ext=[y1,y2,0.25*y1+0.5*cy+0.25*y2];yLo=Math.min(yLo,...ext);yHi=Math.max(yHi,...ext)}
    const cls=['ed',e.hot?'hot':'',e.dash?'dash':'',e.chg&&st.mark?'fx-chg':'',e.bad&&st.badShown?'fx-bad':''].join(' ');
    const id=e.a+'>'+e.b;
    const tip=`<title>${esc(e.lab||'点开看细节')}</title>`;
    es+=g.d?`<path class="${cls}" d="${g.d}" marker-end="url(#fa-${st.uid})"/><path class="eh" data-e="${esc(id)}" d="${g.d}">${tip}</path>`
      :`<line class="${cls}" x1="${g.x1}" y1="${g.y1}" x2="${g.x2}" y2="${g.y2}" marker-end="url(#fa-${st.uid})"/><line class="eh" data-e="${esc(id)}" x1="${g.x1}" y1="${g.y1}" x2="${g.x2}" y2="${g.y2}">${tip}</line>`;
    if(e.lab&&showLab(e)&&g.d){ls+=`<text class="el${e.hot?'':' dim'}" x="${g.lx}" y="${g.ly-5}" text-anchor="middle">${esc(e.lab)}</text>`}
    else if(e.lab&&showLab(e)){const diag=Math.abs(g.y2-g.y1)>20&&Math.abs(g.x2-g.x1)>20,t=diag?0.38:0.5;const mx=g.x1+(g.x2-g.x1)*t,my=g.y1+(g.y2-g.y1)*t;const horiz=Math.abs(g.y2-g.y1)<Math.abs(g.x2-g.x1);
      const tw=[...e.lab].reduce((w,c)=>w+(c.charCodeAt(0)>255?12:6.6),0),len=Math.hypot(g.x2-g.x1,g.y2-g.y1);
      /* 两个相邻组件之间的短横线放不下字：把字抬到组件上方的空白带 */
      const y=horiz?(tw>len-6?my-NH/2-6:my-7):my+4;
      ls+=`<text class="el${e.hot?'':' dim'}" x="${mx+(horiz?0:6)}" y="${y}" text-anchor="${horiz?'middle':'start'}">${esc(e.lab)}</text>`}}
  let ns='';
  for(const n of f.nodes){const p=pos(n),T=typeInfo(n.t);
    const isOver=(st.over||[]).includes(n.id);
    const cls=['nd',n.opt?'fx-opt':'',st.sel==='n:'+n.id?'fx-sel':'',st.badShown&&(st.bad||[]).includes(n.id)?'fx-bad':'',n.chg&&st.mark?'fx-chg':'',isOver?'fx-over':'',st.walkAt===n.id?'fx-walk':''].join(' ');
    const label=n.label||T.label;
    ns+=`<g class="${cls}" data-n="${esc(n.id)}" tabindex="0" role="button" aria-label="${esc(label)}">
      <rect class="bx" x="${p.x}" y="${p.y}" width="${NW}" height="${NH}" rx="9"/>
      <rect x="${p.x}" y="${p.y}" width="5" height="${NH}" rx="2" fill="${T.c}"/>
      <text class="nl" x="${p.x+13}" y="${p.y+23}">${esc(label)}</text>
      <text class="ns" x="${p.x+13}" y="${p.y+42}">${esc(fit(sub(n),NW-20))}<title>${esc(sub(n))}</title></text>
      ${n.chg&&st.mark&&!isOver?`<text class="nb" x="${p.x+NW-8}" y="${p.y+14}" text-anchor="end" fill="var(--ok)">改</text>`:''}
      ${(st.over||[]).includes(n.id)?`<text class="nb" x="${p.x+NW-2}" y="${p.y-5}" text-anchor="end" fill="var(--red)">${esc(st.overLab||'过载')}</text>`:''}
    </g>`}
  const vy=Math.min(0,yLo-14),vh=Math.max(H,yHi+10)-vy;
  return `<svg viewBox="0 ${vy} ${VW} ${vh}" style="min-width:${Math.round(VW*0.8)}px" role="img" aria-label="${esc(f.title||'系统设计图')}"><defs><marker id="fa-${st.uid}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="var(--dim)"/></marker></defs>${es}${ns}${ls}<circle class="dot" r="7" cx="-20" cy="-20" id="fd-${st.uid}"/></svg>`}

/* ---------- 点开组件 / 连线 ---------- */
function infoNode(n,st){const T=typeInfo(n.t);const C=window.Builder&&Builder.CLOUD;
  const svc=cl=>{const c=C&&C[cl]&&C[cl][cloudType(n.t)];return c?`${esc(c.svc)} · ${esc(c.spec)}`:''};
  const I=n.info||{};
  return `<h4>${esc(n.label||T.label)}${n.n?` <span class="svc">${esc(n.n)}</span>`:''}</h4>
   ${n.sub?`<p><span class="k">现在</span>${esc(n.sub)}</p>`:''}
   ${I.why?`<p><span class="k">为什么</span>${esc(I.why)}</p>`:''}
   ${I.cap?`<p><span class="k">扛多少</span>${esc(I.cap)}</p>`:''}
   ${I.num?`<p><span class="k">这题的数</span>${esc(I.num)}</p>`:''}
   ${I.trap?`<p><span class="k">坑</span>${esc(I.trap)}</p>`:''}
   ${svc('aws')?`<p><span class="k">AWS</span><span class="svc">${svc('aws')}</span></p>`:''}
   ${svc('gcp')?`<p><span class="k">GCP</span><span class="svc">${svc('gcp')}</span></p>`:''}
   ${!I.why&&T.desc?`<p class="hint">${esc(T.desc)}</p>`:''}`}
function infoEdge(e,N){return `<h4>${esc((N[e.a]&&N[e.a].label)||e.a)} → ${esc((N[e.b]&&N[e.b].label)||e.b)}</h4>${e.lab?`<p><span class="k">关键数</span>${esc(e.lab)}</p>`:''}${e.info?`<p>${esc(e.info)}</p>`:''}`}

/* ---------- 挂载 ---------- */
async function mount(el,key,qid){
  cur=null;want=false;if(!el)return;el.innerHTML='';const tok=mount.tok=(mount.tok||0)+1;
  const data=await load(key);if(tok!==mount.tok)return;const F=data&&data.q&&data.q[qid];if(!F){el.hidden=true;return}
  css();el.hidden=false;
  const st={uid:Math.random().toString(36).slice(2,7),cloud:localStorage.getItem('fig-cloud')||'gen',sel:null,showAll:false,
    view:'before',revealed:false,found:!F.bad,bad:F.bad||[],badShown:false,mark:false,over:[],walkAt:null,fu:null,el,F};
  cur=st;draw(st);if(want)reveal();
}
function state(st){
  if(st.fu&&st.fu.done)return apply(apply(st.F,st.F.after),st.F.follow.after);
  return st.view==='after'?apply(st.F,st.F.after):clone(st.F)}
function draw(st){
  const F=st.F,f=state(st);const N=Object.fromEntries(f.nodes.map(n=>[n.id,n]));
  st.mark=st.view==='after'||!!(st.fu&&st.fu.done);
  const hasAfter=!!F.after,hasWalk=!!(f.walk&&f.walk.length);
  st.el.innerHTML=`<div class="fig">
   <div class="fig-top"><b>${esc(st.view==='after'?(F.after&&F.after.title)||'改之后':F.title||'这一题的系统')}</b><span class="sp"></span>
    ${st.revealed&&hasAfter?`<span class="fig-seg" role="group" aria-label="改前改后"><button data-v="before" aria-pressed="${st.view==='before'}">改之前</button><button data-v="after" aria-pressed="${st.view==='after'}">改之后</button></span>`:''}
    ${hasWalk?`<button class="fig-btn" data-act="walk">▶ 请求走一遍</button>`:''}
    <button class="fig-btn" data-act="all" aria-pressed="${st.showAll}">${st.showAll?'只看关键数':'显示全部数字'}</button>
    <span class="fig-seg" role="group" aria-label="组件显示成"><button data-c="gen" aria-pressed="${st.cloud==='gen'}">通用</button><button data-c="aws" aria-pressed="${st.cloud==='aws'}">AWS</button><button data-c="gcp" aria-pressed="${st.cloud==='gcp'}">GCP</button></span>
   </div>
   <div class="fig-scroll">${svg(f,st)}</div><p class="fig-swipe" hidden>← 左右滑动看全图 →</p>
   ${F.bad&&!st.found&&!st.revealed?`<p class="fig-msg" id="fm-${st.uid}">${esc(st.msg||'找茬：先在图上点出有问题的那个组件。')}</p>`:`<p class="fig-msg" id="fm-${st.uid}">${esc(st.msg||(st.mark&&f.note)||F.hint||'点组件看为什么用它、能扛多少、坑在哪；点连线看这一跳的数字。')}</p>`}
   <div class="fig-info" id="fi-${st.uid}" ${st.sel||st.walkList?'':'hidden'}>${st.walkList||(st.sel?selInfo(st,f,N):'')}</div>
   ${st.revealed&&F.follow?fuHtml(st):''}
  </div>`;
  if(st.msgCls)st.el.querySelector('.fig-msg').classList.add(st.msgCls);
  wire(st,f,N);
  const sc=st.el.querySelector('.fig-scroll');if(sc&&sc.scrollWidth>sc.clientWidth+4)st.el.querySelector('.fig-swipe').hidden=false;
}
function selInfo(st,f,N){const [k,id]=st.sel.split(/:(.+)/);
  if(k==='n'&&N[id])return infoNode(N[id],st);
  const e=f.edges.find(x=>x.a+'>'+x.b===id);return e?infoEdge(e,N):''}
function fuHtml(st){const fu=st.F.follow,S=st.fu||{};
  return `<div class="fig-fu"><h4>面试官追问：${esc(fu.ask)}</h4>
   ${S.done?`<p class="fig-msg ok">对。${esc(fu.done||fu.note||'')} 图上标「改」的就是改动。</p>`:
    fu.opts.map((o,i)=>`<button class="o ${S.pick===i?o.tier:''}" data-fu="${i}">${'ABCD'[i]}. ${esc(o.text)}${S.pick===i?`<small>${esc(o.why)}</small>`:''}</button>`).join('')}
  </div>`}
function wire(st,f,N){
  const root=st.el;
  root.querySelectorAll('[data-n]').forEach(g=>{const go=()=>clickNode(st,g.dataset.n,N);g.addEventListener('click',go);g.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();go()}})});
  root.querySelectorAll('[data-e]').forEach(l=>l.addEventListener('click',()=>{st.sel='e:'+l.dataset.e;st.walkList=null;draw(st)}));
  root.querySelectorAll('[data-c]').forEach(b=>b.onclick=()=>{st.cloud=b.dataset.c;try{localStorage.setItem('fig-cloud',st.cloud)}catch(e){}draw(st)});
  root.querySelectorAll('[data-v]').forEach(b=>b.onclick=()=>{st.view=b.dataset.v;st.msg=null;st.msgCls=null;st.walkList=null;st.sel=null;draw(st)});
  const all=root.querySelector('[data-act=all]');if(all)all.onclick=()=>{st.showAll=!st.showAll;draw(st)};
  const wk=root.querySelector('[data-act=walk]');if(wk)wk.onclick=()=>walk(st,f,N);
  root.querySelectorAll('[data-fu]').forEach(b=>b.onclick=()=>pickFu(st,+b.dataset.fu));
}
function clickNode(st,id,N){
  const F=st.F;
  if(F.bad&&!st.found&&!st.revealed){
    if(F.bad.includes(id)){st.found=true;st.badShown=true;st.msg=F.badWhy||'对，就是它。';st.msgCls='ok';st.sel='n:'+id}
    else{st.msg=(F.alt&&F.alt[id])||'不是它，再找找。';st.msgCls='no'}
    draw(st);return}
  st.sel='n:'+id;st.walkList=null;draw(st)}
function walk(st,f,N){
  if(st.walking)return;st.walking=true;st.sel=null;
  const steps=f.walk;let tot=0;
  const list=i=>`<p><b>一次请求怎么走</b>（累计耗时）</p><ol class="fig-walk">${steps.map((s,j)=>{const t=steps.slice(0,j+1).reduce((a,x)=>a+(x.ms||0),0);return `<li class="${j<=i?'on':''}"><b>${j<=i?fmtMs(t):''}</b><span>${esc(s.note)}</span></li>`}).join('')}</ol>`;
  let i=0;
  const step=()=>{const s=steps[i];st.walkAt=s.at;st.walkList=list(i);draw(st);
    const n=N[s.at];const dot=st.el.querySelector('#fd-'+st.uid);
    if(n&&dot){const p=pos(n);dot.setAttribute('cx',p.x+NW/2);dot.setAttribute('cy',p.y-4)}
    i++;if(i<steps.length)setTimeout(step,reduce()?300:900);else setTimeout(()=>{st.walking=false;st.walkAt=null;draw(st)},1200)};
  step()}
const reduce=()=>matchMedia('(prefers-reduced-motion: reduce)').matches;
const fmtMs=t=>t>=100?Math.round(t)+' ms':t>=10?t.toFixed(0)+' ms':(Math.round(t*10)/10)+' ms';
function pickFu(st,i){const fu=st.F.follow,o=fu.opts[i];st.fu=st.fu||{};st.fu.pick=i;
  if(o.tier==='great'){st.fu.done=true;st.view='after';st.over=[];st.sel=null;st.msg=fu.note||null;st.msgCls=null}
  draw(st)}
/* 出答案以后：解锁改之后 + 追问；追问开始时把过载的组件标红 */
function reveal(){want=true;const st=cur;if(!st||st.revealed)return;st.revealed=true;st.badShown=true;st.found=true;st.msg=null;st.msgCls=null;
  if(st.F.after)st.view='after';
  if(st.F.follow&&st.F.follow.over){st.over=st.F.follow.over;st.overLab=st.F.follow.overLab||'追问'}
  draw(st)}
window.Figs={mount,reveal,load};
})();
