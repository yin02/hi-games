/* 沙盘：flow（请求流过各组件）和 batch（批处理 / 回填）两种模拟。
   window.Sandbox.render(el, sb, hooks) 画出沙盘；hooks = {grade(prompt)->Promise<json>|null, done(result)} */
(function(){
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>{if(!isFinite(n))return '∞';const a=Math.abs(n);if(a>=1e9)return (n/1e9).toFixed(a>=1e10?0:1)+'B';if(a>=1e6)return (n/1e6).toFixed(a>=1e7?0:1)+'M';if(a>=1e3)return (n/1e3).toFixed(a>=1e4?0:1)+'K';return a>=10?Math.round(n)+'':(+n.toFixed(1))+''};
const money=n=>'$'+fmt(n);
const STEPS=[1,1.5,2,3,5,7,10,15,20,30,50,70,100,150,200,300,500,700,1000,1500,2000];
const LETTER=s=>s>=95?'S':s>=85?'A':s>=70?'B':s>=55?'C':s>=40?'D':'F';
const clone=o=>JSON.parse(JSON.stringify(o));
/* 云：S.cloud = 'aws' | 'gcp'。组件 cost = AWS 月价、costG = GCP 月价；预算 budget / budgetG。 */
const CC=()=>window.CLOUDCAT||{};
const COST=(n,S)=>S&&S.cloud==='gcp'&&n.costG!=null?n.costG:(n.cost||0);
const UC=(u,S)=>S&&S.cloud==='gcp'&&u.costG!=null?u.costG:(u.cost||0);
const BUD=(sb,S)=>S&&S.cloud==='gcp'&&sb.budgetG?sb.budgetG:sb.budget;
function svcOf(n,cloud){const e=n&&n.svc&&CC()[n.svc];if(!e)return null;const r=e[cloud==='gcp'?'gcp':'aws'];return {name:r[0],spec:r[1],usd:r[2],what:e.what,usage:r[2]==null}}

/* ---------- flow ---------- */
/* 连线：S.edges=[[a,b]...] 是画布上的线。每类请求从 path[0] 出发，沿 path 的顺序找下一个开着的组件：
   有 cur→x 的线就走过去；x 是辅助组件（缓存/CDN/候车室/队列）没连就跳过（等于没用上）；主干组件没连就断在这里。
   按标准接法连（canonEdges）时结果和老的「按 path 走」完全一样。 */
const SKIP=new Set(['cache','cdn','gate','queue']);
function canonEdges(sb,nodes){const o=new Set();for(const c of sb.classes){let prev=null;for(const id of c.path){if(!nodes[id]||!nodes[id].on)continue;if(prev&&prev!==id)o.add(prev+'>'+id);prev=id}}return [...o].map(k=>k.split('>'))}
function flowState(sb){
  const nodes={};for(const n of sb.nodes)nodes[n.id]={...n,n:n.n??1,on:!n.off};
  return {nodes,up:{},m:1,crash:false,chaos:{},edges:canonEdges(sb,nodes),cloud:'aws'};
}
function applyUps(sb,S){
  const nodes=clone(S.nodes);
  for(const u of sb.upgrades||[])if(S.up[u.id]){
    for(const id of u.on||[])if(nodes[id])nodes[id].on=true;
    for(const id of u.off||[])if(nodes[id])nodes[id].on=false;
    for(const id in u.set||{})if(nodes[id])Object.assign(nodes[id],u.set[id]);
  }
  return nodes;
}
function routes(sb,nodes,edges){
  const E=edges?new Set(edges.map(e=>e[0]+'>'+e[1])):null;
  return sb.classes.map(c=>{
    const on=c.path.filter(id=>nodes[id]&&nodes[id].on);const sink=on[on.length-1];
    if(!E)return {route:on,reached:true,sink};
    const P=c.path;let i=P.findIndex(id=>nodes[id]&&nodes[id].on);if(i<0)return {route:[],reached:true,sink};
    const route=[P[i]];let miss=null;
    while(true){let nx=-1;
      for(let j=i+1;j<P.length;j++){const x=P[j];if(!nodes[x]||!nodes[x].on||x===P[i])continue;
        if(E.has(P[i]+'>'+x)){nx=j;break}
        if(SKIP.has(nodes[x].type))continue;
        miss=[P[i],x];break}
      if(nx<0)break;route.push(P[nx]);i=nx}
    if(!miss&&route[route.length-1]!==sink){const lst=route[route.length-1];miss=[lst,sink]}
    return {route,reached:route[route.length-1]===sink,sink,miss};
  });
}
function flowLoad(sb,nodes,m,edges){
  const load={},edge={},queued={};let unr=0;const RT=routes(sb,nodes,edges);
  sb.classes.forEach((c,ci)=>{
    let r=c.rate*m,prev=null;
    for(const id of RT[ci].route){
      const n=nodes[id];
      if(prev){const k=prev+'>'+id;edge[k]=(edge[k]||0)+r}
      if(n.type!=='client')load[id]=(load[id]||0)+r;
      if(n.type==='cache'||n.type==='cdn')r*=1-(n.hit??0);
      if(n.type==='gate'||n.type==='queue'){const a=(n.admit??Infinity);if(r>a){queued[id]=(queued[id]||0)+r-a;r=a}}
      prev=id;
    }
    if(!RT[ci].reached)unr+=r;
  });
  const util={};
  for(const id in load){const n=nodes[id];util[id]=n.cap?load[id]/(n.cap*n.n):0}
  return {load,edge,util,queued,unr,RT};
}
function flowEval(sb,S){
  const nodes=applyUps(sb,S);const E=S.edges||null;
  const okAt=m=>{const L=flowLoad(sb,nodes,m,E);return L.unr<=1e-9&&Object.values(L.util).every(x=>x<=1+1e-9)};
  let best=0;for(const m of STEPS){if(okAt(m))best=m;else break}
  if(!best){let lo=0,hi=1;for(let i=0;i<12;i++){const mid=(lo+hi)/2;if(okAt(mid))lo=mid;else hi=mid}best=+lo.toFixed(2)}
  const L1=flowLoad(sb,nodes,1,E);
  const used=new Set();for(const t of L1.RT)for(const id of t.route)used.add(id);
  const spof=[...used].filter(id=>{const n=nodes[id];return n.type!=='client'&&n.type!=='cdn'&&n.n<=1&&!n.ha});
  let cost=0;for(const id in nodes){const n=nodes[id];if(n.on&&n.type!=='client')cost+=COST(n,S)*n.n}const B=BUD(sb,S);
  for(const u of sb.upgrades||[])if(S.up[u.id])cost+=UC(u,S);
  const risks=(sb.upgrades||[]).filter(u=>S.up[u.id]&&u.risk).map(u=>u.risk);
  const broken=sb.classes.map((c,i)=>({c,t:L1.RT[i]})).filter(x=>!x.t.reached).map(x=>({label:x.c.label,miss:x.t.miss,sink:x.t.sink}));
  const idle=Object.values(nodes).filter(n=>n.on&&n.type!=='client'&&!used.has(n.id)).map(n=>n.id);
  const T=sb.target||10;
  let score=Math.round(55*Math.min(1,Math.log(Math.max(best,1))/Math.log(T)));
  if(best>=T)score+=5;
  score+=spof.length?Math.max(0,15-spof.length*8):20;
  score+=cost<=(B||Infinity)?20:Math.max(0,Math.round(20-20*(cost/B-1)));
  score-=risks.length*8;if(risks.length)score=Math.min(score,79);if(best<T)score=Math.min(score,65);if(B&&cost>B)score=Math.min(score,cost>B*1.5?65:79);
  if(broken.length)score=Math.min(score,10);
  score=Math.max(0,Math.min(100,score));
  return {nodes,best,spof,cost,risks,score,letter:LETTER(score),target:T,broken,idle,used};
}

/* 实时指标：p99 延迟、错误率（只用于展示和混沌演练，不参与评级） */
const LAT={client:0,lb:1,service:12,cache:1,db:6,cdn:4,gate:1,queue:3,blob:40,search:25,stream:5,worker:60};
function chaosNodes(nodes,chaos){
  const o=clone(nodes);
  for(const id in chaos||{}){const c=chaos[id],n=o[id];if(!n||!c)continue;
    if(c.kill&&n.type!=='client'&&n.type!=='cdn'){n.n=n.ha&&n.n<=1?1:Math.max(0,n.n-1)}
    if(c.cold&&n.hit!=null)n.hit=0;
    if(c.slow)n.slowX=5;}
  return o;
}
function flowMetrics(sb,nodes,m,chaos,edges){
  const E=chaosNodes(nodes,chaos);const L=flowLoad(sb,E,m,edges);
  let tot=0,err=0,qd=0;const seg=[];
  sb.classes.forEach((c,ci)=>{
    const r=c.rate*m;tot+=r;let alive=1,lat=0;
    for(const id of L.RT[ci].route){const n=E[id];if(!n||!n.on||n.type==='client')continue;
      const u=n.cap?(n.n>0?L.util[id]||0:Infinity):0;const base=(n.lat??LAT[n.type]??5)*(n.slowX||1);
      if(u>1){const keep=isFinite(u)?1/u:0;err+=r*alive*(1-keep);alive*=keep;lat+=base*25}
      else lat+=base/(1-Math.min(u,0.95));
      if((n.type==='gate'||n.type==='queue')&&L.queued[id]&&L.load[id]){const qf=L.queued[id]/L.load[id];
        qd+=r*alive*qf;alive*=1-qf}
      if(n.type==='cache'||n.type==='cdn'){const h=n.hit??0;seg.push({lat,w:r*alive*h});alive*=1-h}
    }
    if(L.RT[ci].reached)seg.push({lat,w:r*alive});else err+=r*alive;
  });
  const ok=seg.reduce((a,x)=>a+x.w,0);const mean=ok?seg.reduce((a,x)=>a+x.w*x.lat,0)/ok:0;
  seg.sort((a,b)=>b.lat-a.lat);let acc=0,p99=0;for(const x of seg){acc+=x.w;if(acc>=ok*0.01){p99=x.lat;break}}
  return {L,E,p99:p99*1.6,mean,errRate:tot?err/tot:0,queuedRate:tot?qd/tot:0,tot};
}
const ms=v=>v>=1000?(v/1000).toFixed(v>=1e4?0:1)+'s':Math.round(v)+'ms';
const hf=h=>h<1?Math.round(h*60)+' 分钟':h.toFixed(1)+'h';
const pct=v=>v<=0?'0%':v<0.001?'<0.1%':(v*100).toFixed(v<0.1?1:0)+'%';

/* ---------- batch ---------- */
function batchState(sb){return {n:sb.workers.n,machine:sb.machine||sb.machines[0].id,threads:sb.threads.v,up:{}}}
function batchEval(sb,S){
  const p={hotShare:sb.hotShare,sideGB:sb.sideGB,taskGB:sb.taskGB,thr:sb.workers.thr,timeX:1};
  for(const u of sb.upgrades||[])if(S.up[u.id]){Object.assign(p,u.set||{});if(u.timeX)p.timeX*=u.timeX}
  const mc=sb.machines.find(x=>x.id===S.machine)||sb.machines[0];
  const t=S.threads,n=S.n;
  const perWorker=p.thr*Math.min(t,mc.vcpu||4);
  const D=sb.dataTB*1e6;// MB
  const evenH=D*(1-p.hotShare)/(n*perWorker)/3600*p.timeX;
  const hotH=D*p.hotShare/p.thr/3600*p.timeX;
  const totalH=Math.max(evenH,hotH)+0.15;
  const memNeed=p.sideGB+t*p.taskGB;const memCap=mc.mem*0.8;
  const oom=memNeed>memCap;
  const cost=n*mc.price*(oom?Math.min(totalH,2):totalH)*(sb.autoscale?Math.min(1,(evenH+0.15)/totalH)+0.05:1);
  let score=0;
  if(!oom){
    score+=totalH<=sb.slaH?50:Math.max(0,Math.round(50-25*(totalH/sb.slaH-1)));
    score+=cost<=sb.budget?25:Math.max(0,Math.round(25-25*(cost/sb.budget-1)));
    score+=hotH<=evenH*1.3?25:Math.max(0,Math.round(25-10*(hotH/evenH-1.3)));
  }
  const risks=(sb.upgrades||[]).filter(u=>S.up[u.id]&&u.risk).map(u=>u.risk);score-=risks.length*8;if(risks.length)score=Math.min(score,79);
  if(oom||totalH>sb.slaH)score=Math.min(score,65);if(cost>sb.budget)score=Math.min(score,cost>sb.budget*1.5?65:79);score=Math.max(0,Math.min(100,score));
  return {mc,perWorker,evenH,hotH,totalH,memNeed,memCap,oom,cost,score,letter:oom?'F':LETTER(score),p,risks};
}

/* ---------- render ---------- */
const COL={client:'#7dd3fc',lb:'#a5b4fc',service:'#5ee0a0',cache:'#ff8fa3',db:'#f7e463',cdn:'#fb923c',gate:'#c4a5ff',queue:'#fb923c',blob:'#4fc1c6',search:'#8f9bff',stream:'#4fc1c6',worker:'#5ee0a0'};
const TYPE={client:'用户',lb:'负载均衡/网关',service:'服务',cache:'缓存',db:'数据库',cdn:'CDN',gate:'准入/候车室',queue:'队列',blob:'对象存储',search:'搜索',stream:'流',worker:'Worker'};

const SBF_CSS=`.sb-canvas{padding:12px 12px 6px}
.sbf-tray{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:4px 0 8px;padding:8px 10px;border:1px dashed #2a3874;border-radius:14px;background:#0a1230cc;min-height:52px;transition:background .15s,border-color .15s}
.sbf-tray.drop{border-color:#ff6b5a;background:#3a132066}
.sbf-th{font:700 12px var(--hd);letter-spacing:.06em;color:#8d97c7;margin-right:4px}
.sbf-chip{display:inline-flex;align-items:center;gap:6px;background:#111a40;border:1px solid #2a3874;border-radius:999px;padding:5px 12px 5px 6px;min-height:40px;color:#eef1ff;font-size:13.5px;cursor:grab;touch-action:none;transition:transform .12s,border-color .12s}
.sbf-chip:hover{border-color:#f7e463;transform:translateY(-1px)}
.sbf-chip i,.sbf-ghost i{width:26px;height:26px;border-radius:50%;display:inline-flex;align-items:center;justify-content:center;color:#0b1433;font:800 9.5px var(--hd);font-style:normal;flex:none}
.sbf-ghost{position:fixed;z-index:99;pointer-events:none;transform:translate(-50%,-50%);display:flex;gap:6px;align-items:center;background:#111a40;border:2px solid #f7e463;border-radius:14px;padding:8px 14px;color:#eef1ff;font-size:14px;box-shadow:0 12px 30px #0009;opacity:.95}
.sbf-scroll{overflow-x:auto;border-radius:12px}
.sbf-svg{display:block;width:100%;min-width:640px;height:auto;user-select:none;-webkit-user-select:none;touch-action:pan-x pan-y}
.sbf-svg .bn{cursor:grab}.sbf-svg .bn,.sbf-svg .bn *{touch-action:none}
.sbf-svg .bn rect.box{filter:drop-shadow(0 6px 14px #0007);transition:stroke-width .1s}
.sbf-svg .bn:hover rect.box{stroke-width:3}
.sbf-svg .bn.lift{cursor:grabbing}.sbf-svg .bn.lift rect.box{filter:drop-shadow(0 14px 26px #000c);stroke-width:3.5}
.sbf-svg .bn:focus-visible rect.box{stroke:#f7e463!important;stroke-width:4}
.sbf-svg .be.warm{stroke:#f7b955}
.sbf-svg .bn .t3{font:11px var(--tx);opacity:.62}.sbf-cloud{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:0 0 10px;grid-column:1/-1}.sbf-cloud b{font-size:13px;opacity:.75;margin-right:4px}.sbf-cloud button{font:600 13px var(--tx);padding:5px 12px;border-radius:999px;border:1px solid #3a4a8a;background:transparent;color:inherit;cursor:pointer}.sbf-cloud button.on{background:#f7e463;color:#121735;border-color:#f7e463}.sbf-svc{border:1px solid #2a3874;border-radius:10px;padding:8px 10px;margin:8px 0;font-size:13.5px}.sbf-svc b{display:block;font-size:14.5px}.sbf-svc .hint{margin:2px 0 0}
.sbf-svg .bn .t1{font:700 17px var(--tx)}.sbf-svg .bn .t2{font:13.5px var(--tx)}.sbf-svg .bn .u{font:800 14px var(--hd)}.sbf-svg .bn .bg{font:800 10.5px var(--hd)}
.sbf-svg .elab{fill:#a9b2d9;font:600 13px var(--tx);text-anchor:middle;paint-order:stroke;stroke:#070d26;stroke-width:4px;stroke-linejoin:round}
.sbf-new{fill:#f7e463;font:800 12px var(--hd);letter-spacing:.05em}
.sbf-foot{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;font-size:12px;color:#8d97c7;padding:8px 2px 2px}
#sbf-toast{color:#f7e463;font-weight:700}
.sbf-ups{display:grid;gap:8px}.sbf-ups .up{min-height:0}
.sbf-drag{font-style:normal;font-size:12px;color:var(--teal)}
.sbf-svg .be.idle{stroke:#4a5896;stroke-dasharray:4 6}.sbf-svg .elab.dim{fill:#6f7aae;font-weight:500}
.sbf-svg .be-hit{cursor:pointer}.sbf-svg .be-hit:hover+*{opacity:1}
.sbf-svg .bn.idle rect.box{opacity:.55;stroke-dasharray:6 5}
.sbf-svg .bn.tgt rect.box{stroke:#f7e463!important;stroke-width:4}
.sbf-svg .bn .port{fill:#0b1433;stroke:#eef1ff;stroke-width:2.5;cursor:crosshair;transition:r .1s}.sbf-svg .bn .port:hover{fill:#f7e463;r:11}
.sb.flow .sb-side .big1{font:800 18px var(--hd);margin:6px 0}
.sbf-aw{margin-top:6px;font-size:14px}
.sb.flow .sb-grid{grid-template-columns:minmax(0,1fr);position:relative}
.sb.flow .sb-side{display:grid;grid-template-columns:minmax(0,1.1fr) minmax(0,1fr) minmax(0,.9fr);gap:18px;border-color:#2a3874;padding:16px 18px}
.sb.flow .sb-side:empty{display:none}
.sb.flow .sb-side h3{display:flex;align-items:center;gap:8px;margin:0}.sbf-dot{width:14px;height:14px;border-radius:50%;flex:none}
.sb.flow .sb-side .chh{margin-top:0}
.sbf-x{float:right;width:34px;height:34px;border-radius:50%;border:1px solid var(--line);background:var(--panel2);color:var(--ink);font-size:18px;line-height:1;margin:-4px -4px 0 6px}
@media(max-width:900px){.sb.flow .sb-side{grid-template-columns:minmax(0,1fr)}}
@media(max-width:700px){.sbf-chip{font-size:13px}}
.sbf-swipe{display:none;color:#f7e463}@media(max-width:1000px){.sbf-swipe{display:inline}}`;
function injectSbf(){if(document.getElementById('sbf-css'))return;const s=document.createElement('style');s.id='sbf-css';s.textContent=SBF_CSS;document.head.appendChild(s)}
function render(el,sb,hooks){
  if(window.Builder&&window.Builder.injectCss)window.Builder.injectCss();injectSbf();
  const S=sb.kind==='batch'?batchState(sb):flowState(sb);
  if(hooks.saved)Object.assign(S,hooks.saved);
  if(sb.kind!=='batch'){S.chaos=S.chaos||{};if(!Array.isArray(S.edges))S.edges=canonEdges(sb,applyUps(sb,S));}
  const INIT=sb.kind==='batch'?null:flowEval(sb,flowState(sb));const INIT_E=sb.kind==='batch'?null:flowState(sb).edges;
  el.innerHTML=`<div class="sb${sb.kind==='batch'?'':' flow'}">
   <div class="sb-head"><h2>${esc(sb.title)}</h2><p>${esc(sb.brief)}</p><div class="facts">${(sb.facts||[]).map(f=>`<span>${esc(f)}</span>`).join('')}</div></div>
   <div class="sb-grid"><div class="sb-canvas" id="sb-canvas"></div><aside class="sb-side" id="sb-side"></aside></div>
   <div class="sb-stats" id="sb-stats"></div>
   <div class="sb-ups" id="sb-ups"></div>
   <div class="sb-sub"><label class="hint" for="sb-why">改完以后写下：你改了哪几处、每处为什么（要带数字，比如「峰值 100 万/秒，数据库只扛 1 万，所以…」）</label>
   <textarea id="sb-why" placeholder="1. …因为…\n2. …因为…\n还剩什么风险：…">${esc(hooks.draft||'')}</textarea>
   <div class="acts"><button class="go" id="sb-submit">交卷：评级 + 面试官看理由</button><button class="ghost" id="sb-reset">恢复初始设计</button></div><div id="sb-out"></div></div></div>`;
  let sel=null;
  const $=id=>el.querySelector('#'+id);
  const persist=()=>{hooks.persist&&hooks.persist(S,$('sb-why').value)};
  $('sb-why').addEventListener('input',persist);
  function draw(){
    if(sb.kind==='batch')drawBatch();else drawFlow();
    persist();
  }
  /* flow drawing：能拖的画布。组件拖着换位置；「要加的组件」从上面的托盘拖上画布 = 打开那个改动，拖回托盘 = 撤掉。
     连线由请求路径自动画出来；评分仍是 flowEval，不受位置影响。 */
  const NW=192,NH=70;
  const SH={client:'U',lb:'LB',service:'API',cache:'R',db:'DB',cdn:'CDN',gate:'GT',queue:'MQ',blob:'S3',search:'ES',stream:'ST',worker:'WK'};
  const RM=typeof matchMedia==='function'&&matchMedia('(prefers-reduced-motion: reduce)').matches;
  const STRUCT=(sb.upgrades||[]).filter(u=>(u.on||[]).length);
  const defPos=id=>{const n=sb.nodes.find(x=>x.id===id);return {x:30+(n?n.x:0)*240,y:40+(n?n.y:0)*132}};
  const posOf=id=>(S.pos&&S.pos[id])||defPos(id);
  const clip=(t,max)=>{let w=0,o='';for(const ch of String(t)){w+=/[\u0000-\u00ff]/.test(ch)?0.56:1;if(w>max)return o+'…';o+=ch}return o};
  const geom=(a,b)=>{const x1=a.x+NW,y1=a.y+NH/2,x2=b.x,y2=b.y+NH/2;const back=x2<x1+30;const dx=Math.max(50,Math.abs(x2-x1)/2);
    return back?[x1,y1,x1+70,y1+(y2>y1?60:-60),x2-70,y2+(y2>y1?-60:60),x2,y2]:[x1,y1,x1+dx,y1,x2-dx,y2,x2,y2]};
  const bez=(g,t)=>{const u=1-t;return {x:u*u*u*g[0]+3*u*u*t*g[2]+3*u*t*t*g[4]+t*t*t*g[6],y:u*u*u*g[1]+3*u*u*t*g[3]+3*u*t*t*g[5]+t*t*t*g[7]}};
  let drag=null,vb=null,parts=[],raf=0,toast='',selEdge=null,connect=false,cfrom=null;
  const lab=id=>((S.nodes[id]||sb.nodes.find(n=>n.id===id)||{}).label||id);
  function addEdge(a,b){if(!a||!b||a===b||(S.nodes[b]&&S.nodes[b].type==='client'))return false;if(S.edges.some(e=>e[0]===a&&e[1]===b))return false;S.edges.push([a,b]);toast=`连上了：${lab(a)} → ${lab(b)}`;return true}
  function delEdge(k){const [a,b]=k.split('>');S.edges=S.edges.filter(e=>!(e[0]===a&&e[1]===b));toast=`删掉了：${lab(a)} → ${lab(b)}`;if(selEdge===k)selEdge=null}
  function wantEdges(id,nodes){return canonEdges(sb,nodes).filter(e=>e[0]===id||e[1]===id)}
  function skeleton(){
    if($('sbf-svg'))return;
    $('sb-canvas').innerHTML=`<p class="hint" style="margin:0 0 10px;color:#c3cbee"><b>先做什么：</b>① 点「▶ 跑」，看扛没扛住、谁先撑不住 → ② 从「可以加的组件」拖一个上去，或点组件加台数 → ③ 再跑，扛住了就到下面写理由交卷</p><div id="sbf-bar"></div><div class="sbf-tray" id="sbf-tray" aria-label="可以加的组件"></div>
      <div class="sbf-scroll"><svg class="sbf-svg" id="sbf-svg" role="application" aria-label="系统组件图：拖动组件换位置，点组件调台数"></svg></div>
      <div class="sbf-foot"><span><b class="sbf-swipe">← 左右滑动看全图 → · </b>从组件右边的圆点拉线连到下一个组件（手机用「连线模式」点两下）· 点线可以删 · 点组件调台数 · 托盘里的组件拖上画布就是加上，拖回托盘就撤掉</span><span id="sbf-toast"></span></div><div id="sb-day"></div>`;
    bindCanvas();
  }
  function trayHtml(R){
    const items=STRUCT.filter(u=>!S.up[u.id]);
    if(!STRUCT.length)return `<span class="sbf-th">这关不用加新组件：拖组件摆位置，点组件调台数，下面的改动卡片改参数。</span>`;
    return `<span class="sbf-th">可以加的组件 · 拖上画布</span>${items.map(u=>{const ns=u.on.map(id=>sb.nodes.find(n=>n.id===id)).filter(Boolean);
      return `<button class="sbf-chip" data-place="${esc(u.id)}" title="${esc((u.desc||'')+(UC(u,S)?' · +'+money(UC(u,S))+'/月':''))}">${ns.map(n=>`<i style="background:${COL[n.type]||'#aaa'}">${esc(SH[n.type]||'?')}</i>`).join('')}<span>${esc(u.label)}</span></button>`}).join('')||'<span class="sbf-th">托盘里的组件都放上去了，拖回这里可以撤掉。</span>'}`;
  }
  function fitVB(R){
    const on=Object.values(R.nodes).filter(n=>n.on).map(n=>posOf(n.id));if(!on.length)return {x:0,y:0,w:900,h:420};
    const x0=Math.min(...on.map(p=>p.x))-40,y0=Math.min(...on.map(p=>p.y))-46,x1=Math.max(...on.map(p=>p.x))+NW+40,y1=Math.max(...on.map(p=>p.y))+NH+40;
    let w=Math.max(900,x1-x0),h=Math.max(300,y1-y0);let x=x0-(w-(x1-x0))/2;
    return {x,y:y0,w,h};
  }
  function drawFlow(){
    skeleton();
    const R=flowEval(sb,S);const M=flowMetrics(sb,R.nodes,S.m,S.chaos,S.edges);const nodes=M.E;const L=M.L;const MI=flowMetrics(sb,INIT.nodes,S.m,{},INIT_E);
    if(selEdge){const [a,b]=selEdge.split('>');if(!nodes[a]||!nodes[b]||!nodes[a].on||!nodes[b].on||!S.edges.some(e=>e[0]===a&&e[1]===b))selEdge=null}
    const brokenAt=new Set(R.broken.map(b=>b.miss&&b.miss[0]).filter(Boolean));
    const act=Object.values(nodes).filter(n=>n.on);
    $('sbf-bar').innerHTML=`<div class="mchips" role="group" aria-label="流量倍数">${[1,10,100,R.target].filter((v,i,a)=>a.indexOf(v)===i).map(v=>`<button class="mc${S.m===v?' on':''}" data-m="${v}">×${v}${v===R.target?' 目标':''}</button>`).join('')}<button class="mc crash${S.crash?' on':''}" data-crash="1">宕机测试</button><button class="mc play on" data-runit="1">▶ 跑</button><button class="mc${connect?' on':''}" data-connect="1">${connect?(cfrom?'连线：再点终点':'连线：点起点'):'连线模式'}</button>${Object.keys(S.chaos).some(k=>S.chaos[k])?'<button class="mc" data-clearchaos="1">撤销混沌</button>':''}</div>`;
    if(!drag)$('sbf-tray').innerHTML=trayHtml(R);
    if(!drag||!vb)vb=fitVB(R);
    const svg=$('sbf-svg');svg.setAttribute('viewBox',`${Math.round(vb.x)} ${Math.round(vb.y)} ${Math.round(vb.w)} ${Math.round(vb.h)}`);svg.style.minWidth=Math.round(vb.w*0.56)+'px';
    let h='<defs><marker id="sbf-ar" viewBox="0 0 10 10" refX="9" refY="5" markerUnits="userSpaceOnUse" markerWidth="11" markerHeight="11" orient="auto"><path d="M0 0L10 5L0 10z" class="bd-arrow"/></marker></defs>';
    const edges=[];const seenE=new Set();
    for(const [a,b] of S.edges){const k=a+'>'+b;if(seenE.has(k))continue;seenE.add(k);if(!nodes[a]||!nodes[b]||!nodes[a].on||!nodes[b].on)continue;
      const g=geom(posOf(a),posOf(b));const f=L.edge[k]||0;const dead=nodes[b].cap&&nodes[b].n<1;const u=dead?2:(L.util[b]||0);
      const d=`M${g[0]} ${g[1]} C${g[2]} ${g[3]},${g[4]} ${g[5]},${g[6]} ${g[7]}`;
      if(f>0){edges.push({k,g,f,u});const w=Math.max(2,Math.min(6,1+Math.log10(f+1)*0.7));
        h+=`<path d="${d}" class="be live${u>1?' hot':u>0.8?' warm':''}${selEdge===k?' sel':''}" style="stroke-width:${w.toFixed(1)}" marker-end="url(#sbf-ar)"/>`;
        const mid=bez(g,0.5);h+=`<text x="${mid.x}" y="${mid.y-9}" class="elab">${fmt(f)}/s</text>`}
      else{h+=`<path d="${d}" class="be idle${selEdge===k?' sel':''}" marker-end="url(#sbf-ar)"/>`;const mid=bez(g,0.5);h+=`<text x="${mid.x}" y="${mid.y-9}" class="elab dim">没走流量</text>`}
      h+=`<path d="${d}" class="be-hit" data-edge="${esc(k)}"><title>${esc(lab(a))} → ${esc(lab(b))}（点一下可删）</title></path>`}
    h+='<g id="sbf-parts"></g>';
    const total=sb.classes.reduce((a,c)=>a+c.rate,0)*S.m;
    for(const n of act){const p=posOf(n.id);const ch=S.chaos[n.id]||{};const dead=n.cap&&n.n<1;const u=dead?Infinity:L.util[n.id];const over=u>1;const sp=S.crash&&R.spof.includes(n.id);
      const col=COL[n.type]||'#aaa';const added=STRUCT.some(x=>S.up[x.id]&&x.on.includes(n.id));
      const idle=R.idle.includes(n.id);const brk=brokenAt.has(n.id);
      const uTxt=n.type==='client'||!n.cap?'':dead?'宕机':(u||0)>9.99?'>999%':Math.round((u||0)*100)+'%';const uCol=over||dead?'#ff6b5a':u>0.8?'#f7b955':'#5ee0a0';
      const line2=n.type==='client'?fmt(total)+'/s':idle?`${n.cap?'×'+n.n+' · ':''}没接进流量`:`${n.cap?'×'+n.n+' · ':''}${fmt(L.load[n.id]||0)}/s`;
      const tag=[ch.kill||ch.cold||ch.slow?(dead?'已宕机':[ch.kill?'少一台':'',ch.cold?'冷缓存':'',ch.slow?'变慢':''].filter(Boolean).join('·')):'',L.queued[n.id]?'排队 '+fmt(L.queued[n.id])+'/s':''].filter(Boolean).join(' · ');
      h+=`<g class="bn${sel===n.id?' sel':''}${cfrom===n.id?' cfrom':''}${idle?' idle':''}${over||dead?' over':''}${sp?' spof':''}${dead?' dead':''}${drag&&drag.id===n.id&&drag.moved?' lift':''}" data-n="${esc(n.id)}" tabindex="0" role="button" aria-label="${esc(n.label)} ${esc(uTxt)}"><title>${esc(n.label)}</title>
        <rect class="box" x="${p.x}" y="${p.y}" width="${NW}" height="${NH}" rx="14" style="stroke:${col}"/>
        <circle cx="${p.x+26}" cy="${p.y+30}" r="17" fill="${col}"/><text class="bg" x="${p.x+26}" y="${p.y+33.5}" text-anchor="middle">${esc(SH[n.type]||'?')}</text>
        <text class="t1" x="${p.x+50}" y="${p.y+27}">${esc(clip(n.label,8.2))}</text><text class="t2" x="${p.x+50}" y="${p.y+47}">${esc(line2)}</text>${(()=>{const v=svcOf(n,S.cloud);return v&&v.name!=='—'?`<text class="t3" x="${p.x+50}" y="${p.y+63}">${esc(clip(v.name,12.5))}</text>`:''})()}
        ${uTxt?`<text class="u" x="${p.x+NW-10}" y="${p.y+47}" text-anchor="end" fill="${uCol}">${uTxt}</text>`:''}
        ${n.type!=='client'&&n.cap?`<rect x="${p.x+10}" y="${p.y+58}" width="${NW-20}" height="5" rx="2.5" class="ub"/><rect x="${p.x+10}" y="${p.y+58}" width="${Math.min(NW-20,(isFinite(u)?u||0:1)*(NW-20))}" height="5" rx="2.5" fill="${uCol}"/>`:''}
        ${added?`<text x="${p.x+NW-10}" y="${p.y-7}" class="sbf-new" text-anchor="end">新加</text>`:''}
        ${tag?`<text x="${p.x+8}" y="${p.y-7}" class="cht">${esc(tag)}</text>`:''}
        ${sp?`<text x="${p.x+NW/2}" y="${p.y-7}" class="spt" text-anchor="middle">单点故障</text>`:''}
        ${brk?`<text x="${p.x+NW+14}" y="${p.y+NH/2-14}" class="spt">请求断在这</text>`:''}
        <circle class="port" cx="${p.x+NW}" cy="${p.y+NH/2}" r="9" data-port="${esc(n.id)}"><title>从这里拉线</title></circle></g>`}
    svg.innerHTML=h;
    parts=[];if(!RM)for(const e of edges){const k=Math.max(2,Math.min(8,Math.round(1+Math.log10(e.f+1)*1.3)));for(let i=0;i<k;i++)parts.push({g:e.g,t:i/k,v:0.22+Math.min(0.55,Math.log10(e.f+1)*0.06),red:e.u>1})}
    $('sbf-parts').innerHTML=parts.map((q,i)=>`<circle r="${q.red?3.6:3}" class="pt${q.red?' r':''}" id="sbfp${i}"/>`).join('');
    if(!raf&&parts.length)raf=requestAnimationFrame(anim);
    $('sbf-toast').textContent=toast;
    const over=Object.entries(L.util).filter(([id,u])=>u>1||(nodes[id].cap&&nodes[id].n<1)).map(([id])=>nodes[id].label);const mf=v=>v>=100?Math.round(v):+(+v).toFixed(1);const mtag='×'+mf(S.m);
    if(!drag){
    $('sb-stats').innerHTML=`<div class="sbf-cloud" role="group" aria-label="按哪家云算钱"><b>按哪家云算钱</b>${['aws','gcp'].map(c=>`<button data-sbcloud="${c}" class="${(S.cloud||'aws')===c?'on':''}" aria-pressed="${(S.cloud||'aws')===c}">${c==='aws'?'AWS':'GCP'}</button>`).join('')}<span class="hint">组件下面那行小字是具体服务，点组件看机型和月价</span></div>`+stat(R.letter,'当前评级',`${R.score}/100`,R.letter)+stat('×'+R.best,'撑到',`目标 ×${R.target} · 初始 ×${INIT.best}`,R.best>=R.target?'ok':'bad')+stat(ms(M.p99),'p99 延迟 @'+mtag,`${M.queuedRate>0.001?'另有 '+pct(M.queuedRate)+' 在排队 · ':''}初始设计 ${ms(MI.p99)}`,M.p99<1000?'ok':'bad')+stat(pct(M.errRate),'错误率 @'+mtag,`初始设计 ${pct(MI.errRate)}`,M.errRate<0.001?'ok':'bad')+stat(money(R.cost),'月成本 · '+(S.cloud==='gcp'?'GCP':'AWS')+' 价',BUD(sb,S)?`预算 ${money(BUD(sb,S))}`:'',R.cost<=(BUD(sb,S)||Infinity)?'ok':'bad')+stat(R.spof.length,'单点故障',R.spof.length?R.spof.map(id=>nodes[id].label).join('、'):'无',R.spof.length?'bad':'ok')
      +R.broken.map(b=>`<p class="warn">「${esc(b.label)}」请求断了：${b.miss?`${esc(lab(b.miss[0]))} 后面要接到 ${esc(lab(b.miss[1]))}（缺 ${esc(lab(b.miss[0]))} → ${esc(lab(b.miss[1]))} 这根线）`:`走不到 ${esc(lab(b.sink))}`}。有请求断了，评级只能是 F。</p>`).join('')
      +(R.idle.length?`<p class="warn">没接进流量的组件（照样收钱）：${R.idle.map(id=>esc(lab(id))).join('、')} — 从上游组件右边的圆点拉线连到它。</p>`:'')
      +(over.length?`<p class="warn">${mtag} 时挂掉的：${over.map(esc).join('、')}</p>`:`<p class="okk">${mtag} 时所有组件都扛得住</p>`)+(R.risks.length?`<p class="warn">引入的风险：${R.risks.map(esc).join('；')}</p>`:'');
    side(nodes,L);
    ups();
    $('sb-day').innerHTML=dayHtml();}
  }
  function anim(ts){
    raf=0;if(!el.isConnected||!$('sbf-svg'))return;
    const now=ts/1000;const dt=Math.min(0.05,now-(anim.last||now));anim.last=now;
    for(let i=0;i<parts.length;i++){const q=parts[i];q.t=(q.t+dt*q.v)%1;const c=document.getElementById('sbfp'+i);if(c){const b=bez(q.g,q.t);c.setAttribute('cx',b.x);c.setAttribute('cy',b.y)}}
    if(parts.length)raf=requestAnimationFrame(anim);
  }
  function place(uid,p){
    const u=STRUCT.find(x=>x.id===uid);if(!u)return;
    S.up[u.id]=true;const dropped=[];for(const x of u.excl||[])if(S.up[x]){S.up[x]=false;dropped.push(((sb.upgrades||[]).find(y=>y.id===x)||{}).label||x)}
    S.pos=S.pos||{};u.on.forEach((id,i)=>{if(p)S.pos[id]={x:Math.round(p.x+i*30),y:Math.round(p.y+i*86)};});
    const gone=(u.off||[]).map(id=>(sb.nodes.find(n=>n.id===id)||{}).label).filter(Boolean);
    toast=`加上了：${u.label}${gone.length?`（同时撤掉 ${gone.join('、')}）`:''}${dropped.length?`；和它互斥的「${dropped.join('、')}」已取消`:''} · 记得拉线把它接进去`;
    sel=u.on[0];
  }
  function unplace(id){const us=STRUCT.filter(x=>S.up[x.id]&&x.on.includes(id));if(!us.length)return false;for(const u of us)S.up[u.id]=false;toast=`撤掉了：${us.map(u=>u.label).join('、')}`;if(sel===id)sel=null;return true}
  function bindCanvas(){
    const svg=$('sbf-svg');
    const pt=e=>{const q=svg.createSVGPoint();q.x=e.clientX;q.y=e.clientY;const r=q.matrixTransform(svg.getScreenCTM().inverse());return {x:r.x,y:r.y}};
    const overTray=e=>{const r=$('sbf-tray').getBoundingClientRect();return e.clientX>=r.left&&e.clientX<=r.right&&e.clientY>=r.top-6&&e.clientY<=r.bottom+6};
    const nodeAt=p=>{const R=applyUps(sb,S);let hit=null;for(const id in R){if(!R[id].on)continue;const q=posOf(id);if(p.x>=q.x-6&&p.x<=q.x+NW+6&&p.y>=q.y-6&&p.y<=q.y+NH+6)hit=id}return hit};
    svg.addEventListener('pointerdown',e=>{const port=e.target.closest('[data-port]');const g=e.target.closest('[data-n]');const ed=e.target.closest('[data-edge]');
      if(connect&&g){e.preventDefault();const id=g.dataset.n;if(!cfrom)cfrom=id;else{if(addEdge(cfrom,id)){}cfrom=null}return draw()}
      if(port){e.preventDefault();try{svg.setPointerCapture(e.pointerId)}catch(_){}const a=port.dataset.port;const q=posOf(a);const p=pt(e);
        const tmp=document.createElementNS('http://www.w3.org/2000/svg','line');tmp.setAttribute('x1',q.x+NW);tmp.setAttribute('y1',q.y+NH/2);tmp.setAttribute('x2',p.x);tmp.setAttribute('y2',p.y);tmp.setAttribute('class','bd-temp');svg.appendChild(tmp);
        drag={kind:'link',from:a,tmp};return}
      if(ed){selEdge=ed.dataset.edge;sel=null;return draw()}
      if(!g)return;e.preventDefault();try{svg.setPointerCapture(e.pointerId)}catch(_){}
      const id=g.dataset.n;const p=pt(e);const q=posOf(id);drag={kind:'move',id,ox:p.x-q.x,oy:p.y-q.y,sx:e.clientX,sy:e.clientY,moved:false}});
    svg.addEventListener('pointermove',e=>{if(drag&&drag.kind==='link'){const p=pt(e);drag.tmp.setAttribute('x2',p.x);drag.tmp.setAttribute('y2',p.y);const t=nodeAt(p);svg.querySelectorAll('.bn.tgt').forEach(x=>x.classList.remove('tgt'));if(t&&t!==drag.from){const gg=svg.querySelector(`[data-n="${t}"]`);if(gg)gg.classList.add('tgt')}return}
      if(!drag||drag.kind!=='move')return;if(!drag.moved&&Math.hypot(e.clientX-drag.sx,e.clientY-drag.sy)<5)return;
      drag.moved=true;const p=pt(e);S.pos=S.pos||{};S.pos[drag.id]={x:Math.round(p.x-drag.ox),y:Math.round(p.y-drag.oy)};
      $('sbf-tray').classList.toggle('drop',overTray(e)&&STRUCT.some(x=>S.up[x.id]&&x.on.includes(drag.id)));drawFlow()});
    const end=e=>{if(drag&&drag.kind==='link'){const d=drag;drag=null;d.tmp.remove();const t=nodeAt(pt(e));if(t&&t!==d.from&&!addEdge(d.from,t)&&S.edges.some(x=>x[0]===d.from&&x[1]===t))toast='这根线已经有了';return draw()}
      if(!drag||drag.kind!=='move')return;const d=drag;drag=null;$('sbf-tray').classList.remove('drop');
      if(!d.moved){sel=d.id;selEdge=null;return draw()}
      if(overTray(e)&&unplace(d.id)){if(S.pos)delete S.pos[d.id]}
      draw()};
    svg.addEventListener('pointerup',end);svg.addEventListener('pointercancel',()=>{drag=null;draw()});
    // 托盘：按住拖到画布
    $('sbf-tray').addEventListener('pointerdown',e=>{const b=e.target.closest('[data-place]');if(!b)return;e.preventDefault();
      const ghost=document.createElement('div');ghost.className='sbf-ghost';ghost.innerHTML=b.innerHTML;ghost.style.left=e.clientX+'px';ghost.style.top=e.clientY+'px';document.body.appendChild(ghost);
      drag={kind:'tray',uid:b.dataset.place,sx:e.clientX,sy:e.clientY,moved:false,ghost}});
    const mv=e=>{if(!drag||drag.kind!=='tray')return;if(Math.hypot(e.clientX-drag.sx,e.clientY-drag.sy)>6)drag.moved=true;drag.ghost.style.left=e.clientX+'px';drag.ghost.style.top=e.clientY+'px'};
    const up=e=>{if(!drag||drag.kind!=='tray')return;const d=drag;drag=null;d.ghost.remove();
      if(!el.isConnected||!$('sbf-svg')){removeEventListener('pointermove',mv);removeEventListener('pointerup',up);return}
      const r=svg.getBoundingClientRect();const inside=e.clientX>=r.left&&e.clientX<=r.right&&e.clientY>=r.top&&e.clientY<=r.bottom;
      if(!d.moved)place(d.uid,null);else if(inside){const p=pt(e);place(d.uid,{x:p.x-NW/2,y:p.y-NH/2})}else return;
      draw()};
    addEventListener('pointermove',mv);addEventListener('pointerup',up);
  }
  function side(nodes,L){
    if(selEdge){const [a,b]=selEdge.split('>');const f=L.edge[selEdge]||0;const who=sb.classes.filter((c,i)=>{const r=L.RT[i].route;for(let j=1;j<r.length;j++)if(r[j-1]===a&&r[j]===b)return true;return false}).map(c=>c.label);
      $('sb-side').innerHTML=`<div class="sbf-c1"><button class="sbf-x" data-desel="1" aria-label="关闭">×</button><h3>连线</h3><p class="big1">${esc(lab(a))} → ${esc(lab(b))}</p><p>${f>0?`现在流过 <b>${fmt(f)}/s</b>`:'现在<b>没有请求</b>走这根线：请求只会按它该走的顺序往下找组件。'}</p></div>
        <div class="sbf-c2">${who.length?`<h4 class="chh">走这根线的请求</h4><p>${who.map(esc).join('、')}</p>`:''}</div>
        <div class="sbf-c3"><button class="bd-del" data-deledge="${esc(selEdge)}">删掉这根线</button><p class="hint">也可以按 Delete 键。</p></div>`;return}
    const n=sel&&nodes[sel];
    if(!n||n.type==='client'){if(innerWidth>900){$('sb-side').innerHTML='';return}$('sb-side').innerHTML=`<h3>怎么玩</h3><p class="hint">1. 点上面的「×${sb.target||10} 目标」，看哪个组件变红。</p><p class="hint">2. 点变红的组件，在这里加台数；不能加机器的，看它下面能做的改动。</p><p class="hint">3. 缺的组件（CDN、队列、候车室…）在画布上方的托盘里，拖上画布就加上了。</p><p class="hint">4. 连线自己拉：从组件右边的圆点拖到下一个组件；手机上先点「连线模式」，再依次点起点和终点。点一根线可以删掉。</p><p class="hint">5. 组件都能拖着换位置，摆成你在白板上会画的样子。</p>`;return}
    const base=S.nodes[n.id];
    const mine=(sb.upgrades||[]).filter(u=>!(u.on||[]).length&&Object.keys(u.set||{}).includes(n.id));
    const added=STRUCT.filter(x=>S.up[x.id]&&x.on.includes(n.id));
    $('sb-side').innerHTML=`<div class="sbf-c1"><button class="sbf-x" data-desel="1" aria-label="关闭">×</button><h3><i class="sbf-dot" style="background:${COL[n.type]||'#aaa'}"></i>${esc(n.label)}</h3><p class="hint">${esc(TYPE[n.type]||n.type)}</p>
     ${(()=>{const v=svcOf(n,S.cloud);if(!v)return '';const c=COST(n,S);return `<div class="sbf-svc"><b>${esc(v.name)}</b><span class="hint">${esc(v.spec)}</span><p class="hint">${v.usage?`按用量计费，这里用估算 ${money(c)}/月`:c?`${money(c)}/月 · 一台`:'不单独花钱'} · ${S.cloud==='gcp'?'GCP':'AWS'} 按需价</p></div>`})()}
     ${n.cap?`<p>单实例容量 <b>${fmt(n.cap)}/s</b>${n.hit!=null?` · 命中率 <b>${Math.round(n.hit*100)}%</b>`:''}${n.admit!=null?` · 放行 <b>${fmt(n.admit)}/s</b>`:''}</p>`:''}
     ${n.capNote?`<p class="hint">${esc(n.capNote)}</p>`:''}
     ${n.cap?`<p>当前负载 <b>${fmt(L.load[n.id]||0)}/s</b>，需要 ${Math.ceil((L.load[n.id]||0)/n.cap)} 个实例</p>`:''}
     ${(n.max||1)>1?`<div class="stepper"><button data-dn="-1" aria-label="减少实例">−</button><b>×${base.n}</b><button data-dn="1" aria-label="增加实例">+</button><button data-dn="x2">×2</button></div><p class="hint">最多 ${n.max} 个 · 每个 ${money(COST(n,S))}/月</p>`:n.cap?`<p class="hint">这个组件不能靠加机器扩容${n.type==='db'?'（单行热点 / 单主写入）':''}。</p>`:''}
     ${n.note?`<p class="hint">${esc(n.note)}</p>`:''}</div>
     <div class="sbf-c2">${mine.length?`<h4 class="chh">能对它做的改动</h4><div class="sbf-ups">${mine.map(u=>`<button class="up${S.up[u.id]?' on':''}" data-up="${esc(u.id)}" aria-pressed="${!!S.up[u.id]}"><b>${esc(u.label)}</b><span>${esc(u.desc||'')}</span>${UC(u,S)?`<small>+${money(UC(u,S))}/月</small>`:''}</button>`).join('')}</div>`:''}
     ${added.length?`<button class="bd-del" data-unplace="${esc(n.id)}">从画布撤掉（${esc(added.map(u=>u.label).join('、'))}）</button>`:''}
     ${!mine.length&&!added.length?`<h4 class="chh">能对它做的改动</h4><p class="hint">这个组件只能调台数。</p>`:''}
     ${(()=>{const outs=S.edges.filter(e=>e[0]===n.id&&nodes[e[1]]&&nodes[e[1]].on);const ins=S.edges.filter(e=>e[1]===n.id&&nodes[e[0]]&&nodes[e[0]].on);const miss=wantEdges(n.id,nodes).filter(w=>!S.edges.some(e=>e[0]===w[0]&&e[1]===w[1]));
       return `<h4 class="chh">连线</h4><p class="hint">${ins.length?'从 '+ins.map(e=>esc(lab(e[0]))).join('、')+' 进来':'还没有线连进来'} · ${outs.length?'连到 '+outs.map(e=>esc(lab(e[1]))).join('、'):'还没往外连'}</p>${miss.length?`<button class="ghost sbf-aw" data-autowire="${esc(n.id)}">按标准接法接上（${miss.length} 根）</button>`:''}`})()}</div>
     <div class="sbf-c3"><h4 class="chh">混沌演练</h4><div class="chb">${n.type!=='cdn'?`<button class="mc${(S.chaos[n.id]||{}).kill?' on':''}" data-chaos="kill">拔掉一台</button>`:''}${n.hit!=null?`<button class="mc${(S.chaos[n.id]||{}).cold?' on':''}" data-chaos="cold">缓存清空</button>`:''}<button class="mc${(S.chaos[n.id]||{}).slow?' on':''}" data-chaos="slow">变慢 ×5</button></div>
     <p class="hint">看 p99 和错误率怎么变：${n.ha?'有主备，拔掉主节点会切到备用。':n.n<=1&&n.type!=='cdn'?'只有 1 台，拔掉就整条链路断。':'还剩的实例要扛住全部流量。'}</p></div>`;
  }
  /* 「▶ 跑」：直接按目标流量算一遍，原地说好坏、谁先撑不住、可以试什么。改了设计会跟着重算 */
  let ran=false;
  function dayHtml(){
    const T=sb.target||10;
    if(!ran)return `<p class="hint dayh">▶ 跑：按目标流量 ×${T} 跑一遍，告诉你扛没扛住、谁先撑不住。</p>`;
    const R=flowEval(sb,S),M=flowMetrics(sb,R.nodes,T,S.chaos,S.edges),B=BUD(sb,S);
    const red=Object.entries(M.L.util).filter(([id,u])=>u>1||(M.E[id].cap&&M.E[id].n<1)).sort((a,b)=>b[1]-a[1]);
    const over=B&&R.cost>B;const bad=R.broken.length||red.length;const warn=!bad&&(R.idle.length||over||R.spof.length||R.risks.length);
    const L=[];
    if(R.broken.length)L.push(`<b>请求走不通：</b>${esc(R.broken.map(b=>b.label).join('、'))} 到不了终点，先把线接上。`);
    if(R.idle.length)L.push(`<b>加了但没接线：</b>${esc(R.idle.map(x=>R.nodes[x].label).join('、'))}。流量没经过，等于没加。`);
    if(red.length){const [id,u]=red[0],n=M.E[id],load=M.L.load[id]||0;
      L.push(n.n<1?`<b>${esc(n.label)}</b> 已经宕机，请求断在这里。`:`<b>先撑不住的是 ${esc(n.label)}：</b>要接 ${fmt(load)}/s，最多只能接 ${fmt(load/u)}/s，超了 ${u>=10?Math.round(u):u.toFixed(1)} 倍。`);
      if(red.length>1)L.push(`跟着红的：${esc(red.slice(1).map(([x])=>M.E[x].label).join('、'))}。`);
      const fix=(sb.upgrades||[]).filter(x=>!S.up[x.id]).filter(x=>{const S2={...S,up:{...S.up,[x.id]:true}};for(const k of x.excl||[])S2.up[k]=false;
        const nd=applyUps(sb,S2);S2.edges=[...S.edges,...canonEdges(sb,nd).filter(e=>(x.on||[]).includes(e[0])||(x.on||[]).includes(e[1]))];
        const u2=flowMetrics(sb,nd,T,S.chaos,S2.edges).L.util[id]||0;return u2<u*0.9}).map(x=>x.label);
      const mx=n.max||1;L.push(`<b>可以试：</b>${[n.n<mx?`点它加台数（现在 ${n.n} 台，最多 ${mx} 台）`:'',...fix.slice(0,3).map(esc)].filter(Boolean).join('；')||'减少到它这里的请求。'}`)}
    if(!bad){if(over)L.push(`<b>但超预算：</b>每月 ${money(R.cost)}，预算 ${money(B)}。看看哪个组件台数加多了。`);
      if(R.spof.length)L.push(`<b>但有单点：</b>${esc(R.spof.map(x=>R.nodes[x].label).join('、'))} 只有一台，挂了整条链路就断。`);
      if(R.risks.length)L.push(`<b>注意：</b>${esc(R.risks.join('；'))}`);
      if(!warn)L.push('没有组件超载，没有单点，也没超预算。到下面写理由交卷。')}
    if(R.idle.length||R.broken.length)L.push('<button class="mc on" data-autowire="*">帮我把线都接好</button>');
    return `<div class="day res ${bad?'no':warn?'mid':'yes'}" role="status"><h3>${bad?`✗ 没扛住 ×${T}`:warn?`△ 扛住了 ×${T}，但还有问题`:`✓ 扛住了 ×${T}`}</h3>
      <p class="kv">失败的请求 <b>${pct(M.errRate)}</b> · 最慢 1% 的请求 <b>${ms(M.p99)}</b> · 每月 <b>${money(R.cost)}</b>${bad?` · 现在最多撑到 <b>×${R.best}</b>`:''}</p>${L.map(x=>`<p>${x}</p>`).join('')}</div>`;
  }
  function ups(){
    const list=sb.upgrades||[];if(!list.length){$('sb-ups').innerHTML='';return}
    $('sb-ups').innerHTML=`<h3>可以做的改动</h3><div class="upl">${list.map(u=>`<button class="up${S.up[u.id]?' on':''}" data-up="${esc(u.id)}" aria-pressed="${!!S.up[u.id]}"><b>${esc(u.label)}</b><span>${esc(u.desc||'')}</span>${(sb.kind==='batch'?u.cost:UC(u,S))?`<small>+${money(sb.kind==='batch'?u.cost:UC(u,S))}${sb.kind==='batch'?'':'/月'}</small>`:''}${(u.on||[]).length&&sb.kind!=='batch'?'<em class="sbf-drag">也可以从画布上方的托盘拖上去</em>':''}</button>`).join('')}</div>`;
  }
  /* batch drawing */
  function drawBatch(){
    const R=batchEval(sb,S);
    const tiles=Math.min(S.n,120);const hotIdx=R.hotH>R.evenH*1.3?0:-1;
    const t90=Math.min(R.evenH,R.totalH);
    $('sb-canvas').innerHTML=`<div class="bp">
      <div class="bsrc"><b>${esc(sb.source||'源数据')}</b><span>${sb.dataTB} TB</span></div>
      <div class="barrow">→</div>
      <div class="bwk"><div class="tiles">${Array.from({length:tiles},(_,i)=>`<i class="${R.oom?'oom':i===hotIdx?'hot':''}"></i>`).join('')}</div><span>${S.n} 个 worker${S.n>tiles?'（画了前 '+tiles+' 个）':''} · ${esc(R.mc.label)} · 每个 ${S.threads} 线程</span></div>
      <div class="barrow">→</div>
      <div class="bsrc"><b>${esc(sb.sink||'目标表')}</b><span>${R.oom?'写不进去':'完成'}</span></div></div>
      <div class="tl"><div class="tlbar"><i style="width:${Math.min(100,t90/Math.max(R.totalH,sb.slaH)*100)}%"></i><em style="width:${Math.max(0,(R.totalH-t90)/Math.max(R.totalH,sb.slaH)*100)}%"></em><b style="left:${Math.min(100,sb.slaH/Math.max(R.totalH,sb.slaH)*100)}%">SLA ${hf(sb.slaH)}</b></div>
      <p class="hint">${R.oom?'worker 反复 OOM 被杀、重启，作业跑不完。':`大部分数据 ${hf(R.evenH)}处理完；${R.hotH>R.evenH*1.3?`最热的 key 只能由一个线程啃，拖到 ${hf(R.hotH)}，那段时间只剩 1–2 个 worker 在干活。`:'没有明显的拖尾。'}`}</p></div>`;
    $('sb-stats').innerHTML=stat(R.letter,'当前评级',`${R.score}/100`,R.letter)+stat(R.oom?'OOM':hf(R.totalH),'总耗时',`SLA ${hf(sb.slaH)}`,!R.oom&&R.totalH<=sb.slaH?'ok':'bad')
      +stat(R.memNeed.toFixed(1)+'G','每 worker 内存',`可用约 ${R.memCap.toFixed(1)}G`,R.oom?'bad':'ok')+stat(money(R.cost),'这次花费',`预算 ${money(sb.budget)}`,R.cost<=sb.budget?'ok':'bad')+(R.risks.length?`<p class="warn">引入的风险：${R.risks.map(esc).join('；')}</p>`:'');
    $('sb-side').innerHTML=`<h3>集群</h3>
      <label class="hint" for="sb-n">worker 数：<b>${S.n}</b></label><input type="range" id="sb-n" min="${sb.workers.min||1}" max="${sb.workers.max}" value="${S.n}" step="1">
      <label class="hint" for="sb-mc">机型</label><select id="sb-mc">${sb.machines.map(m=>`<option value="${esc(m.id)}" ${m.id===S.machine?'selected':''}>${esc(m.label)} · $${m.price}/小时</option>`).join('')}</select>
      <p class="hint" style="margin-top:10px">每个 worker 的线程数</p><div class="mchips">${sb.threads.opts.map(v=>`<button class="mc${S.threads===v?' on':''}" data-th="${v}">${v}</button>`).join('')}</div>
      <p class="hint">单线程吞吐约 ${R.p.thr} MB/s；每个线程处理任务约占 ${R.p.taskGB} GB；${R.p.sideGB?`side input ${R.p.sideGB} GB 每个 worker 一份。`:''}</p>`;
    ups();
  }
  function stat(v,k,sub,cls){return `<div class="stt ${cls==='ok'?'ok':cls==='bad'?'bad':'L'+cls}"><b>${esc(v)}</b><span>${esc(k)}</span><small>${esc(sub)}</small></div>`}
  el.addEventListener('click',e=>{
    const t=e.target.closest('button');if(!t||!el.contains(t))return;
    if(t.dataset.place)return;
    if(t.dataset.desel){sel=null;selEdge=null;return draw()}
    if(t.dataset.deledge){delEdge(t.dataset.deledge);return draw()}
    if(t.dataset.connect){connect=!connect;cfrom=null;return draw()}
    if(t.dataset.autowire){const R0=applyUps(sb,S);let k=0;for(const w of t.dataset.autowire==='*'?canonEdges(sb,R0):wantEdges(t.dataset.autowire,R0))if(!S.edges.some(e=>e[0]===w[0]&&e[1]===w[1])){S.edges.push(w);k++}toast=`按标准接法补了 ${k} 根线`;return draw()}
    if(t.dataset.unplace){unplace(t.dataset.unplace);return draw()}
    if(t.dataset.m){S.m=+t.dataset.m;return draw()}
    if(t.dataset.crash){S.crash=!S.crash;return draw()}
    if(t.dataset.sbcloud){S.cloud=t.dataset.sbcloud;return draw()}
    if(t.dataset.runit){S.m=sb.target||10;ran=true;draw();const o=$('sb-day');if(o.getBoundingClientRect().bottom>innerHeight)o.scrollIntoView({behavior:'smooth',block:'nearest'});return}
    if(t.dataset.clearchaos){S.chaos={};return draw()}
    if(t.dataset.chaos&&sel){const c=S.chaos[sel]=S.chaos[sel]||{};c[t.dataset.chaos]=!c[t.dataset.chaos];return draw()}
    if(t.dataset.th){S.threads=+t.dataset.th;return draw()}
    if(t.dataset.up){const u=sb.upgrades.find(x=>x.id===t.dataset.up);S.up[u.id]=!S.up[u.id];if(S.up[u.id])for(const x of u.excl||[])S.up[x]=false;return draw()}
    if(t.dataset.dn&&sel){const b=S.nodes[sel];const mx=(applyUps(sb,S)[sel]||b).max||b.max||1;const v=t.dataset.dn==='x2'?b.n*2:b.n+(+t.dataset.dn);b.n=Math.max(1,Math.min(mx,v));return draw()}
    if(t.id==='sb-reset'){Object.assign(S,sb.kind==='batch'?batchState(sb):flowState(sb));if(sb.kind!=='batch'){S.pos={};toast='';selEdge=null;connect=false;cfrom=null}sel=null;ran=false;return draw()}
    if(t.id==='sb-submit')return submit();
  });
  el.addEventListener('keydown',e=>{const g=e.target.closest&&e.target.closest('g.bn');if(g&&(e.key==='Enter'||e.key===' ')){e.preventDefault();sel=g.dataset.n;selEdge=null;draw()}
    const tg=e.target.tagName;if(tg==='TEXTAREA'||tg==='INPUT'||tg==='SELECT')return;
    if((e.key==='Delete'||e.key==='Backspace')&&selEdge){e.preventDefault();delEdge(selEdge);draw()}
    if(e.key==='Escape'&&(connect||selEdge)){connect=false;cfrom=null;selEdge=null;draw()}});
  el.addEventListener('input',e=>{if(e.target.id==='sb-n'){S.n=+e.target.value;draw()}});
  el.addEventListener('change',e=>{if(e.target.id==='sb-mc'){S.machine=e.target.value;draw()}});
  function summary(){
    if(sb.kind==='batch'){const R=batchEval(sb,S);return {R,text:`worker ${S.n} 个，机型 ${R.mc.label}，每 worker ${S.threads} 线程；启用的改动：${(sb.upgrades||[]).filter(u=>S.up[u.id]).map(u=>u.label).join('、')||'无'}。模拟结果：${R.oom?'OOM，作业失败':`总耗时 ${hf(R.totalH)}（SLA ${hf(sb.slaH)}），主体 ${hf(R.evenH)}，热点拖尾 ${hf(R.hotH)}`}，每 worker 内存需要 ${R.memNeed.toFixed(1)}G/可用 ${R.memCap.toFixed(1)}G，花费 ${money(R.cost)}（预算 ${money(sb.budget)}），评级 ${R.letter}（${R.score}/100）。`}}
    const R=flowEval(sb,S);return {R,text:`实例数：${Object.values(R.nodes).filter(n=>n.on&&n.type!=='client'&&n.cap).map(n=>n.label+'×'+n.n).join('，')}；启用的改动：${(sb.upgrades||[]).filter(u=>S.up[u.id]).map(u=>u.label).join('、')||'无'}。模拟结果：最多撑到 ×${R.best}（目标 ×${R.target}），月成本 ${money(R.cost)}（预算 ${money(sb.budget)}），单点故障：${R.spof.map(id=>R.nodes[id].label).join('、')||'无'}，目标流量下 p99 ${ms(flowMetrics(sb,R.nodes,R.target,{},S.edges).p99)}、错误率 ${pct(flowMetrics(sb,R.nodes,R.target,{},S.edges).errRate)}，连线：${R.broken.length?'有请求走不到终点（'+R.broken.map(b=>b.label).join('、')+'）':'所有请求都能走到终点'}${R.idle.length?'，没接进流量的组件：'+R.idle.map(id=>R.nodes[id].label).join('、'):''}，评级 ${R.letter}（${R.score}/100）。`};
  }
  async function submit(){
    const why=$('sb-why').value.trim();const {R,text}=summary();const out=$('sb-out');
    const simOk=R.score>=70;
    if(why.length<20){out.innerHTML=`<p class="warn">先写下你改了什么、为什么——只有模拟变绿不算过。</p>`;return}
    const btn=$('sb-submit');btn.disabled=true;btn.innerHTML='<span class="spin"></span> 面试官在看…';
    let g=null;
    const prompt=`你是严格的系统设计面试官。候选人在一个容量沙盘里修改了设计，并写了理由。判断他的理由是否站得住：必须用数字推理，说清每处改动解决了什么瓶颈、代价是什么。只有改对了但说不出为什么，不能通过；理由与模拟结果矛盾也不能通过。

【场景】${sb.title}：${sb.brief}
【已知】${(sb.facts||[]).join('；')}
【参考解法】${sb.rubric.answer}
【必须说到的理由】${sb.rubric.must.map((m,i)=>`\n${i+1}. ${m}`).join('')}
【常见错误】${(sb.rubric.traps||[]).join('；')||'无'}
【他最终的配置和模拟结果】${text}
【他写的理由】
"""${why.slice(0,3000)}"""

只输出 JSON：{"verdict":"pass|partial|fail","hit":["说到了的必须理由，短"],"missed":["漏掉的，短"],"wrong":["错误或与数字不符的地方，短"],"feedback":"面试官口吻的中文点评 2-3 句","nudge":"不是 pass 时的一句追问，不直接给答案；pass 时为空"}`;
    try{g=hooks.grade?await hooks.grade(prompt):null}catch(e){g=null}
    btn.disabled=false;btn.textContent='再交一次';
    const T={pass:'理由站住了',partial:'理由差一点',fail:'理由没站住'};
    if(!g){
      out.innerHTML=`<div class="verdict partial selfck"><h3>评级 ${R.letter} · 自己对照理由</h3><p class="hint">连不上 Claude，照实勾选你写到的理由。评级 B 以上且全部勾上才算过。</p>${sb.rubric.must.map((m,i)=>`<label><input type="checkbox" class="sbck"> <span>${esc(m)}</span></label>`).join('')}<details class="ref" open><summary>参考解法</summary><p>${esc(sb.rubric.answer)}</p></details><div class="acts"><button class="go" id="sb-self">确认</button></div></div>`;
      el.querySelector('#sb-self').onclick=()=>{const all=[...el.querySelectorAll('.sbck')].every(c=>c.checked);finish(all&&simOk,{verdict:all?'pass':'partial',feedback:all?'自评通过。':'还有理由没写到。',hit:[],missed:[],wrong:[],nudge:''},R)};
      return;
    }
    const pass=g.verdict==='pass'&&simOk;
    out.innerHTML=`<div class="verdict ${pass?'pass':g.verdict==='fail'?'fail':'partial'}"><h3>评级 ${R.letter} · ${T[g.verdict]||'—'}</h3>
      ${!simOk?`<p class="warn">模拟评级要到 B（70 分）以上才算过，现在是 ${R.score}。</p>`:''}
      <p>${esc(g.feedback)}</p><ul class="pts">${(g.hit||[]).map(x=>`<li class="h">${esc(x)}</li>`).join('')}${(g.missed||[]).map(x=>`<li class="m">${esc(x)}</li>`).join('')}${(g.wrong||[]).map(x=>`<li class="w">${esc(x)}</li>`).join('')}</ul>
      ${!pass&&g.nudge?`<div class="nudge"><b>面试官追问：</b>${esc(g.nudge)}</div>`:''}
      ${pass?`<details class="ref"><summary>参考解法</summary><p>${esc(sb.rubric.answer)}</p></details>`:''}</div>`;
    finish(pass,g,R);
  }
  function finish(pass,g,R){hooks.done&&hooks.done({pass,letter:R.letter,score:R.score,why:$('sb-why').value})}
  draw();
}
window.Sandbox={render,flowEval,batchEval,flowState,batchState,flowMetrics,canonEdges,applyUps};
})();
