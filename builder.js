/* 搭建模式：画布上从「用户」出发，拖组件、自己连线；左边调流量 / 压测 / 组件配置；
   底部状态条实时显示倍数、成功率、p99、月成本；「评我的设计」给 S–F、崩溃点和按优先级的修法。
   window.Builder.render(el, lvl, hooks)；lvl.free=true 是自由搭建（流量由滑杆决定）。
   hooks = {saved, draft, grade(prompt)->Promise<json>|null, persist(S,draft), done(result), rename(name)} */
(function(){
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>{if(!isFinite(n))return '∞';const a=Math.abs(n);if(a>=1e9)return (n/1e9).toFixed(a>=1e10?0:1)+'B';if(a>=1e6)return (n/1e6).toFixed(a>=1e7?0:1)+'M';if(a>=1e3)return (n/1e3).toFixed(a>=1e4?0:1)+'K';return a>=10?Math.round(n)+'':(+n.toFixed(1))+''};
const money=n=>'$'+fmt(n);
const mx=v=>v>=1000&&Number.isInteger(v)?v.toLocaleString('en-US'):fmt(v);
const ms=v=>v>=1000?(v/1000).toFixed(v>=1e4?0:1)+'s':Math.round(v)+'ms';
const pct=v=>v<=0?'0%':v<0.001?'<0.1%':(v*100).toFixed(v<0.1?1:0)+'%';
const STEPS=[1,1.2,1.5,2,3,5,7,10,15,20,30,50,70,100,150,200,300,500,700,1000];
const LETTER=s=>s>=95?'S':s>=85?'A':s>=70?'B':s>=55?'C':s>=40?'D':'F';
const LNAME={S:'久经考验',A:'经得起考验',B:'基本靠谱',C:'勉强能跑',D:'地基不稳',F:'一碰就倒'};
const clone=o=>JSON.parse(JSON.stringify(o));
const NW=176,NH=66;

/* ---------- 组件目录 ---------- */
const CAT={
  client:{nm:'用户',label:'用户',sh:'U',c:'#7dd3fc',fixed:true},
  lb:{nm:'均衡',label:'负载均衡',sh:'LB',c:'#a5b4fc',cap:1e6,cost:200,lat:1,managed:true,desc:'把请求平均分给后面的多台服务器。托管服务，自带高可用，不用加台数。'},
  gw:{nm:'网关',label:'API 网关',sh:'GW',c:'#c4b5fd',cap:2e5,cost:350,lat:3,managed:true,desc:'统一入口：鉴权、路由、协议转换。托管服务，单个网关约 20 万/秒。'},
  rl:{nm:'限流',label:'限流器',sh:'RL',c:'#fca5a5',cap:1e6,cost:150,lat:1,managed:true,desc:'按 IP / 用户限速：机器人刷量在这里被挡掉，正常用户放行。'},
  cdn:{nm:'CDN',label:'CDN',sh:'CDN',c:'#fb923c',cap:1e8,cost:1500,lat:4,managed:true,desc:'放在最前面：图片/视频这类静态内容在边缘节点命中直接返回，动态请求原样转发给后面。'},
  api:{nm:'服务',label:'应用服务',sh:'API',c:'#5ee0a0',cap:2000,cost:300,lat:15,min:1,max:80,desc:'无状态，可以水平扩容。单台约 2,000 请求/秒。'},
  worker:{nm:'Worker',label:'Worker',sh:'WK',c:'#86efac',cap:2000,cost:250,lat:5,min:1,max:80,desc:'从队列里取消息写到存储。'},
  cache:{nm:'缓存',label:'Redis 缓存',sh:'R',c:'#ff8fa3',cap:80000,cost:400,lat:1,min:1,max:10,hit:0.9,desc:'旁路缓存：读请求先查它，命中直接返回，没命中再走旁边的数据库。只接读，不转发写。'},
  db:{nm:'SQL',label:'SQL 数据库',sh:'SQL',c:'#f7e463',capR:5000,capW:1000,cost:800,repCost:500,lat:6,maxShards:16,maxRep:5,desc:'有事务。读靠只读副本扩，写只能靠分片扩；单主没有备用就是单点。'},
  nosql:{nm:'宽列库',label:'Cassandra',sh:'C*',c:'#e2c044',cap:10000,cost:600,lat:4,min:3,max:40,desc:'宽列库：按节点线性扩容，写入能力强；没有跨行事务。最少 3 个节点。'},
  queue:{nm:'队列',label:'Kafka 队列',sh:'MQ',c:'#fdba74',cap:100000,cost:300,lat:2,min:1,max:10,desc:'只接「可以异步」的写：先收下、立刻回 ack，后面的 Worker 按平均速率慢慢消费，把尖峰削平。'},
  blob:{nm:'S3',label:'对象存储 S3',sh:'S3',c:'#4fc1c6',cap:50000,cost:100,lat:30,managed:true,desc:'存图片、视频、大文件。托管服务；客户端可以拿预签名 URL 直接上传/下载，不经过你的服务器。'},
  fs:{nm:'共享盘',label:'共享文件系统',sh:'NFS',c:'#67e8f9',cap:20000,cost:300,lat:8,managed:true,desc:'EFS / Filestore：很多台机器同时挂载的同一个 NFS 目录。适合「多台服务器要读写同一批文件」（模型权重、编译产物、老应用写死的上传目录）。拿来存用户上传很贵（EFS 每 GB 每月 $0.30，是 S3 的 13 倍），而且 CDN 不能直接从它回源。'},
  search:{nm:'搜索',label:'Elasticsearch',sh:'ES',c:'#8f9bff',cap:3000,cost:700,lat:20,min:1,max:20,desc:'倒排索引，全文搜索一个节点约 3,000 次/秒。'},
};
/* ---------- 具体云服务：机型 / 系统和文件系统 / 单价（2025 年公开挂牌价，按需，AWS us-east-1、GCP us-central1，不含折扣；量级参考，实际以官网计算器为准） ---------- */
const HRS=730,SEC=HRS*3600;
const CLOUD={
 aws:{name:'AWS',region:'us-east-1',
  api:{svc:'EC2',spec:'c6i.xlarge · 4 vCPU / 8 GiB',os:'Amazon Linux 2023 · 根盘 EBS gp3 50 GB（xfs）',unit:0.17*HRS+50*0.08,how:'$0.17/小时 + 根盘 50 GB × $0.08'},
  worker:{svc:'EC2',spec:'c6i.xlarge · 4 vCPU / 8 GiB',os:'Amazon Linux 2023 · 根盘 EBS gp3 50 GB（xfs）',unit:0.17*HRS+50*0.08,how:'$0.17/小时 + 根盘 50 GB × $0.08'},
  cache:{svc:'ElastiCache for Redis',spec:'cache.r7g.large · 2 vCPU / 13 GiB',os:'托管：不用管系统盘',unit:0.219*HRS,how:'$0.219/小时/节点'},
  db:{svc:'RDS for PostgreSQL',spec:'db.r6g.xlarge · 4 vCPU / 32 GiB · 存储 gp3 500 GB',os:'托管：存储是 EBS gp3（不用自己选文件系统）',unit:0.449*HRS+500*0.115,how:'实例 $0.449/小时 + 存储 500 GB × $0.115；副本同价；Multi-AZ 备用再加一份',ha:'Multi-AZ'},
  nosql:{svc:'Apache Cassandra（自建）',spec:'EC2 i4i.xlarge · 4 vCPU / 32 GiB · 本地 NVMe 937 GB',os:'Ubuntu 22.04 · 数据盘本地 NVMe（xfs，noatime）',unit:0.343*HRS,how:'$0.343/小时，数据在实例自带的 NVMe 上（实例停了数据就没了，靠 3 副本）'},
  queue:{svc:'Amazon MSK（Kafka）',spec:'kafka.m5.large · 2 vCPU / 8 GiB · 存储 1 TB',os:'托管：broker 存储是 EBS（Kafka 日志目录官方推荐 xfs）',unit:0.21*HRS+1000*0.10,how:'broker $0.21/小时 + 存储 1 TB × $0.10'},
  search:{svc:'Amazon OpenSearch Service',spec:'r6g.large.search · 2 vCPU / 16 GiB · gp3 200 GB',os:'托管：数据盘 EBS gp3',unit:0.167*HRS+200*0.122,how:'$0.167/小时 + 存储 200 GB × $0.122'},
  lb:{svc:'ALB（Application Load Balancer）',spec:'按小时 + LCU',unit:0.0225*HRS,how:'$0.0225/小时 + 处理流量约 $0.008/GB（1 LCU ≈ 每小时 1 GB）'},
  gw:{svc:'Amazon API Gateway（HTTP API）',spec:'按请求',unit:0,how:'$1.00/百万请求'},
  rl:{svc:'AWS WAF（限流规则）',spec:'1 个 Web ACL + 2 条规则',unit:5+2,how:'$5/ACL + $1/规则 + $0.60/百万请求'},
  cdn:{svc:'CloudFront',spec:'按出流量 + 请求',unit:0,how:'北美出流量 $0.085/GB 起、量大降到 $0.02；HTTPS 请求 $0.01/万次；从 S3 回源免费'},
  blob:{svc:'S3 Standard',spec:'按存储 + 请求',unit:0,how:'存储 $0.023/GB·月；PUT $0.005/千次；GET $0.0004/千次'},
  fs:{svc:'Amazon EFS',spec:'Standard · Elastic 吞吐 · NFS v4.1',os:'每台 EC2 上 mount -t nfs4 挂成一个目录（比如 /mnt/shared）',unit:0,how:'存储 $0.30/GB·月；读 $0.03/GB、写 $0.06/GB'},
  egress:[[10240,0.09],[40960,0.085],[102400,0.07],[1e12,0.05]],cdnTier:[[10240,0.085],[40960,0.08],[102400,0.06],[358400,0.04],[536576,0.03],[4194304,0.025],[1e12,0.02]],
  cdnReq:1.0,lbGB:0.008,gwReq:1.0,rlReq:0.6,blobGB:0.023,put:0.005,get:0.0004},
 gcp:{name:'GCP',region:'us-central1',
  api:{svc:'Compute Engine',spec:'n2-standard-4 · 4 vCPU / 16 GB',os:'Debian 12 · 启动盘 pd-balanced 50 GB（ext4）',unit:0.1942*HRS+50*0.10,how:'$0.1942/小时 + 启动盘 50 GB × $0.10'},
  worker:{svc:'Compute Engine',spec:'n2-standard-4 · 4 vCPU / 16 GB',os:'Debian 12 · 启动盘 pd-balanced 50 GB（ext4）',unit:0.1942*HRS+50*0.10,how:'$0.1942/小时 + 启动盘 50 GB × $0.10'},
  cache:{svc:'Memorystore for Redis',spec:'Standard 层 13 GB（主备）',os:'托管：不用管系统盘',unit:13*0.046*HRS,how:'约 $0.046/GB·小时 × 13 GB（Standard 层带副本；估算）'},
  db:{svc:'Cloud SQL for PostgreSQL',spec:'4 vCPU / 32 GB · SSD 500 GB',os:'托管：存储是持久盘 SSD',unit:(4*0.0413+32*0.007)*HRS+500*0.17,how:'vCPU $0.0413 + 内存 $0.007/GB·小时，SSD 500 GB × $0.17；HA 备用再加一份',ha:'HA（区域高可用）'},
  nosql:{svc:'Cloud Bigtable',spec:'SSD 节点 · 存储 500 GB',os:'托管：不用管磁盘',unit:0.65*HRS+500*0.17,how:'$0.65/节点·小时 + SSD 存储 500 GB × $0.17'},
  queue:{svc:'Apache Kafka（自建 · GCE）',spec:'n2-standard-4 · pd-ssd 1 TB',os:'Debian 12 · 日志盘 pd-ssd（xfs，noatime）',unit:0.1942*HRS+1000*0.17,how:'$0.1942/小时 + pd-ssd 1 TB × $0.17（也可以换 Pub/Sub，按吞吐 $40/TiB）'},
  search:{svc:'Elasticsearch（自建 · GCE）',spec:'n2-highmem-4 · 4 vCPU / 32 GB · pd-ssd 200 GB',os:'Debian 12 · 数据盘 pd-ssd（ext4）',unit:0.262*HRS+200*0.17,how:'$0.262/小时 + pd-ssd 200 GB × $0.17'},
  lb:{svc:'Cloud Load Balancing',spec:'外部应用负载均衡',unit:0.025*HRS,how:'转发规则 $0.025/小时 + 处理流量 $0.008/GB'},
  gw:{svc:'API Gateway',spec:'按请求',unit:0,how:'$3.00/百万请求'},
  rl:{svc:'Cloud Armor（限流规则）',spec:'1 个策略 + 2 条规则',unit:5+2,how:'$5/策略 + $1/规则 + $0.75/百万请求'},
  cdn:{svc:'Cloud CDN',spec:'按出流量 + 查找',unit:0,how:'北美出流量 $0.08/GB 起、量大降到 $0.02；缓存查找 $0.0075/万次'},
  blob:{svc:'Cloud Storage（Standard）',spec:'按存储 + 操作',unit:0,how:'存储 $0.020/GB·月；A 类操作（写）$0.005/千次；B 类（读）$0.0004/千次'},
  fs:{svc:'Filestore',spec:'Basic HDD · NFS v3 · 最少开 1 TiB',os:'每台 VM 上 mount -t nfs 挂成一个目录',unit:0,how:'约 $0.20/GiB·月，按开通容量收（最少 1 TiB ≈ $205/月），不管用没用满'},
  egress:[[1024,0.12],[9216,0.11],[1e12,0.08]],cdnTier:[[10240,0.08],[143360,0.055],[358400,0.03],[1e12,0.02]],
  cdnReq:0.75,lbGB:0.008,gwReq:3.0,rlReq:0.75,blobGB:0.020,put:0.005,get:0.0004}};
/* 每类请求的平均大小（估算假设） */
const SHORT={aws:{api:'EC2 c6i.xlarge',worker:'EC2 c6i.xlarge',cache:'ElastiCache r7g.large',db:'RDS r6g.xlarge',nosql:'Cassandra · i4i.xlarge',queue:'MSK m5.large',search:'OpenSearch r6g.large',lb:'ALB',cdn:'CloudFront',blob:'S3',rl:'WAF',gw:'API Gateway',fs:'EFS'},
 gcp:{api:'GCE n2-standard-4',worker:'GCE n2-standard-4',cache:'Memorystore 13 GB',db:'Cloud SQL 4C/32G',nosql:'Bigtable 节点',queue:'Kafka · GCE',search:'ES · n2-highmem-4',lb:'Cloud LB',cdn:'Cloud CDN',blob:'Cloud Storage',rl:'Cloud Armor',gw:'API Gateway',fs:'Filestore'}};
function billHtml(b,cl){const C=CLOUD[cl];
  return `<h4 style="margin:12px 0 4px">账单明细 · ${C.name}（${C.region}，按需挂牌价）</h4><table class="bd-bill"><thead><tr><th>服务</th><th>配置 / 用量</th><th>每月</th></tr></thead><tbody>
   ${b.m.map(([a,c,v])=>`<tr><td>${esc(a)}</td><td>${esc(c)}</td><td>${v?money(v):'按用量 ↓'}</td></tr>`).join('')}
   <tr class="sub"><td colspan="2">机器小计（按台数全月算）</td><td>${money(b.machine)}</td></tr>
   ${b.u.map(([a,c,v])=>`<tr><td>${esc(a)}</td><td>${esc(c)}</td><td>${money(v)}</td></tr>`).join('')}
   <tr class="sub"><td colspan="2">用量小计（按平常日 ×1 流量算一个月）</td><td>${money(b.usage)}</td></tr>
   <tr class="tot"><td colspan="2">合计</td><td>${money(b.total)}/月</td></tr></tbody></table>
   <p class="hint">假设：读响应 10 KB、写 2 KB、图片视频 500 KB、上传 2 MB。对象存储 / 共享盘按保留 12 个月算，约 20% 的读是 30 天前的旧文件。没算预留实例 / 承诺折扣（一般能省 30–60%）、跨可用区流量和监控日志。价格是 2025 年公开价目表的量级，实际以官网计算器为准。</p>`}
const GLK=h=>window.Gloss&&window.Gloss.link?window.Gloss.link(h):h;
const BYTES={read:10e3,write:2e3,media:500e3,upload:2e6,search:20e3,job:1e3};
const size=gb=>gb>=1048576?(gb/1048576).toFixed(1)+' PB':gb>=1024?fmt(gb/1024)+' TB':fmt(gb)+' GB';
const tiered=(gb,tiers)=>{let c=0,left=gb;for(const [w,p] of tiers){const x=Math.min(left,w);c+=x*p;left-=x;if(left<=0)break}return c};
/* 用量费：按 ×1（平常日）流量算一个月 */
function usageCost(L,S,cl,R){
  const C=CLOUD[cl];const LR=id=>R?(R.load.loadR[id]||0):0,LW=id=>R?(R.load.loadW[id]||0):0;const G=graph(S);const has=t=>S.nodes.some(n=>n.type===t);
  const rate=k=>L.classes.filter(c=>!c.bot&&c.kind===k&&!c.async).reduce((a,c)=>a+c.rate,0);
  const r=rate('read'),w=rate('write'),me=rate('media'),q=rate('search'),up=rate('upload');
  const jobs=L.classes.filter(c=>c.async).reduce((a,c)=>a+c.rate,0);
  const GB=x=>x*SEC/1e9;const rows=[];
  const dynOut=GB(r*BYTES.read+q*BYTES.search+(w+jobs)*1e3),dynIn=GB((w)*BYTES.write+jobs*BYTES.job);
  const mediaOut=GB(me*BYTES.media);
  const viaCDN=has('cdn');
  if(viaCDN){const gb=dynOut+mediaOut;rows.push([C.cdn.svc+' 出流量',`${size(gb)}/月（动态响应 + 图片视频）`,tiered(gb,C.cdnTier)]);
    const req=(r+q+w+me+up+jobs)*SEC/1e6;rows.push([C.cdn.svc+' 请求',`${fmt(req)} 百万次/月`,req*C.cdnReq])}
  else{const gb=dynOut+mediaOut;if(gb>0)rows.push(['公网出流量',`${size(gb)}/月`,tiered(gb,C.egress)])}
  if(has('lb')){const gb=dynOut+dynIn;rows.push([C.lb.svc+' 处理流量',`${size(gb)}/月`,gb*C.lbGB])}
  if(has('gw')){const m=(r+q+w+jobs)*SEC/1e6;rows.push([C.gw.svc+' 请求',`${fmt(m)} 百万次/月`,m*C.gwReq])}
  if(has('rl')){const m=(r+q+w+jobs+(viaCDN?0:me+up))*SEC/1e6;rows.push([C.rl.svc+' 请求',`${fmt(m)} 百万次/月`,m*C.rlReq])}
  const blobs=S.nodes.filter(n=>n.type==='blob'),fss=S.nodes.filter(n=>n.type==='fs');
  if(blobs.length){
    const upW=R?blobs.reduce((a,n)=>a+LW(n.id),0):up,gR=R?blobs.reduce((a,n)=>a+LR(n.id),0):(viaCDN?me*0.05:me);
    const mon=GB(upW*BYTES.upload),sc=SC[cl].find(x=>x[0]===blobs[0].sc)||SC[cl][0],P=sc[3],nm=cl==='aws'?'S3':'Cloud Storage';
    if(mon>0){const st=P.it?mon*(C.blobGB+2*0.0125+9*0.004)+upW*SEC*12/1e3*0.0025:mon*(C.blobGB+11*P.cold);
      rows.push([`${nm} 存储 · ${sc[1].replace(/^S3 /,'')}`,`保留 12 个月累计 ${size(mon*12)}（每月新增 ${size(mon)}，上传按 2 MB/个）`,st])}
    const puts=upW*SEC,gets=gR*SEC,cold=gets*COLD_READ;
    if(puts+gets>0)rows.push([nm+' 请求',`写 ${fmt(puts/1e6)} 百万次 · 读 ${fmt(gets/1e6)} 百万次`,puts/1e3*C.put+(gets-cold)/1e3*C.get+cold/1e3*P.get]);
    if(P.ret&&gR>0){const g=GB(gR*COLD_READ*BYTES.media);rows.push([`${sc[1].replace('生命周期 → ','')} 取回费`,`约 ${Math.round(COLD_READ*100)}% 的读是 30 天前的旧文件：${size(g)}/月 × $${P.ret}/GB`,g*P.ret])}
  }
  if(fss.length){const w=R?fss.reduce((a,n)=>a+LW(n.id),0):0,r=R?fss.reduce((a,n)=>a+LR(n.id),0):0;const mon=GB(w*BYTES.upload),tot=mon*12,rd=GB(r*BYTES.media);
    if(cl==='aws'){rows.push(['Amazon EFS 存储',`Standard 层，保留 12 个月累计 ${size(tot)} × $0.30/GB`,tot*0.30,'svc']);if(rd+mon>0)rows.push(['Amazon EFS 读写流量',`读 ${size(rd)} × $0.03 + 写 ${size(mon)} × $0.06（Elastic 吞吐）`,rd*0.03+mon*0.06,'svc'])}
    else{const cap=Math.max(1024,tot);rows.push(['Filestore 开通容量',`Basic HDD ${size(cap)} × $0.20（最少 1 TiB，按开通量收，不管用没用满）`,cap*0.20,'svc'])}}
  for(const n of S.nodes){if(n.type==='client')continue;const s=specN(L,n);if(!s.usage)continue;const r=LR(n.id),w=LW(n.id);
    if(s.usage==='ddb'){const wru=w*SEC*2/1e6,rru=r*SEC*1.5/1e6;rows.push(['DynamoDB 写',`${fmt(wru)} 百万 WRU/月（每次写 2 KB = 2 WRU）× $0.625`,wru*0.625,'svc']);rows.push(['DynamoDB 读',`${fmt(rru)} 百万 RRU/月（10 KB 最终一致读 = 1.5 RRU）× $0.125`,rru*0.125,'svc']);rows.push(['DynamoDB 存储','按 500 GB 估 × $0.25',125,'svc'])}
    if(s.usage==='sqs'){const m=(r+w)*SEC/1e6;rows.push(['SQS 请求',`${fmt(m)} 百万条消息 × 3 次请求（发 / 收 / 删）× $0.40`,m*3*0.40,'svc'])}
    if(s.usage==='pubsub'){const tib=(r+w)*SEC*Math.max(1e3,BYTES.write)/1.0995e12;rows.push(['Pub/Sub 吞吐',`${tib.toFixed(2)} TiB/月 × 2（发布 + 订阅各计一次）× $40`,tib*2*40,'svc'])}}
  return {rows,total:rows.reduce((a,x)=>a+x[2],0)};
}
/* 机器费明细：每个组件一行 */
function machineRows(L,S,cl){
  const C=CLOUD[cl];const rows=[];
  for(const n of S.nodes){if(n.type==='client')continue;const c=C[n.type];if(!c)continue;const s=specN(L,n);const nm=s.svcName||c.svc;const sp=s.itName?`${s.itName} · ${s.itSpec}`:c.spec;
    if(s.usage){rows.push([nm,'按用量计费',0,1]);continue}
    if(n.type==='blob'){const sc=SC[cl].find(x=>x[0]===n.sc)||SC[cl][0];rows.push([`${cl==='aws'?'S3':'Cloud Storage'} · ${sc[1].replace(/^S3 /,'')}`,'按存储 + 请求',0,1]);continue}
    if(n.type==='db'){const sh=n.shards||1,rp=n.rep||0;const sb=n.ha&&!haEff({...n,ha:false},s);const k=sh*(1+rp+(sb?1:0));
      rows.push([nm,s.spanner?`${sh} 个节点（每节点含 500 GB 存储）· 自带多副本高可用`:`${sp} · ${sh} 片${rp?` × (1 主 + ${rp} 副本${s.haWithRep?'，副本兼做备用':''})`:''}${sb?` + ${c.ha}`:''}`,k*s.cost,k])}
    else if(s.managed)rows.push([nm,c.spec,s.cost||0,1]);
    else rows.push([nm,`${sp} × ${n.n||1}`,(n.n||1)*s.cost,n.n||1])}
  return rows;
}
function cloudBill(L,S,cl,R){const m=machineRows(L,S,cl),u=usageCost(L,S,cl,R);const mt=m.reduce((a,x)=>a+x[2],0);return {m,u:u.rows,machine:mt,usage:u.total,total:mt+u.total}}
const MENU=[['入口',['lb','gw','rl','cdn']],['计算',['api','worker']],['数据',['db','nosql','cache','blob','fs','search']],['消息',['queue']]];
const FREE_STRIP=['lb','api','cache','db','cdn','queue','worker','blob'];
const FREE_SPEC={api:{max:6000},cache:{max:200},worker:{max:2000},search:{max:300},nosql:{max:600},db:{maxShards:64}};
const FWD=new Set(['lb','api','worker','cdn','gw','rl']);
const STORE=new Set(['db','nosql','blob','fs','search']);
const DEFSINK={read:['db','nosql'],write:['db','nosql'],media:['blob','fs'],upload:['blob','fs'],search:['search','db']};
const PRESETS=[['小项目',50,5],['创业公司',2000,200],['成长期',20000,2000],['大厂',200000,20000],['地球级',2000000,200000]];
const SCEN=[[100,'春晚级'],[50,'上热搜'],[10,'爆款'],[3,'大促'],[1.5,'高峰'],[0,'平常日']];
const scen=m=>SCEN.find(([k])=>m>=k)[1];

function spec(lvl,t){return {...CAT[t],...((lvl.spec||{})[t]||{})}}
/* ---------- 每个组件可以换具体服务（变体）和机型 ----------
   机型：[名字, 配置, 相对默认机型的容量倍数, 每小时价]；默认机型的盘 / 存储费照 CLOUD 里的 unit 另算。 */
const IT={
 aws:{api:[['c6i.large','2 vCPU / 4 GiB',0.5,0.085],['c6i.xlarge','4 vCPU / 8 GiB',1,0.17],['c6i.2xlarge','8 vCPU / 16 GiB',2,0.34],['c7g.xlarge','Graviton3（Arm）· 4 vCPU / 8 GiB',1.1,0.145],['m6i.xlarge','4 vCPU / 16 GiB（内存多一倍）',1,0.192]],
  cache:[['cache.r7g.large','2 vCPU / 13 GiB',1,0.219],['cache.r7g.xlarge','4 vCPU / 26 GiB',1.6,0.437],['cache.r7g.2xlarge','8 vCPU / 52 GiB',2.5,0.873]],
  db:[['db.r6g.large','2 vCPU / 16 GiB',0.5,0.225],['db.r6g.xlarge','4 vCPU / 32 GiB',1,0.449],['db.r6g.2xlarge','8 vCPU / 64 GiB',2,0.899],['db.r6g.4xlarge','16 vCPU / 128 GiB',4,1.798]],
  search:[['r6g.large.search','2 vCPU / 16 GiB',1,0.167],['r6g.xlarge.search','4 vCPU / 32 GiB',2,0.335],['r6g.2xlarge.search','8 vCPU / 64 GiB',4,0.669]],
  nosql:[['i4i.xlarge','4 vCPU / 32 GiB · NVMe 937 GB',1,0.343],['i4i.2xlarge','8 vCPU / 64 GiB · NVMe 1.9 TB',2,0.686]],
  queue:[['kafka.m5.large','2 vCPU / 8 GiB',1,0.21],['kafka.m5.xlarge','4 vCPU / 16 GiB',2,0.42]]},
 gcp:{api:[['n2-standard-2','2 vCPU / 8 GB',0.5,0.0971],['n2-standard-4','4 vCPU / 16 GB',1,0.1942],['n2-standard-8','8 vCPU / 32 GB',2,0.3884],['c3-standard-4','4 vCPU / 16 GB（新一代，单核更快）',1.15,0.2087],['t2a-standard-4','Arm · 4 vCPU / 16 GB',1,0.154]],
  cache:[['13 GB','Standard 层（主备）',1,13*0.046],['26 GB','Standard 层（主备）',1.6,26*0.046],['52 GB','Standard 层（主备）',2.5,52*0.046]],
  db:[['2 vCPU / 8 GB','Cloud SQL 企业版',0.5,2*0.0413+8*0.007],['4 vCPU / 32 GB','Cloud SQL 企业版',1,4*0.0413+32*0.007],['8 vCPU / 64 GB','Cloud SQL 企业版',2,8*0.0413+64*0.007],['16 vCPU / 128 GB','Cloud SQL 企业版',4,16*0.0413+128*0.007]],
  search:[['n2-highmem-4','4 vCPU / 32 GB',1,0.262],['n2-highmem-8','8 vCPU / 64 GB',2,0.524],['n2-highmem-16','16 vCPU / 128 GB',4,1.048]],
  queue:[['n2-standard-4','4 vCPU / 16 GB',1,0.1942],['n2-standard-8','8 vCPU / 32 GB',2,0.3884]]}};
/* 变体：[id, 服务名, 覆盖项]。usage = 按用量计费（机器费 0，账单里单列）。 */
const VARS={
 aws:{db:[['rds','RDS for PostgreSQL',{}],
          ['aurora','Aurora PostgreSQL',{priceX:1.155,store:500*0.10,maxRep:15,haWithRep:true,svcDesc:'存储和计算分开：数据在跨 3 个可用区的共享存储里，最多 15 个只读副本，副本同时当备用（有副本就不用另开主备）。实例价比 RDS 贵约 15%，存储 $0.10/GB·月 + I/O 另算。'}]],
      nosql:[['cass','Cassandra（自建 EC2）',{}],
          ['ddb','DynamoDB（按需）',{managed:true,usage:'ddb',cap:4e6,cost:0,lat:5,svcDesc:'全托管 KV / 宽列：不用管机器，按读写次数收钱（写 $0.625/百万 WRU、读 $0.125/百万 RRU，存储 $0.25/GB·月）。流量低或忽高忽低时便宜，持续高写入时比自建 Cassandra 贵好几倍。单个分区每秒最多 1,000 次写，热 key 要自己打散。'}]],
      queue:[['msk','MSK（Kafka）',{}],
          ['sqs','SQS（标准队列）',{managed:true,usage:'sqs',cap:1e6,cost:0,lat:10,svcDesc:'全托管队列：不用管 broker，按请求收钱（$0.40/百万次，一条消息发 + 收 + 删约 3 次请求）。没有分区和回放；要多个消费方各读一遍、或者按顺序重放，还是得用 Kafka。'}]]},
 gcp:{db:[['sql','Cloud SQL for PostgreSQL',{}],
          ['spanner','Spanner',{spanner:true,specTxt:'按节点计费 · 1 节点 = 1,000 处理单元 · 每节点按 500 GB 存储估',capR:10000,capW:2000,cost:Math.round(0.9*HRS+500*0.30),repCost:0,maxRep:0,maxShards:200,haBuiltIn:true,noIt:true,svcDesc:'全球分布式 SQL：按节点扩（这里的「分片」就是节点数），读写都能水平扩，有跨行事务，自带多副本高可用。1 节点约 $0.90/小时 + 存储 $0.30/GB·月，单节点比 Cloud SQL 贵，但写多到要手工分片时更省心。'}]],
      nosql:[['bt','Bigtable',{}]],
      queue:[['kafka','Kafka（自建 · GCE）',{}],
          ['pubsub','Pub/Sub',{managed:true,usage:'pubsub',cap:1e6,cost:0,lat:20,svcDesc:'全托管消息：不用管 broker，按吞吐量收钱（$40/TiB，每条至少按 1 KB 算）。自动扩容、可以多订阅；要严格分区顺序得开 ordering key。'}]]}};
/* 对象存储的存储类别：按保留 12 个月算稳态（1 个月热 + 11 个月按这个类别）。cold = 冷数据单价，ret = 取回费 $/GB，get = 冷数据读请求 $/千次。 */
const SC={
 aws:[['std','S3 Standard','全部 12 个月都放 Standard',{cold:0.023,ret:0,get:0.0004}],
      ['it','Intelligent-Tiering','S3 按访问频率自动挪层：1 个月常用层、2 个月不常用层、9 个月即时归档层；每千个对象每月 $0.0025 监控费',{it:true,ret:0,get:0.0004}],
      ['ia','生命周期 → Standard-IA','30 天后转 Standard-IA（$0.0125/GB·月），读旧文件要付取回费 $0.01/GB',{cold:0.0125,ret:0.01,get:0.001}],
      ['gir','生命周期 → Glacier Instant Retrieval','30 天后转 Glacier 即时取回（$0.004/GB·月），毫秒级能读，但取回费 $0.03/GB、最短存 90 天',{cold:0.004,ret:0.03,get:0.01}]],
 gcp:[['std','Standard','全部 12 个月都放 Standard',{cold:0.020,ret:0,get:0.0004}],
      ['nl','生命周期 → Nearline','30 天后转 Nearline（$0.010/GB·月），取回 $0.01/GB，最短存 30 天',{cold:0.010,ret:0.01,get:0.001}],
      ['cl','生命周期 → Coldline','30 天后转 Coldline（$0.004/GB·月），取回 $0.02/GB，最短存 90 天',{cold:0.004,ret:0.02,get:0.005}],
      ['ar','生命周期 → Archive','30 天后转 Archive（$0.0012/GB·月），取回 $0.05/GB，最短存 365 天',{cold:0.0012,ret:0.05,get:0.05}]]};
const COLD_READ=0.2;  // 估算：对象存储的读里约 20% 读的是 30 天以前的旧文件
const PREF={aws:{api:'EC2',worker:'EC2',cache:'ElastiCache',db:'RDS',search:'OpenSearch',nosql:'Cassandra ·',queue:'MSK'},gcp:{api:'GCE',worker:'GCE',cache:'Memorystore',db:'Cloud SQL',search:'ES ·',queue:'Kafka ·'}};
function shortSvc(L,n){const cl=L.cloud;const s=specN(L,n);const v=varOf(cl,n);const VL=VARS[cl]&&VARS[cl][n.type];
  if(v&&VL&&v!==VL[0]&&(s.managed||s.spanner))return v[1].replace(/（.*）/,'');
  const d=itOf(cl,n);const def=d&&itOf(cl,{type:n.type});
  if(d&&(d!==def||(v&&VL&&v!==VL[0])))return `${v&&VL&&v!==VL[0]?v[1].split(' ')[0]:PREF[cl][n.type]} ${d[0]}`;
  return SHORT[cl][n.type]||'';}
function itOf(cl,n){const L=IT[cl]&&IT[cl][n.type==='worker'?'api':n.type];if(!L)return null;return L.find(x=>x[0]===n.it)||L.find(x=>x[2]===1)}
function varOf(cl,n){const L=VARS[cl]&&VARS[cl][n.type];if(!L)return null;return L.find(x=>x[0]===n.v)||L[0]}
const budOf=(lvl,S)=>(S&&S.cloud==='gcp'&&lvl.budgetG)?lvl.budgetG:lvl.budget;
const haEff=(n,s)=>!!(n.ha||s.haBuiltIn||(s.haWithRep&&(n.rep||0)>0));
/* 按这个节点选的服务 / 机型，算出它真实的规格（容量、单价）。没有云的时候等于 spec。 */
function specN(L,n){
  const s=spec(L,n.type);const cl=L&&L.cloud;if(!cl||!n||!CLOUD[cl])return s;
  const o={...s};const C=CLOUD[cl];const v=varOf(cl,n);
  if(v){Object.assign(o,v[2]);o.svcName=v[1];if(v[2].managed||v[2].spanner)o.label=v[1].replace(/（.*）/,'')}
  else if(C[n.type])o.svcName=C[n.type].svc;
  const d=!o.managed&&!o.noIt&&itOf(cl,n);
  if(d&&C[n.type]){const def=itOf(cl,{type:n.type});const extra=n.type==='db'&&o.store!=null?o.store:C[n.type].unit-def[3]*HRS;
    const k=d[2];if(o.cap)o.cap*=k;if(o.capR)o.capR*=k;if(o.capW)o.capW*=k;
    const unit=Math.round(d[3]*(o.priceX||1)*HRS+extra);o.cost=unit;if(n.type==='db')o.repCost=unit;o.itName=d[0];o.itSpec=d[1]}
  return o;
}
function sinksOf(c){return c.sinks||DEFSINK[c.kind]||[]}
function isSink(n,c){return sinksOf(c).includes(n.type)}
function canCarry(n,c){
  if(n.type==='client')return false;
  if(FWD.has(n.type))return true;
  if(n.type==='cache')return c.kind==='read';
  if(n.type==='queue')return !!c.async;
  return isSink(n,c);
}
function weight(c,n){return (c.w&&c.w[n.type]!=null)?c.w[n.type]:(n.type==='db'&&c.kind==='search'?40:1)}
function hitOf(lvl,n,c){
  const s=specN(lvl,n);
  if(n.type==='cache')return c.kind==='read'?(c.hit!=null?c.hit:s.hit):0;
  if(n.type==='cdn'){const h=s.hit||{media:0.95};return c.cdnHit!=null?c.cdnHit:(h[c.kind]||0)}
  return 0;
}
/* 自由搭建：滑杆 → 请求类别 */
function freeClasses(tr){
  const r=tr.reads,w=tr.writes,media=tr.media||0,srch=tr.search?0.1:0,cls=[];
  const plain=r*Math.max(0,1-media-srch);
  if(plain>0)cls.push({id:'r',label:'读',kind:'read',rate:plain,hit:tr.hit});
  if(media>0)cls.push({id:'img',label:'看图/视频',kind:'media',rate:r*media,w:{api:5}});
  if(srch)cls.push({id:'q',label:'搜索',kind:'search',rate:r*srch,prefer:['search']});
  cls.push({id:'w',label:'写',kind:'write',rate:w});
  if(tr.uploads)cls.push({id:'up',label:'上传文件',kind:'upload',rate:Math.max(1,w*0.2),w:{api:50}});
  if(tr.jobs)cls.push({id:'job',label:'后台任务',kind:'write',rate:w,async:true,burst:3});
  return cls;
}
const DEF_TRAFFIC={reads:2000,writes:200,media:0,hit:0.9,uploads:false,jobs:false,search:false};
/* 生效的关卡：自由模式换成滑杆流量；全局混沌（缓存全冷 / 机器人刷量）改请求 */
function eff(lvl,S,cg){
  let L=lvl;
  if(lvl.free){const C=CLOUD[S.cloud||'aws'];const sp={...FREE_SPEC};
    for(const t of Object.keys(CAT)){const c=C[t];if(!c)continue;const o={...(sp[t]||{}),cost:Math.round(c.unit)};if(t==='db')o.repCost=Math.round(c.unit);sp[t]=o}
    L={...lvl,target:S.goal||10,cloud:S.cloud||'aws',classes:freeClasses({...DEF_TRAFFIC,...(S.traffic||{})}),spec:{...sp,...(lvl.spec||{})}}}
  else if(!lvl.noCloud){const cl=S.cloud||'aws',C=CLOUD[cl];const sp={};
    for(const t of Object.keys(CAT)){const c=C[t];if(!c)continue;sp[t]={cost:Math.round(c.unit)};if(t==='db')sp[t].repCost=Math.round(c.unit)}
    for(const t in (lvl.spec||{})){const o={...lvl.spec[t]};delete o.cost;delete o.repCost;sp[t]={...(sp[t]||{}),...o}}
    L={...lvl,cloud:cl,spec:sp,budget:cl==='gcp'&&lvl.budgetG?lvl.budgetG:lvl.budget}}
  if(cg&&(cg.cold||cg.bot)){
    let cls=L.classes.map(c=>cg.cold&&c.kind==='read'?{...c,hit:0}:c);
    if(cg.bot){const rr=L.classes.filter(c=>c.kind==='read').reduce((a,c)=>a+c.rate,0);cls=cls.concat([{id:'bot',label:'机器人刷量',kind:'read',rate:rr*4,bot:true,...(cg.cold?{hit:0}:{})}])}
    L={...L,classes:cls};
  }
  return L;
}
function graph(S){
  const nodes={},out={};for(const n of S.nodes){nodes[n.id]={...n,direct:false};out[n.id]=[]}
  for(const [a,b] of S.edges)if(nodes[a]&&nodes[b]){out[a].push(b);if(nodes[a].type==='client')nodes[b].direct=true}
  return {nodes,out};
}
function nodeN(lvl,n,chaos){const s=specN(lvl,n);let k=s.managed?1:(n.n||1);if(n.direct&&(n.type==='api'||n.type==='worker'||n.type==='search'))k=1;if(chaos&&chaos[n.id]&&!s.managed)k=n.type==='db'?k:Math.max(0,k-1);return k}
function capOf(lvl,n,chaos){
  const s=specN(lvl,n);
  if(n.type==='db'){const sh=n.shards||1,rep=n.rep||0;const dead=chaos&&chaos[n.id]&&!haEff(n,s);return {r:dead?0:s.capR*(1+rep)*sh,w:dead?0:s.capW*sh}}
  return {r:s.cap*nodeN(lvl,n,chaos)};
}

/* 一次路由：pass1 不带 util 算负载；pass2 带 util 算丢弃和延迟。机器人流量算负载、不算成功率，遇到限流器就被挡掉。 */
function route(lvl,G,m,util){
  const loadR={},loadW={},edge={},unr={},seg=[];let err=0,tot=0,blocked=0;const riskTx=new Set();const used=new Set();
  for(const c of lvl.classes){
    const R=c.rate*m;const E=c.bot?0:1;if(!c.bot)tot+=R;unr[c.id]=0;
    const reach=new Set(Object.values(G.nodes).filter(n=>isSink(n,c)).map(n=>n.id));
    for(let it=0;it<14;it++){let ch=false;for(const id in G.nodes){if(reach.has(id))continue;const n=G.nodes[id];if(!FWD.has(n.type)&&n.type!=='cache'&&n.type!=='queue')continue;if(!canCarry(n,c))continue;if(G.out[id].some(k=>reach.has(k))){reach.add(id);ch=true}}if(!ch)break}
    const visit=(id,a,st,fb)=>{
      const n=G.nodes[id];used.add(id);
      const w=weight(c,n);
      if(c.kind==='write'||c.kind==='upload')loadW[id]=(loadW[id]||0)+a*w;else loadR[id]=(loadR[id]||0)+a*w;
      let alive=st.alive,lat=st.lat;
      if(util){const u=util[id]||0;const base=(specN(lvl,n).lat||5);if(u>1){const keep=isFinite(u)?1/u:0;err+=E*a*alive*(1-keep)/st.scale;alive*=keep;lat+=base*25}else lat+=base/(1-Math.min(u,0.95))}
      if(n.type==='rl'&&c.bot){blocked+=a/st.scale;return}
      if(isSink(n,c)){if(E)seg.push({lat,w:a*alive/st.scale});if(n.type==='nosql'&&c.tx)riskTx.add(c.label);return}
      let rest=a;
      if(n.type==='cache'||n.type==='cdn'){const h=hitOf(lvl,n,c);if(h>0){if(E)seg.push({lat,w:rest*alive*h/st.scale});rest*=1-h}}
      let scale=st.scale;
      if(n.type==='queue'){const b=c.burst||1;rest/=b;scale*=b}
      forward(id,rest,{alive,lat,depth:st.depth+1,path:new Set([...st.path,id]),scale},fb);
    };
    const forward=(id,a,st,fb)=>{
      if(a<=1e-9)return;
      if(st.depth>14){unr[c.id]+=a/st.scale;if(util)err+=E*a*st.alive/st.scale;return}
      const kids=G.out[id].filter(k=>!st.path.has(k)&&canCarry(G.nodes[k],c));
      const caches=kids.filter(k=>G.nodes[k].type==='cache');
      let others=kids.filter(k=>G.nodes[k].type!=='cache'&&reach.has(k));
      if(c.async){const qs=others.filter(k=>G.nodes[k].type==='queue');if(qs.length)others=qs}
      if(c.prefer){const ps=others.filter(k=>c.prefer.includes(G.nodes[k].type));if(ps.length)others=ps}
      const go=(from,list,f)=>{for(const k of list){const sh=a/list.length;edge[from+'>'+k]=(edge[from+'>'+k]||0)+sh/st.scale;visit(k,sh,st,f)}};
      if(caches.length&&others.length)go(id,caches,{from:id,list:others});
      else if(others.length)go(id,others,null);
      else if(caches.length)go(id,caches,null);
      else if(fb)go(fb.from,fb.list,null);
      else{unr[c.id]+=a/st.scale;if(util)err+=E*a*st.alive/st.scale}
    };
    const cl=Object.values(G.nodes).find(n=>n.type==='client');
    if(cl)forward(cl.id,R,{alive:1,lat:0,depth:0,path:new Set([cl.id]),scale:1},null);else unr[c.id]+=R;
  }
  return {loadR,loadW,edge,unr,seg,err,tot,blocked,riskTx:[...riskTx],used};
}
function evalRaw(L,S,m,chaos){
  const G=graph(S);const p1=route(L,G,m,null);
  const util={};
  for(const id in G.nodes){const n=G.nodes[id];if(n.type==='client')continue;const cp=capOf(L,n,chaos);
    const r=p1.loadR[id]||0,w=p1.loadW[id]||0;
    if(n.type==='db')util[id]=Math.max(cp.r?r/cp.r:(r?Infinity:0),cp.w?w/cp.w:(w?Infinity:0));
    else util[id]=cp.r?(r+w)/cp.r:((r+w)?Infinity:0);}
  const p2=route(L,G,m,util);
  const ok=p2.seg.reduce((a,x)=>a+x.w,0);
  p2.seg.sort((a,b)=>b.lat-a.lat);let acc=0,p99=0;for(const x of p2.seg){acc+=x.w;if(acc>=ok*0.01){p99=x.lat;break}}
  const unrouted=L.classes.filter(c=>!c.bot).reduce((a,c)=>a+(p1.unr[c.id]||0),0);
  return {G,util,edge:p1.edge,load:p1,unr:p1.unr,unrouted,blocked:p1.blocked,errRate:p2.tot?Math.min(1,p2.err/p2.tot+unrouted/p2.tot):0,p99:p99*1.6,riskTx:p1.riskTx,used:p1.used};
}
/* 全局混沌（挂一台服务器 / 数据库挂了）落到当前最忙的那个组件上 */
function chaosMap(L,S,m,cg,manual){
  const ch={...(manual||{})};if(!cg||(!cg.server&&!cg.db))return ch;
  const R=evalRaw(L,S,m,manual);let bs=null,bd=null;
  for(const n of S.nodes){if(n.type==='client'||!R.used.has(n.id))continue;const s=specN(L,n);if(s.managed)continue;const u=R.util[n.id]||0;
    if(n.type==='db'){if(!bd||u>bd.u)bd={id:n.id,u}}else if(!bs||u>bs.u)bs={id:n.id,u}}
  if(cg.server&&bs)ch[bs.id]=true;if(cg.db&&bd)ch[bd.id]=true;return ch;
}
const okAtL=(L,S,m)=>{const r=evalRaw(L,S,m);return r.unrouted<1e-6&&Object.values(r.util).every(u=>u<=1+1e-9)};
function bestOf(L,S,cap){
  let best=0;for(const m of STEPS){if(cap&&m>cap)break;if(okAtL(L,S,m))best=m;else break}
  if(!best){let lo=0,hi=1;for(let i=0;i<12;i++){const mid=(lo+hi)/2;if(okAtL(L,S,mid))lo=mid;else hi=mid}best=+lo.toFixed(2)}
  return best;
}
function costOf(L,S,used){
  let cost=0;const spof=[];const G=graph(S);
  for(const n of S.nodes){if(n.type==='client')continue;const s=specN(L,n);const on=used.has(n.id);
    if(n.type==='db'){const sh=n.shards||1;cost+=sh*s.cost+sh*(n.rep||0)*s.repCost+(n.ha&&!haEff({...n,ha:false},s)?sh*s.cost:0);if(on&&!haEff(n,s))spof.push(n.id)}
    else if(s.managed)cost+=s.cost;
    else{cost+=(n.n||1)*s.cost;if(on&&nodeN(L,G.nodes[n.id])<2&&n.type!=='nosql')spof.push(n.id)}}
  return {cost,spof};
}
/* 自动扩容：按 m 倍流量、每处留 25% 余量，算出每个组件该开多少 */
function autoSize(L,S,m,H){
  const R=evalRaw(L,S,m);const S2=clone(S);const changes=[];H=H||0.75;
  for(const n of S2.nodes){if(n.type==='client'||!R.used.has(n.id))continue;const s=specN(L,n);if(s.managed)continue;
    const r=R.load.loadR[n.id]||0,w=R.load.loadW[n.id]||0;
    if(n.type==='db'){let sh=Math.min(s.maxShards,Math.max(1,Math.ceil(w/(s.capW*H))));sh=Math.min(s.maxShards,Math.max(sh,Math.ceil(r/(s.capR*(1+s.maxRep)*H))));
      const rep=Math.min(s.maxRep,Math.max(0,Math.ceil(r/(s.capR*sh*H))-1));
      const parts=[];if(sh!==(n.shards||1))parts.push(`分片 ${n.shards||1}→${sh}`);if(rep!==(n.rep||0))parts.push(`副本 ${n.rep||0}→${rep}`);if(!n.ha)parts.push('开主备');
      if(parts.length)changes.push(`${s.label}：${parts.join(' · ')}`);n.shards=sh;n.rep=rep;n.ha=true}
    else{const need=Math.ceil((r+w)/(s.cap*H));const k=Math.min(s.max||1,Math.max(s.min||1,need,2));
      if(k!==(n.n||1))changes.push(`${s.label} ×${n.n||1} → ×${k}`);n.n=k}}
  return {S:S2,changes};
}
/* ---------- 推荐设计：按当前流量 × m 出一套架构，再自动配台数 ---------- */
const COLX={client:0,cdn:1,rl:2,lb:2,api:3,cache:4,queue:4,worker:5,db:6,nosql:6,search:6,blob:6,fs:6};
function recommend(lvl,S0,m){
  const tr={...DEF_TRAFFIC,...(S0.traffic||{})};
  const base={nodes:[],edges:[],m:1,seq:100,traffic:clone(tr),goal:m,cloud:S0.cloud||'aws'};
  const L=eff(lvl,base,null);
  const cls=L.classes,rate=k=>cls.filter(c=>c.kind===k&&!c.async).reduce((a,c)=>a+c.rate,0)*m;
  const reads=rate('read'),writes=rate('write'),media=rate('media'),srch=rate('search'),ups=rate('upload'),jobs=cls.filter(c=>c.async).reduce((a,c)=>a+c.rate,0)*m;
  const useCDN=media>0||ups>0,useCache=reads>0&&(reads>=3000||m>=10),useQ=jobs>0,useES=srch>0;
  const dbW=writes+jobs;const useNoSQL=dbW>12000;
  let seq=0;const N=[],E=[];const add=(type,extra)=>{const id=type+(++seq);N.push({id,type,x:0,y:0,n:1,...(extra||{})});return id};
  const cl=add('client');const cdn=useCDN?add('cdn'):null;const lb=add('lb');const api=add('api');
  const cache=useCache?add('cache'):null;const q=useQ?add('queue'):null;const wk=useQ?add('worker'):null;
  const st=useNoSQL?add('nosql',{n:3}):add('db',{shards:1,rep:0,ha:true});
  const es=useES?add('search'):null;const blob=useCDN?add('blob'):null;
  if(cdn){E.push([cl,cdn],[cdn,lb],[cdn,blob])}else E.push([cl,lb]);
  E.push([lb,api],[api,st]);if(cache)E.push([api,cache]);if(q)E.push([api,q],[q,wk],[wk,st]);if(es)E.push([api,es]);
  const S1={...base,nodes:N,edges:E,seq:100};
  // 余量 25% 起；×1 下 p99 超 100ms（排队太长）就多留点余量重来
  let S=null,groups={},total=0;
  for(const H of [0.75,0.6,0.5,0.4,0.33]){
    S=clone(S1);let sq=seq;
    // 一组装不下（台数/分片到上限、托管服务到上限）就复制成几组并联
    const R=evalRaw(L,S,m);groups={};
    for(const n of S.nodes){if(n.type==='client')continue;const s=specN(L,n);const r=R.load.loadR[n.id]||0,w=R.load.loadW[n.id]||0;let g=1;
      if(n.type==='db')g=Math.max(Math.ceil(w/(s.capW*s.maxShards*H)),Math.ceil(r/(s.capR*(1+s.maxRep)*s.maxShards*H)));
      else if(s.managed)g=Math.ceil((r+w)/(s.cap*H));
      else g=Math.ceil((r+w)/(s.cap*(s.max||1)*H));
      groups[n.id]=Math.max(1,g)}
    total=Object.values(groups).reduce((a,b)=>a+b,1);
    if(total>36)return {ok:false,m,groups,total,L};
    for(const id of Object.keys(groups))for(let k=1;k<groups[id];k++){const n=S.nodes.find(x=>x.id===id);const nid=n.type+(++sq);S.nodes.push({...clone(n),id:nid});
      for(const [a,b] of S.edges.slice()){if(a===id)S.edges.push([nid,b]);if(b===id)S.edges.push([a,nid])}}
    const cols={};for(const n of S.nodes){const c=COLX[n.type]??3;(cols[c]=cols[c]||[]).push(n)}
    for(const c in cols){const list=cols[c];list.forEach((n,i)=>{n.x=20+c*230;n.y=Math.round(250+(i-(list.length-1)/2)*96)})}
    S=autoSize(L,S,m,H).S;S.m=m;S._H=H;
    if(evalRaw(L,S,1).p99<=100)break;
  }
  const ok=okAtL(L,S,m);const H=S.nodes.length?(S._H||0):0;
  return {ok:true,fits:ok,S,m,L,reads,writes,media,srch,ups,jobs,useCDN,useCache,useQ,useES,useNoSQL,groups};
}
/* 单区域放不下：GeoDNS 分 k 个区域，每个区域扛 1/k，画其中一个 */
function recommendAny(lvl,S0,m){
  let r=recommend(lvl,S0,m);if(r.ok)return {...r,regions:1,full:m};
  for(const k of [2,3,4,5,6,8,10,12,15,20,25,30]){const q=recommend(lvl,S0,m/k);if(q.ok)return {...q,regions:k,full:m}}
  return {...r,regions:0,full:m};
}
function recNotes(lvl,rec){
  const {S,m,L}=rec;const R=evalRaw(L,S,m);const ld=id=>(R.load.loadR[id]||0)+(R.load.loadW[id]||0);
  const by=t=>S.nodes.filter(n=>n.type===t);const sum=t=>by(t).reduce((a,n)=>a+ld(n.id),0);const cnt=t=>by(t).reduce((a,n)=>a+(n.n||1),0);
  const tr=S.traffic,out=[];const C=CLOUD[L.cloud||'aws'],nm=t=>C[t].svc,sh=t=>SHORT[L.cloud||'aws'][t];const g=t=>by(t).length>1?`（${by(t).length} 组并联：一组到上限了）`:'';
  const total=L.classes.reduce((a,c)=>a+c.rate,0)*m;
  if(rec.useCDN)out.push([`CDN · ${nm('cdn')}`,`最前面放 CDN：图片视频 ${fmt(rec.media)}/s 在边缘命中约 95%，只有约 ${fmt(rec.media*0.05)}/s 回源 ${nm('blob')}；${rec.ups?`上传 ${fmt(rec.ups)}/s 用预签名 URL 直传 ${nm('blob')}，不经过应用服务（一次上传按 50 个普通请求的代价算）。`:'动态请求原样转发给负载均衡。'}`]);
  if(rec.useCDN){const b=by('blob').length;out.push([`对象存储 · ${nm('blob')}`,`回源和上传一共 ${fmt(sum('blob'))}/s；一个 key 前缀约 5 万/s${b>1?`，所以按 key 前缀散到 ${b} 个（或多个桶）`:'，一个够'}。文件本体不进数据库，库里只存 key。`])}
  const lbs=by('lb').length;out.push([`负载均衡 · ${nm('lb')}`,`${rec.useCDN?`CDN 之后还剩 ${fmt(sum('lb'))}/s 动态请求`:`总共 ${fmt(total)}/s 进来`}，单个 LB 约 100 万/s${lbs>1?`，所以开 ${lbs} 个（DNS 轮询分到各个 LB）`:'，一个够；托管服务自带高可用'}。`]);
  out.push([`应用服务 · ${sh('api')}`,`经过应用服务的是 ${fmt(sum('api'))}/s，单台 2,000/s、留 ${Math.round((1-(S._H||0.75))*100)}% 余量 → ${cnt('api')} 台${g('api')}。无状态，挂一台其余的接着扛。`]);
  if(rec.useCache){const hit=tr.hit;out.push([`缓存 · ${nm('cache')}`,`读 ${fmt(rec.reads)}/s 先查缓存，命中 ${Math.round(hit*100)}% → 只有 ${fmt(rec.reads*(1-hit))}/s 漏到数据库；${cnt('cache')} 台（单台 8 万/s）${g('cache')}。`])}
  else if(rec.reads>0)out.push(['不加缓存',`读只有 ${fmt(rec.reads)}/s，数据库副本就扛得住，加缓存还要处理失效，不值。`]);
  if(rec.useQ)out.push([`队列 · ${nm('queue')} + Worker`,`后台任务平均 ${fmt(rec.jobs)}/s、尖峰 ×3：Kafka 先收下立刻回 ack，${cnt('worker')} 台 Worker 按平均速率慢慢写，尖峰不会直接砸到库上。`]);
  if(rec.useNoSQL){out.push([`宽列库 · ${nm('nosql')}`,`写 ${fmt(rec.writes+rec.jobs)}/s：SQL 一片约 1,000 写/s，要 ${Math.ceil((rec.writes+rec.jobs)/750)} 片以上，跨片查询和运维都很重 → 换宽列库，${cnt('nosql')} 个节点（每个 1 万/s）${g('nosql')}。代价：没有跨行事务，要按查询建表。`])}
  else{const d=by('db');const sh=d.reduce((a,n)=>a+(n.shards||1),0),rp=d[0]?d[0].rep||0:0;const dr=d.reduce((a,n)=>a+(R.load.loadR[n.id]||0),0),dw=d.reduce((a,n)=>a+(R.load.loadW[n.id]||0),0);
    out.push([`SQL · ${nm('db')}`,`写 ${fmt(dw)}/s ÷ 每片 1,000 → ${sh} 片${sh>1?'（按用户 id 哈希分片）':''}；读打到库的 ${fmt(dr)}/s ${rp?`÷ 每副本 5,000 → 每片 ${rp} 个只读副本`:'主库自己就扛得住，不用加只读副本'}；开 ${C.db.ha}，主库挂了自动切。`])}
  if(rec.regions>1)out.unshift(['多区域',`×${mx(rec.full)} 时总共 ${fmt(total*rec.regions)}/s，一个区域里装不下（负载均衡、分片、台数都会到上限）→ GeoDNS 把用户分到 ${rec.regions} 个区域，各扛 1/${rec.regions}。画布上是其中一个区域（扛 ×${mx(m)}）。要说清：用户数据归属哪个区域、跨区域复制是异步的。`]);
  if(rec.useES)out.push([`搜索 · ${nm('search')}`,`搜索 ${fmt(rec.srch)}/s 不该走 SQL 的 LIKE：倒排索引一个节点约 3,000/s → ${cnt('search')} 个节点。`]);
  const ev=evaluate(lvl,S);
  const nxt=STEPS.find(x=>x>m*1.4)||m*2;const RB=evalRaw(L,S,nxt);const over=Object.entries(RB.util).filter(([,u])=>u>1).sort((a,b)=>b[1]-a[1]).map(([id])=>specN(L,S.nodes.find(n=>n.id===id)).label);
  let tip='';const b=ev.bill;
  if(b&&b.total>0){const all=[...b.m,...b.u].sort((x,y)=>y[2]-x[2]);const top=all[0];const share=top[2]/b.total;const k=top[0];
    const how=/出流量/.test(k)?'压图片（WebP/AVIF）、按设备尺寸出图、视频按码率分档，再把 CDN 命中率往上提；量大了谈承诺用量折扣':
      /存储/.test(k)?`加生命周期规则：30 天后转低频存储（${C.name==='AWS'?'S3 Standard-IA / Glacier':'Nearline / Coldline'}），重复文件按内容哈希去重`:
      /请求/.test(k)?'小请求合并成批、静态内容拉长缓存时间（Cache-Control），减少回源':
      /处理流量/.test(k)?'响应开 gzip/br 压缩、把大响应挪到 CDN':
      `机器常开的买 1–3 年${C.name==='AWS'?' Savings Plans / 预留实例':'承诺使用折扣（CUD）'}（省 30–60%），Worker 这种能重试的用${C.name==='AWS'?' Spot':' Spot VM'}`;
    tip=`钱的大头是「${k}」，占 ${Math.round(share*100)}%（${money(top[2])}/月）。降成本先从这里下手：${how}。`}
  return {out,ev,tip,next:{m:nxt,over:[...new Set(over)].slice(0,3)}};
}
function evaluate(lvl,S){
  const L=eff(lvl,S,null);const T=L.target||1;
  let best=bestOf(L,S,lvl.free?1000:0);if(best<T&&okAtL(L,S,T))best=Math.max(best,T);
  const R1=evalRaw(L,S,1);
  const {cost:mcost,spof}=costOf(L,S,R1.used);let cost=mcost,bill=null;
  if(L.cloud){bill=cloudBill(L,S,L.cloud,R1);cost=mcost+(lvl.free?bill.usage:bill.u.filter(r=>r[3]==='svc').reduce((a,r)=>a+r[2],0))}
  const risks=R1.riskTx.map(l=>`「${l}」需要事务，Cassandra 给不了跨行事务`);
  let score=best<1?Math.round((T>1?20:55)*best):T>1?Math.round(20+35*Math.min(1,Math.log(best)/Math.log(T))):55;
  if(best>=T)score+=5;
  score+=spof.length?Math.max(0,15-spof.length*8):20;
  let waste=0;
  if(lvl.free){score+=R1.p99<=100?20:R1.p99<=200?10:0;
    let ideal=0;for(const h of [0.75,0.6,0.5,0.4,0.33]){const A=autoSize(L,S,T,h).S;ideal=costOf(L,A,R1.used).cost;if(evalRaw(L,A,1).p99<=100)break}
    ideal+=bill.usage;if(ideal>0&&cost>ideal*1.6){score-=10;waste=ideal}}
  else score+=cost<=(L.budget||Infinity)?20:Math.max(0,Math.round(20-20*(cost/L.budget-1)));
  score-=risks.length*8;if(risks.length)score=Math.min(score,79);
  if(best<T)score=Math.min(score,lvl.free?79:65);
  if(!lvl.free&&L.budget&&cost>L.budget)score=Math.min(score,cost>L.budget*1.5?65:79);
  if(R1.unrouted>1e-6)score=Math.min(score,35);
  if(!S.nodes.some(n=>STORE.has(n.type)))score=Math.min(score,20);
  score=Math.max(0,Math.min(100,score));
  return {best,spof,cost,risks,score,letter:LETTER(score),target:T,R1,waste,L,bill};
}
/* 崩溃点 + 按优先级的修法 */
function diagnose(lvl,S,ev){
  const L=ev.L;const T=ev.target;const fixes=[];const lab=id=>specN(L,S.nodes.find(n=>n.id===id)).label;
  for(const c of L.classes)if((ev.R1.unr[c.id]||0)>1e-6)fixes.push(`「${c.label}」请求无处可去：从用户出发要能走到 ${sinksOf(c).map(t=>CAT[t].label).join(' 或 ')}。`);
  const G=ev.R1.G;
  const mB0=STEPS.find(x=>x>ev.best)||ev.best*1.5;const RB0=evalRaw(L,S,mB0);
  const direct=Object.values(G.nodes).filter(n=>n.direct&&((n.n||1)>1||(RB0.util[n.id]||0)>1)&&['api','worker','search'].includes(n.type));
  if(direct.length)fixes.push(`用户和 ${direct.map(n=>specN(L,n).label).join('、')} 之间加负载均衡：直连时只有一台在干活。`);
  const mB=STEPS.find(x=>x>ev.best)||ev.best*1.5;
  const RB=evalRaw(L,S,mB);
  const over=Object.entries(RB.util).filter(([,u])=>u>1).sort((a,b)=>b[1]-a[1]);
  const brk={m:mB,err:RB.errRate,over:over.map(([id,u])=>({id,label:lab(id),u}))};
  const AS=autoSize(L,S,Math.max(mB,T));const A1=autoSize(L,S,mB);
  for(const [id] of over){const n=S.nodes.find(x=>x.id===id);const s=specN(L,n);const a=A1.S.nodes.find(x=>x.id===id);
    if(n.type==='api'&&L.classes.some(c=>c.kind==='media'&&c.w&&c.w.api>1)&&!S.nodes.some(x=>x.type==='cdn'))fixes.push('图片/视频别穿过应用服务：前面加 CDN，CDN 直接从 S3 回源。');
    if(n.type==='api'&&L.classes.some(c=>c.kind==='upload')&&S.edges.some(([x,y])=>x===id&&S.nodes.find(q=>q.id===y).type==='blob'))fixes.push('上传别经过应用服务：给客户端发预签名 URL，用户直接连 S3 上传。');
    if(n.type==='db'){const cp=capOf(L,n);const rU=(RB.load.loadR[id]||0)/cp.r,wU=(RB.load.loadW[id]||0)/cp.w;
      if(wU>1)fixes.push(`SQL 写不动了（${Math.round(wU*100)}%）：分片 ${n.shards||1}→${a.shards}；能异步的写先进 Kafka；不需要事务的话可以换 Cassandra。`);
      if(rU>1)fixes.push(S.nodes.some(x=>x.type==='cache')?`SQL 读超了（${Math.round(rU*100)}%）：只读副本 ${n.rep||0}→${a.rep}。`:`SQL 读超了（${Math.round(rU*100)}%）：先加 Redis 缓存挡读，命中 90% 只漏 1/10 到库；再不够加只读副本。`);}
    else if(n.type==='blob')fixes.push('S3 扛不住直接打过来的读：前面加 CDN。');
    else if(!s.managed&&a&&(a.n||1)!==(n.n||1))fixes.push(`${s.label} ×${n.n||1} → ×${a.n}`);
    else if(s.managed)fixes.push(`${s.label}到上限了：拆成多个，或把流量挪走。`);}
  for(const id of ev.spof){const n=S.nodes.find(x=>x.id===id);fixes.push(n.type==='db'?`${lab(id)}只有一个主库：开主备切换。`:`${lab(id)}只有 1 台：至少 2 台，挂一台还能扛。`)}
  for(const r of ev.risks)fixes.push('风险：'+r);
  if(ev.waste)fixes.push(`钱花多了：按 ×${mx(T)} 自动扩容只要 ${money(ev.waste)}/月，你开到了 ${money(ev.cost)}。`);
  if(!lvl.free&&L.budget&&ev.cost>L.budget)fixes.push(`超预算 ${money(ev.cost-L.budget)}/月：先砍没在干活的组件和多余的台数。`);
  return {brk,fixes:[...new Set(fixes)],auto:AS.changes};
}

/* ---------- 样式 ---------- */
const CSS=`.bd{max-width:1320px;margin:0 auto;padding:4px 18px 60px}
.bd-head h2{font-size:clamp(26px,4vw,38px);margin:6px 0}.bd-head p{margin:0;color:var(--dim);max-width:90ch}
.bd-name{font:800 clamp(24px,3.4vw,34px) var(--hd);background:transparent;border:1px dashed transparent;border-radius:8px;color:var(--ink);padding:2px 6px;margin:4px 0 2px -6px;width:min(100%,520px)}
.bd-name:hover,.bd-name:focus{border-color:var(--line);outline:none}
.bd-cls{display:flex;flex-wrap:wrap;gap:8px;margin:10px 0}.bd-cls span{background:var(--panel);border:1px solid var(--line);border-radius:999px;padding:6px 12px;font-size:13px}
.bd-cls b{font-family:var(--hd)}
.bd-top{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:10px 0 8px}
.bd-top .sep{width:1px;height:26px;background:var(--line);margin:0 4px}
.bd-top button{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:7px 12px;min-height:38px;font-size:14px;color:var(--ink)}
.bd-top button:disabled{opacity:.35}
.bd-top button.on{background:#6b7bd6;border-color:#6b7bd6;color:#fff}
.bd-top .run{background:#5ee0a0;border-color:#5ee0a0;color:#0b1433;font-weight:700}.bd-top .run.on{background:#e8452c;border-color:#e8452c;color:#fff}
.bd-top .rate{background:#f7e463;border-color:#f7e463;color:#0b1433;font-weight:700;margin-left:auto}
.bd-top .zm{min-width:56px;text-align:center;font:700 13px var(--hd);color:var(--dim)}
.bd-grid{display:grid;grid-template-columns:310px minmax(0,1fr);gap:12px;align-items:start}
@media(max-width:960px){.bd-grid{grid-template-columns:minmax(0,1fr)}.bd-left{order:2}.bd-cv{position:relative;top:0}}
.bd-left{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:0 0 12px;font-size:14px;overflow:hidden}
.bd-tabs{display:flex;border-bottom:1px solid var(--line)}.bd-tabs button{flex:1;background:transparent;border:0;border-bottom:3px solid transparent;padding:12px 6px;font:700 14px var(--hd);color:var(--dim);min-height:46px}
.bd-tabs button.on{color:var(--ink);border-bottom-color:#f7e463}
.bd-pane{padding:12px 14px 0}.bd-pane h4{margin:14px 0 6px;font:800 12px var(--hd);letter-spacing:.08em;color:var(--dim)}
.bd-pane p{margin:6px 0}.bd-pane .hint{font-size:12.5px}
.bd-chips{display:flex;flex-wrap:wrap;gap:6px}.bd-chips button{border:1px solid var(--line);background:var(--panel2);border-radius:999px;padding:6px 11px;min-height:34px;font-size:13px;color:var(--ink)}
.bd-chips button.on{background:#6b7bd6;border-color:#6b7bd6;color:#fff}
.bd-sl{margin:10px 0}.bd-sl label{display:flex;justify-content:space-between;font-weight:700}.bd-sl label b{font-family:var(--hd);color:#f7e463}
.bd-sl input[type=range]{width:100%;accent-color:#f7e463;min-height:28px}.bd-sl small{color:var(--dim);font-size:12px}
.bd-tg{display:flex;justify-content:space-between;align-items:center;gap:8px;margin:8px 0}
.bd-tg button,.bd-pane .tog{border:1px solid var(--line);background:var(--panel2);border-radius:10px;padding:7px 12px;min-height:38px;color:var(--ink);font-size:13px;white-space:nowrap}
.bd-tg button.on,.bd-pane .tog.on{background:var(--ok);color:#0b1433;border-color:var(--ok)}
.bd-tg button.bad.on{background:var(--red);border-color:var(--red);color:#fff}
.bd-tg span small{display:block;color:var(--dim);font-size:12px}
.bd-kpi{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:10px}.bd-kpi div{background:var(--panel2);border-radius:10px;padding:8px 10px}
.bd-kpi b{display:block;font:800 20px var(--hd)}.bd-kpi span{font-size:12px;color:var(--dim)}.bd-kpi .ok b{color:var(--ok)}.bd-kpi .bad b{color:var(--red)}.bd-kpi .mid b{color:var(--warn)}
.bd-say{margin-top:10px;padding:10px 12px;border-radius:10px;background:var(--panel2);font-size:13.5px}
.bd-act{width:100%;margin-top:8px;border:1px solid var(--line);background:var(--panel2);border-radius:10px;padding:9px 12px;min-height:42px;color:var(--ink);font-weight:700}
.bd-act.hot{background:#e8452c;border-color:#e8452c;color:#fff}
.bd-mini{margin:12px 14px 0;border-radius:12px;padding:10px 12px;display:flex;gap:12px;align-items:center;background:var(--panel2)}
.bd-mini b{font:800 34px var(--hd);line-height:1}.bd-mini span{font-size:13px}
.bd-mini.LS b,.bd-mini.LA b{color:var(--ok)}.bd-mini.LB b{color:var(--teal)}.bd-mini.LC b,.bd-mini.LD b{color:var(--warn)}.bd-mini.LF b{color:var(--red)}
.bd-row2{display:flex;justify-content:space-between;gap:8px;align-items:center;margin:8px 0}
.bd-lk{display:flex;flex-wrap:wrap;gap:6px;margin:6px 0}.bd-lk button{border:1px solid var(--line);background:var(--panel2);border-radius:999px;padding:6px 10px;min-height:36px;font-size:13px;color:var(--ink)}
.bd-lk button.on{background:#6b7bd6;border-color:#6b7bd6;color:#fff}
.bd-del{color:var(--red);border:1px solid var(--red);background:transparent;border-radius:10px;padding:8px 12px;min-height:40px;margin-top:10px}
.bd-cv{position:sticky;top:8px;background:#070d26;border:1px solid #1e2a5c;border-radius:16px;background-image:radial-gradient(#1e2a5c 1px,transparent 1px);background-size:22px 22px;color:#eef1ff;display:flex;min-height:520px}
.bd-strip{flex:none;width:64px;display:flex;flex-direction:column;gap:6px;padding:10px 8px;border-right:1px solid #1e2a5c;background:#0a1230;border-radius:16px 0 0 16px;z-index:3}
.bd-strip button{width:48px;height:48px;border-radius:12px;border:1px solid #2a3874;background:#111a40;color:#eef1ff;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:2px;font:800 10px var(--hd);touch-action:none;cursor:grab;padding:0}
.bd-strip button i{width:22px;height:22px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#0b1433;font:800 9px var(--hd);font-style:normal}
.bd-strip button:hover{border-color:#f7e463}.bd-strip .plus{font-size:24px;font-weight:400;cursor:pointer;color:#f7e463;border-style:dashed}
.bd-strip button:disabled{opacity:.3;cursor:not-allowed}
.bd-menu{position:absolute;left:72px;top:8px;width:290px;max-height:460px;overflow:auto;background:#0f1738;border:1px solid #2a3874;border-radius:14px;padding:10px;z-index:9;box-shadow:0 12px 40px #0008}
.bd-menu input{width:100%;background:#111a40;border:1px solid #2a3874;border-radius:10px;padding:8px 10px;color:#eef1ff;font-size:14px;margin-bottom:6px}
.bd-menu h5{margin:10px 2px 4px;font:800 11px var(--hd);letter-spacing:.1em;color:#8d97c7}
.bd-menu button{display:flex;gap:10px;align-items:center;width:100%;text-align:left;background:transparent;border:1px solid transparent;border-radius:10px;padding:7px 8px;color:#eef1ff;min-height:44px;touch-action:none;cursor:grab}
.bd-menu button:hover{background:#18224d;border-color:#2a3874}.bd-menu button:disabled{opacity:.35;cursor:not-allowed}
.bd-menu button i{flex:none;width:28px;height:28px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#0b1433;font:800 10px var(--hd);font-style:normal}
.bd-menu button small{display:block;color:#8d97c7;font-size:11.5px;line-height:1.35}
.bd-menu .ft{font-size:11.5px;color:#8d97c7;margin:8px 2px 0}
.bd-stage{position:relative;flex:1;min-width:0;display:flex;flex-direction:column}
.bd-scroll{overflow-x:auto;flex:1}.bd-svg{display:block;width:100%;min-width:540px;height:100%;min-height:470px;touch-action:pan-x pan-y;user-select:none;-webkit-user-select:none;cursor:default}
.bd-svg.panning{cursor:grabbing}.bn,.bn *{touch-action:none}
.bd-pill{position:absolute;left:50%;bottom:44px;transform:translateX(-50%);display:flex;gap:0;background:#0f1738ee;border:1px solid #2a3874;border-radius:999px;font:700 13px var(--hd);white-space:nowrap;z-index:4;pointer-events:none}
.bd-pill span{padding:7px 14px;border-left:1px solid #2a3874}.bd-pill span:first-child{border-left:0}
.bd-pill .pg{color:#5ee0a0}.bd-pill .pr{color:#ff6b5a}.bd-pill .py{color:#f7e463}
.bd-foot{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;font-size:12px;color:#8d97c7;padding:8px 12px;border-top:1px solid #1e2a5c}
.bd-run{position:absolute;left:12px;top:10px;font:700 13px var(--hd);color:#f7e463;z-index:4;pointer-events:none;max-width:70%}
.bn rect.box{fill:#111a40;stroke-width:2}.bn.sel rect.box{stroke-width:4}.bn.cfrom rect.box{stroke:#f7e463!important;stroke-width:4;stroke-dasharray:6 4}
.bn.over rect.box{fill:#3a1320;animation:pulse 1s ease-in-out infinite}
.bn.spof rect.box{stroke-dasharray:5 4}.bn.dead rect.box{fill:#24120f;stroke:#e8452c!important}
.bn .t1{fill:#eef1ff;font:700 15px var(--tx)}.bn .t2{fill:#a9b2d9;font:12.5px var(--tx)}.bn .bg{font:800 10px var(--hd);fill:#0b1433}
.bn .u{font:800 13px var(--hd)}
.bn .port{fill:#0b1433;stroke:#eef1ff;stroke-width:2;cursor:crosshair}.bn .port:hover{fill:#f7e463}
.be{fill:none;stroke:#3b4a8f;stroke-width:2.5}.be.live{stroke:#6b7bd6;stroke-dasharray:7 6;animation:bdflow 1s linear infinite}.be.sel{stroke:#f7e463;stroke-width:4}.be.hot{stroke:#e8452c}
@keyframes bdflow{to{stroke-dashoffset:-26}}
@media(prefers-reduced-motion:reduce){.be.live{animation:none}}
.be-hit{fill:none;stroke:transparent;stroke-width:16;cursor:pointer}
.bd-arrow{fill:#6b7bd6}
.pt{fill:#9fd8ff}.pt.r{fill:#ff6b5a}
.bd-temp{stroke:#f7e463;stroke-width:2;stroke-dasharray:5 5;fill:none}
.bd-msgs{margin:10px 0;display:grid;gap:6px}.bd-msgs p{margin:0;padding:8px 12px;border-radius:10px;background:var(--panel);border:1px solid var(--line);font-size:14px}
.bd-msgs p.w{border-color:var(--warn)}.bd-msgs p.e{border-color:var(--red);color:var(--red)}.bd-msgs p.o{border-color:var(--ok);color:var(--ok)}
.bd-rate{margin:14px 0;border:2px solid var(--line);border-radius:16px;padding:16px 18px;background:var(--panel)}
.bd-rate .hd{display:flex;gap:16px;align-items:center;flex-wrap:wrap}.bd-rate .L{font:800 64px var(--hd);line-height:1}
.bd-rate.LS,.bd-rate.LA{border-color:var(--ok)}.bd-rate.LS .L,.bd-rate.LA .L{color:var(--ok)}.bd-rate.LB .L{color:var(--teal)}.bd-rate.LC .L,.bd-rate.LD .L{color:var(--warn)}.bd-rate.LF .L{color:var(--red)}
.bd-rate h3{margin:0;font-size:24px}.bd-rate .brk{margin:12px 0;padding:10px 14px;border-radius:10px;background:#3a132033;border:1px solid var(--red)}
.bd-bill{width:100%;border-collapse:collapse;font-size:13px;margin:4px 0}.bd-bill th,.bd-bill td{text-align:left;padding:5px 8px;border-bottom:1px solid var(--line);vertical-align:top}.bd-bill td:last-child,.bd-bill th:last-child{text-align:right;white-space:nowrap}.bd-bill tr.sub td{color:var(--dim)}.bd-bill tr.tot td{font-weight:800;border-bottom:none}
@media (max-width:640px){.bd-bill{font-size:12px}.bd-bill td{padding:4px 5px}}
.bn .sv{fill:#8d97c7;font:11px var(--tx)}.bd-billd{margin-top:14px}.bd-billd summary{cursor:pointer;font-weight:700}
.bd-rec dl{display:grid;grid-template-columns:max-content 1fr;gap:8px 14px;margin:12px 0}.bd-rec dt{font-weight:700;color:var(--ink)}.bd-rec dd{margin:0;color:var(--dim)}
@media (max-width:640px){.bd-rec dl{grid-template-columns:1fr}.bd-rec dd{margin-bottom:6px}}
.bd-recb{margin:0 0 14px;padding:12px;border:1px solid var(--line);border-radius:12px;background:var(--panel2)}.bd-recb h4{margin:0 0 4px!important}
.bd-rate ol{margin:6px 0;padding-left:22px}.bd-rate li{margin:5px 0}
.bd-rate .as{display:flex;flex-wrap:wrap;gap:6px;margin:6px 0}.bd-rate .as span{background:var(--panel2);border-radius:8px;padding:4px 10px;font-size:13px}
.bd-help{font-size:12px;color:#8d97c7}
@media(max-width:700px){.bd{padding:4px 10px 60px}.bd-pill{position:static;transform:none;flex-wrap:wrap;justify-content:center;border-radius:12px;margin:6px 8px;font-size:12px;white-space:normal}.bd-pill span{padding:5px 9px}
.bd-svg{min-height:380px;min-width:600px}.bd-cv{min-height:0}.bd-top button{padding:6px 9px;min-height:40px}.bd-top .rate{margin-left:0}.bd-strip{width:58px;padding:8px 5px}.bd-strip button{width:46px;height:46px}.bd-menu{left:8px;right:8px;width:auto}}`;
function injectCss(){const old=document.getElementById('bd-css');if(old&&old.dataset.v==='2')return;if(old)old.remove();const s=document.createElement('style');s.id='bd-css';s.dataset.v='2';s.textContent=CSS;document.head.appendChild(s)}

/* ---------- 画面 ---------- */
function render(el,lvl,hooks){
  injectCss();
  const FREE=!!lvl.free;
  const fresh=()=>({nodes:clone(lvl.start.nodes).map(n=>({n:1,...n})),edges:clone(lvl.start.edges),m:1,seq:100,traffic:FREE?{...DEF_TRAFFIC,...(lvl.traffic||{})}:undefined});
  let S=hooks.saved&&hooks.saved.nodes?clone(hooks.saved):fresh();
  if(FREE)S.traffic={...DEF_TRAFFIC,...(S.traffic||{})};
  let sel=null,selEdge=null,chaos={},cg={server:false,db:false,cold:false,bot:false},run=null,parts=[],raf=0,tab='traffic',connect=false,cfrom=null,menuOpen=false;
  let hist=[JSON.stringify(S)],hi=0;
  const view={auto:true,init:false,z:1,cx:0,cy:0,bw:1000,bh:560};
  let T=FREE?(S.goal||10):(lvl.target||1);
  const allowed=t=>FREE||(lvl.palette||[]).includes(t);
  const strip=FREE?FREE_STRIP:Object.keys(CAT).filter(t=>t!=='client'&&allowed(t));
  el.innerHTML=`<div class="bd">
   <div class="bd-head">${FREE?`<input class="bd-name" id="bd-name" value="${esc(lvl.title)}" aria-label="系统名字" maxlength="40"><p>从「用户」出发把系统搭出来：左边调流量，画布上拖组件、连线；压测页加压、拔机器，右上角「评我的设计」给评级和修法。</p>`
     :`<h2>${esc(lvl.title)}</h2><p>${esc(lvl.brief)}</p>
    <div class="bd-cls">${lvl.classes.map(c=>`<span><b>${esc(c.label)}</b> ${fmt(c.rate)}/s · 要落到 ${sinksOf(c).map(t=>CAT[t].label).join(' 或 ')}${c.async?' · 可以异步':''}${c.burst>1?` · 尖峰是平均的 ${c.burst} 倍`:''}${c.tx?' · 需要事务':''}</span>`).join('')}<span>目标：扛住 <b>×${lvl.target}</b></span>${lvl.budget?`<span>预算 <b>${money(budOf(lvl,S))}</b>/月（${CLOUD[S.cloud||'aws'].name} 价）</span>`:''}</div>
    <div class="bd-cls">${(lvl.facts||[]).map(f=>`<span>${esc(f)}</span>`).join('')}</div>`}</div>
   <div class="bd-top" id="bd-top"></div>
   <div class="bd-grid">
    <aside class="bd-left"><div class="bd-tabs" role="tablist"><button data-tab="traffic">流量</button><button data-tab="stress">压测</button><button data-tab="comp">组件</button></div><div class="bd-pane" id="bd-pane"></div><div class="bd-mini" id="bd-mini"></div></aside>
    <div class="bd-cv" id="bd-cv">
      <div class="bd-strip" id="bd-strip" aria-label="组件栏">${strip.map(t=>{const s=spec(lvl,t);return `<button data-add="${t}" ${allowed(t)?'':'disabled'} title="${esc(s.label+'：'+(s.desc||''))}" aria-label="添加${esc(s.label)}"><i style="background:${s.c}">${esc(s.sh)}</i>${esc(s.nm)}</button>`}).join('')}<button class="plus" data-menu="1" title="全部组件" aria-label="全部组件">+</button></div>
      <div class="bd-stage"><div class="bd-run" id="bd-run"></div>
        <div class="bd-scroll"><svg class="bd-svg" id="bd-svg" viewBox="0 0 1000 560" preserveAspectRatio="xMidYMid meet" role="application" aria-label="架构画布：拖动组件，从右侧圆点拉线连接"></svg></div>
        <div class="bd-pill" id="bd-pill"></div>
        <div class="bd-foot"><span>拖背景平移 · ⌘/Ctrl+滚轮或双指捏合缩放 · F 适配 · 从组件右边的圆点拉线</span><span id="bd-count"></span></div></div>
      <div class="bd-menu" id="bd-menu" hidden></div>
    </div>
   </div>
   <div class="bd-rate bd-rec" id="bd-rec" hidden></div>
   <div class="bd-rate" id="bd-rate" hidden></div>
   <div class="sb-stats" id="bd-stats"></div>
   <div class="bd-msgs" id="bd-msgs"></div>
   <div class="sb-sub"><label class="hint" for="bd-why">${FREE?'说说你为什么这么搭（每个组件解决哪个瓶颈、扛多少，带数字），交给面试官点评。':'搭完写下：你加了哪些组件、为什么这么连、每处扛多少（要带数字，比如「读 6 万/秒，缓存命中 92%，漏到库的 4,800 在单主 5,000 以内」）'}</label>
   <textarea id="bd-why" placeholder="1. …因为…\n2. …因为…\n还剩什么风险：…">${esc(hooks.draft||'')}</textarea>
   <div class="acts"><button class="go" id="bd-submit">${FREE?'请面试官点评':'交卷：评级 + 面试官看理由'}</button><button class="ghost" id="bd-reset">${FREE?'回到模板初始状态':'清空重搭'}</button></div><div id="bd-out"></div></div></div>`;
  const $=id=>el.querySelector('#'+id);
  const svg=$('bd-svg');
  const persist=()=>hooks.persist&&hooks.persist(S,$('bd-why').value);
  const commit=()=>{const m=S.m;S.m=1;const j=JSON.stringify(S);S.m=m;if(j!==hist[hi]){hist=hist.slice(0,hi+1);hist.push(j);if(hist.length>80)hist.shift();hi=hist.length-1}persist()};
  $('bd-why').addEventListener('input',persist);
  if(FREE)$('bd-name').addEventListener('change',e=>{const v=e.target.value.trim()||'我的系统';e.target.value=v;hooks.rename&&hooks.rename(v)});
  const nodeById=id=>S.nodes.find(n=>n.id===id);
  const pt=e=>{const p=svg.createSVGPoint();p.x=e.clientX;p.y=e.clientY;const q=p.matrixTransform(svg.getScreenCTM().inverse());return {x:q.x,y:q.y}};
  const geom=(a,b)=>{const x1=a.x+NW,y1=a.y+NH/2,x2=b.x,y2=b.y+NH/2;const dx=Math.max(40,Math.abs(x2-x1)/2);return [x1,y1,x1+dx,y1,x2-dx,y2,x2,y2]};
  const bez=(g,t)=>{const u=1-t;return {x:u*u*u*g[0]+3*u*u*t*g[2]+3*u*t*t*g[4]+t*t*t*g[6],y:u*u*u*g[1]+3*u*u*t*g[3]+3*u*t*t*g[5]+t*t*t*g[7]}};
  let cur=null,ev=null,L=null,drag=null;
  function fitBox(){const xs=S.nodes.map(n=>n.x),ys=S.nodes.map(n=>n.y);const x0=Math.min(...xs)-60,y0=Math.min(...ys)-60,x1=Math.max(...xs)+NW+60,y1=Math.max(...ys)+NH+100;
    const r=svg.getBoundingClientRect();const ar=r.width>50&&r.height>50?r.width/r.height:1.6;
    let w=Math.max(760,x1-x0),h=Math.max(380,y1-y0);if(w/h<ar)w=h*ar;else h=w/ar;
    view.cx=x0+w/2;view.cy=(y0+y1)/2;view.bw=w;view.bh=h;view.z=1;view.init=true}
  function setVB(){
    if(view.auto){const w=view.bw,h=view.bh;const inside=view.init&&S.nodes.every(n=>n.x>=view.cx-w/2&&n.x+NW<=view.cx+w/2&&n.y>=view.cy-h/2&&n.y+NH<=view.cy+h/2-30);if(!inside)fitBox()}
    const w=view.bw/view.z,h=view.bh/view.z;svg.setAttribute('viewBox',[view.cx-w/2,view.cy-h/2,w,h].map(v=>Math.round(v)).join(' '));
    const z=$('bd-zoom');if(z)z.textContent=Math.round(view.z*100)+'%'}
  function zoom(f,at){if(view.auto){view.auto=false}const nz=Math.max(0.3,Math.min(3,view.z*f));const k=nz/view.z;if(at){view.cx=at.x-(at.x-view.cx)/k;view.cy=at.y-(at.y-view.cy)/k}view.z=nz;setVB()}
  function draw(){
    if(FREE)T=S.goal||10;
    if(!drag||drag.kind!=='move')setVB();
    L=eff(lvl,S,cg);
    ev=evaluate(lvl,S);
    const ch=chaosMap(L,S,S.m,cg,chaos);
    cur=evalRaw(L,S,S.m,ch);cur.ch=ch;
    const util=cur.util;
    let h='<defs><marker id="bd-ar" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10z" class="bd-arrow"/></marker></defs>';
    for(const [a,b] of S.edges){const A=nodeById(a),B=nodeById(b);if(!A||!B)continue;const g=geom(A,B);const f=cur.edge[a+'>'+b]||0;const hot=(util[b]||0)>1;
      const d=`M${g[0]} ${g[1]} C${g[2]} ${g[3]},${g[4]} ${g[5]},${g[6]} ${g[7]}`;const k=a+'>'+b;
      h+=`<path d="${d}" class="be${f>0?' live':''}${hot&&f>0?' hot':''}${selEdge===k?' sel':''}" marker-end="url(#bd-ar)"/>`;
      if(f>0){const mid=bez(g,0.5);h+=`<text x="${mid.x}" y="${mid.y-8}" class="elab">${fmt(f)}/s</text>`}
      h+=`<path d="${d}" class="be-hit" data-edge="${esc(k)}"/>`}
    h+='<g id="bd-parts"></g>';
    const total=L.classes.filter(c=>!c.bot).reduce((a,c)=>a+c.rate,0)*S.m;
    for(const n of S.nodes){const s=specN(L,n);const u=util[n.id];const dead=ch[n.id]&&(n.type==='db'?!haEff(n,s):nodeN(L,cur.G.nodes[n.id],ch)<1);
      const over=!dead&&u>1;const spof=ev.spof.includes(n.id);
      const thr=(cur.load.loadR[n.id]||0)+(cur.load.loadW[n.id]||0);
      let line2='';
      if(n.type==='client')line2=fmt(total)+'/s'+(cg.bot?' + 机器人':'');
      else if(n.type==='db')line2=`${(n.shards||1)>1?n.shards+'片 ':''}${n.rep?n.rep+'副本 ':''}${n.ha?'主备 ':''}· ${fmt(thr)}/s`;
      else if(s.managed)line2=`托管 · ${fmt(thr)}/s`;
      else line2=`×${n.n||1}${ch[n.id]?'（挂1台）':''} · ${fmt(thr)}/s`;
      const uTxt=n.type==='client'?'':dead?'宕机':isFinite(u)?Math.round((u||0)*100)+'%':'宕机';
      const uCol=over||dead?'#ff6b5a':u>0.8?'#f7b955':'#5ee0a0';
      h+=`<g class="bn${sel===n.id?' sel':''}${cfrom===n.id?' cfrom':''}${over?' over':''}${spof?' spof':''}${dead?' dead':''}" data-node="${esc(n.id)}" tabindex="0" role="button" aria-label="${esc(s.label)} ${esc(uTxt)}">
        <rect class="box" x="${n.x}" y="${n.y}" width="${NW}" height="${NH}" rx="12" style="stroke:${s.c}"/>
        <circle cx="${n.x+24}" cy="${n.y+27}" r="15" fill="${s.c}"/><text class="bg" x="${n.x+24}" y="${n.y+30.5}" text-anchor="middle">${esc(s.sh)}</text>
        ${L.cloud&&SHORT[L.cloud][n.type]?`<text class="t1" x="${n.x+46}" y="${n.y+20}">${esc(s.label)}</text><text class="sv" x="${n.x+46}" y="${n.y+35}">${esc(shortSvc(L,n))}</text><text class="t2" x="${n.x+46}" y="${n.y+49}">${esc(line2)}</text>`:`<text class="t1" x="${n.x+46}" y="${n.y+24}">${esc(s.label)}</text><text class="t2" x="${n.x+46}" y="${n.y+43}">${esc(line2)}</text>`}
        ${uTxt?`<text class="u" x="${n.x+NW-10}" y="${n.y+22}" text-anchor="end" fill="${uCol}">${uTxt}</text>`:''}
        ${n.type!=='client'?`<rect x="${n.x+10}" y="${n.y+53}" width="${NW-20}" height="5" rx="2.5" class="ub"/><rect x="${n.x+10}" y="${n.y+53}" width="${Math.min(NW-20,(isFinite(u)?u||0:1)*(NW-20))}" height="5" rx="2.5" fill="${uCol}"/>`:''}
        ${spof?`<text x="${n.x+NW/2}" y="${n.y-7}" class="spt" text-anchor="middle">单点故障</text>`:''}
        ${STORE.has(n.type)?'':`<circle class="port" cx="${n.x+NW}" cy="${n.y+NH/2}" r="8" data-port="${esc(n.id)}"/>`}</g>`}
    if(S.nodes.length===1)h+=`<text x="${S.nodes[0].x}" y="${S.nodes[0].y+NH+30}" fill="#8d97c7" font-size="14">从左边组件栏拖组件过来，</text><text x="${S.nodes[0].x}" y="${S.nodes[0].y+NH+50}" fill="#8d97c7" font-size="14">再从这个圆点拉线连上 ↗</text>`;
    svg.innerHTML=h;
    parts=[];for(const [a,b] of S.edges){const f=cur.edge[a+'>'+b]||0;if(f<=0)continue;const A=nodeById(a),B=nodeById(b);if(!A||!B)continue;const g=geom(A,B);const k=Math.max(2,Math.min(9,Math.round(1+Math.log10(f+1)*1.4)));const red=(util[b]||0)>1;
      for(let i=0;i<k;i++)parts.push({g,t:i/k,v:0.25+Math.min(0.6,Math.log10(f+1)*0.07),red})}
    $('bd-parts').innerHTML=parts.map((p,i)=>`<circle r="${p.red?3.5:3}" class="pt${p.red?' r':''}" id="bdp${i}"/>`).join('');
    top();pane(false);mini();pill();stats();
    $('bd-count').textContent=`${S.nodes.length} 个组件 · ${S.edges.length} 条连线`;
  }
  function top(){
    $('bd-top').innerHTML=`<button class="run${run&&run.mode==='target'?' on':''}" data-run="target">${run&&run.mode==='target'?'■ 停':`▶ 跑起来（到 ×${mx(T)}）`}</button>
      <span class="sep"></span><button data-undo="1" ${hi>0?'':'disabled'} aria-label="撤销">↶</button><button data-redo="1" ${hi<hist.length-1?'':'disabled'} aria-label="重做">↷</button>
      <span class="sep"></span><button data-zoom="out" aria-label="缩小">−</button><span class="zm" id="bd-zoom">${Math.round(view.z*100)}%</span><button data-zoom="in" aria-label="放大">+</button><button data-fit="1">适配</button>
      <span class="sep"></span><button data-connect="1" class="${connect?'on':''}">${connect?(cfrom?'连线：再点目标':'连线：点起点'):'连线模式'}</button>
      <button class="rate" data-rate="1">评我的设计</button>`;
  }
  function mini(){$('bd-mini').className='bd-mini L'+ev.letter;$('bd-mini').innerHTML=`<b>${ev.letter}</b><span><b style="font-size:14px">${LNAME[ev.letter]}</b> ${ev.score}/100<br>撑到你流量的 ×${fmt(ev.best)}${FREE?'':` · 目标 ×${mx(T)}`}</span>`}
  function busiest(){let b=null;for(const n of S.nodes){if(n.type==='client')continue;const u=cur.util[n.id]||0;if(!b||u>b.u)b={id:n.id,u,label:specN(L,n).label}}return b}
  function pill(){const b=busiest();const ok=1-cur.errRate;
    $('bd-pill').innerHTML=`<span class="py">×${fmt(S.m)} ${scen(S.m)}</span><span class="${ok>=0.999?'pg':'pr'}">${pct(ok)} 成功</span><span class="${cur.p99<=100?'pg':cur.p99<=300?'py':'pr'}">${ok>0?ms(cur.p99):'—'} p99</span><span>${money(ev.cost)}/月</span>${b?`<span class="${b.u>1?'pr':b.u>0.8?'py':'pg'}">最忙 ${esc(b.label)} ${isFinite(b.u)?Math.round(b.u*100)+'%':'宕机'}</span>`:''}`}
  function pane(full){
    el.querySelectorAll('.bd-tabs button').forEach(b=>{b.classList.toggle('on',b.dataset.tab===tab);b.setAttribute('aria-selected',b.dataset.tab===tab)});
    const P=$('bd-pane');
    if(tab==='comp'){P.innerHTML=compHtml();return}
    if(tab==='stress'){if(full||!P.querySelector('#bd-st'))P.innerHTML=stressHtml();stressDyn();return}
    if(full||!P.querySelector('#bd-tr'))P.innerHTML=trafficHtml();trafficDyn();
  }
  const logv=(v,lo,hi)=>Math.round(1000*Math.log(v/lo)/Math.log(hi/lo));
  const unlog=(x,lo,hi)=>{const v=lo*Math.pow(hi/lo,x/1000);const p=Math.pow(10,Math.max(0,Math.floor(Math.log10(v))-1));return Math.round(v/p)*p};
  function trafficHtml(){
    if(!FREE)return `<div id="bd-tr"><h4>按哪家云算钱</h4><div class="bd-chips">${['aws','gcp'].map(k=>`<button data-cloud="${k}" class="${(S.cloud||'aws')===k?'on':''}" aria-pressed="${(S.cloud||'aws')===k}">${CLOUD[k].name}</button>`).join('')}</div><p class="hint">组件、机型、账单和预算都按这家的按需价算。点组件可以换服务、换机型。这关的预算只算机器和数据库（含 DynamoDB / SQS 这类按量的），CDN、出流量这些流量费在账单里单列、不计入预算。</p><h4>这关的流量</h4>${lvl.classes.map(c=>`<p><b>${esc(c.label)}</b> ${fmt(c.rate)}/s <span class="hint">→ ${sinksOf(c).map(t=>CAT[t].label).join(' / ')}${c.async?' · 可异步':''}${c.burst>1?` · 尖峰 ×${c.burst}`:''}${c.tx?' · 要事务':''}${c.hit!=null?` · 缓存命中 ${Math.round(c.hit*100)}%`:''}</span></p>`).join('')}
      <h4>已知条件</h4>${(lvl.facts||[]).map(f=>`<p class="hint">· ${esc(f)}</p>`).join('')}<h4>过关</h4><p class="hint">撑到 ×${lvl.target}${lvl.budget?`，月成本不超过 ${money(budOf(lvl,S))}（${CLOUD[S.cloud||'aws'].name} 价）`:''}，没有单点；模拟 B 以上 + 写出站得住的理由。</p></div>`;
    const tr=S.traffic;
    return `<div id="bd-tr"><div class="bd-recb"><h4>推荐设计 · 一键搭上去</h4><p class="hint" style="margin:0 0 8px">按下面设的流量，扛住几倍？会换掉画布上的设计（↶ 撤销能回来）。</p><div class="bd-chips">${[1,10,100,1000].map(v=>`<button data-rec="${v}">×${v}</button>`).join('')}</div></div><h4>云</h4><div class="bd-chips">${['aws','gcp'].map(k=>`<button data-cloud="${k}" class="${(S.cloud||'aws')===k?'on':''}">${CLOUD[k].name}</button>`).join('')}</div><p class="hint" style="margin:2px 0 8px">组件换成具体服务和机型，成本按公开价算（机器 + 流量 + 请求 + 存储）。</p><h4>规模</h4><div class="bd-chips">${PRESETS.map(([n,r,w])=>`<button data-preset="${r},${w}" class="${tr.reads===r&&tr.writes===w?'on':''}">${n}</button>`).join('')}</div>
      <div class="bd-sl"><label for="bd-reads">读 <b id="bd-rv"></b></label><input type="range" id="bd-reads" min="0" max="1000" value="${logv(tr.reads,10,5e6)}"><small id="bd-rd"></small></div>
      <div class="bd-sl"><label for="bd-writes">写 <b id="bd-wv"></b></label><input type="range" id="bd-writes" min="0" max="1000" value="${logv(tr.writes,1,1e6)}"><small id="bd-wd"></small></div>
      <h4>服务什么</h4>
      <div class="bd-sl"><label for="bd-media">图片和视频 <b id="bd-mv"></b></label><input type="range" id="bd-media" min="0" max="80" step="5" value="${Math.round(tr.media*100)}"><small>读里有多少是拿文件。这部分该让 CDN 来扛。</small></div>
      <div class="bd-sl"><label for="bd-hit">缓存命中率 <b id="bd-hv"></b></label><input type="range" id="bd-hit" min="50" max="99" value="${Math.round(tr.hit*100)}"><small>热点越集中越高；长尾内容站可能只有 60%。</small></div>
      <div class="bd-tg"><span>上传会存文件<small>写里约 1/5 带一个大文件</small></span><button data-trt="uploads" class="${tr.uploads?'on':''}">${tr.uploads?'开':'关'}</button></div>
      <div class="bd-tg"><span>后台任务<small>和写一样多、可以异步、尖峰 ×3</small></span><button data-trt="jobs" class="${tr.jobs?'on':''}">${tr.jobs?'开':'关'}</button></div>
      <div class="bd-tg"><span>全文搜索<small>读里 10% 是搜索</small></span><button data-trt="search" class="${tr.search?'on':''}">${tr.search?'开':'关'}</button></div></div>`;
  }
  function trafficDyn(){if(!FREE)return;const tr=S.traffic;const q=id=>$(id);if(!q('bd-rv'))return;
    q('bd-rv').textContent=fmt(tr.reads)+'/s';q('bd-rd').textContent=`一天约 ${fmt(tr.reads*86400)} 次`;q('bd-wv').textContent=fmt(tr.writes)+'/s';q('bd-wd').textContent=`一天约 ${fmt(tr.writes*86400)} 次`;
    q('bd-mv').textContent=Math.round(tr.media*100)+'%';q('bd-hv').textContent=Math.round(tr.hit*100)+'%';
    el.querySelectorAll('[data-preset]').forEach(b=>{const [r,w]=b.dataset.preset.split(',').map(Number);b.classList.toggle('on',tr.reads===r&&tr.writes===w)})}
  const MCH=[1,3,10,50,100];
  let billOpen=false;
  function stressHtml(){
    return `<div id="bd-st"><h4>流量倍数</h4><div class="bd-sl"><label for="bd-m">现在 <b id="bd-mvv"></b></label><input type="range" id="bd-m" min="0" max="1000" value="${logv(S.m,1,1000)}"></div>
      <div class="bd-chips" id="bd-mch">${[...new Set([...MCH,T])].sort((a,b)=>a-b).map(v=>`<button data-m="${v}">×${v}${v===T&&!FREE?' 目标':''}</button>`).join('')}</div>
      ${FREE?`<h4>评级目标</h4><div class="bd-chips">${[10,100,1000].map(v=>`<button data-goal="${v}" class="${T===v?'on':''}">扛住 ×${v}</button>`).join('')}</div><p class="hint">撑到这个倍数、没有单点、p99 ≤ 100ms、钱没花冤枉 → S。</p>`:''}
      <button class="bd-act hot" data-run="break" id="bd-brk">一路加压直到崩</button>
      <h4>故障演练</h4>
      <div class="bd-tg"><span>挂一台服务器<small>最忙那一层少一台</small></span><button class="bad${cg.server?' on':''}" data-cg="server">${cg.server?'已挂':'挂掉'}</button></div>
      <div class="bd-tg"><span>数据库挂了<small>最忙的主库宕机；有主备就切过去</small></span><button class="bad${cg.db?' on':''}" data-cg="db">${cg.db?'已挂':'挂掉'}</button></div>
      <div class="bd-tg"><span>缓存全冷<small>重启后每个读都打到库</small></span><button class="bad${cg.cold?' on':''}" data-cg="cold">${cg.cold?'已冷':'清空'}</button></div>
      <div class="bd-tg"><span>机器人刷量<small>额外 4 倍读，限流器能挡</small></span><button class="bad${cg.bot?' on':''}" data-cg="bot">${cg.bot?'在刷':'放进来'}</button></div>
      <p class="hint">也可以点任意组件，在「组件」页里拔掉它的一台。</p>
      <div class="bd-kpi" id="bd-kpi"></div><div class="bd-say" id="bd-say"></div>
      <button class="bd-act" data-auto="1" id="bd-auto"></button>
      ${L.cloud?`<details class="bd-billd" id="bd-billd"${billOpen?' open':''}><summary>当前设计的账单明细（${CLOUD[L.cloud].name}）</summary><div id="bd-billlive"></div></details>`:''}</div>`;
  }
  function stressDyn(){const q=id=>$(id);if(!q('bd-kpi'))return;
    if(q('bd-billlive')&&ev&&ev.bill){const h=billHtml(ev.bill,L.cloud);if(q('bd-billlive').dataset.h!==h){q('bd-billlive').innerHTML=GLK(h);q('bd-billlive').dataset.h=h}}
    q('bd-mvv').textContent=`×${fmt(S.m)} ${scen(S.m)}`;if(document.activeElement!==q('bd-m'))q('bd-m').value=logv(Math.max(1,S.m),1,1000);
    el.querySelectorAll('#bd-mch button').forEach(b=>b.classList.toggle('on',+b.dataset.m===S.m));
    q('bd-brk').textContent=run&&run.mode==='break'?'■ 停':'一路加压直到崩';
    el.querySelectorAll('[data-cg]').forEach(b=>{const k=b.dataset.cg;b.classList.toggle('on',cg[k]);b.textContent=cg[k]?{server:'已挂',db:'已挂',cold:'已冷',bot:'在刷'}[k]:{server:'挂掉',db:'挂掉',cold:'清空',bot:'放进来'}[k]});
    const b=busiest();const ok=1-cur.errRate;
    q('bd-kpi').innerHTML=`<div class="${ok>=0.999?'ok':ok>=0.95?'mid':'bad'}"><b>${pct(ok)}</b><span>请求成功</span></div><div class="${cur.p99<=100?'ok':cur.p99<=300?'mid':'bad'}"><b>${ms(cur.p99)}</b><span>p99 延迟（目标 100ms）</span></div>
      <div class="${!b?'':b.u>1?'bad':b.u>0.8?'mid':'ok'}"><b>${b?(isFinite(b.u)?Math.round(b.u*100)+'%':'宕机'):'—'}</b><span>最忙：${b?esc(b.label):'—'}</span></div><div><b>${money(ev.cost)}</b><span>每月成本</span></div>`;
    const over=Object.entries(cur.util).filter(([,u])=>u>1);
    let say;
    if(cur.unrouted>1e-6)say='有请求无处可去：从用户出发还连不到存储。';
    else if(over.length)say=`×${fmt(S.m)} 扛不住：${over.map(([id,u])=>`${specN(L,nodeById(id)).label} ${isFinite(u)?Math.round(u*100)+'%':'宕机'}`).join('、')}，${pct(cur.errRate)} 的请求失败。`;
    else say=`×${fmt(S.m)} 扛得住。最忙的是${b?b.label:'—'}，${b?Math.round(b.u*100):0}%。`;
    if(cg.bot)say+=cur.blocked>0?` 限流器挡掉了 ${fmt(cur.blocked)}/s 机器人流量。`:' 机器人流量全打到了后端——前面没有限流器。';
    q('bd-say').textContent=say;q('bd-auto').textContent=`自动扩容到 ×${fmt(S.m)}`;
  }
  function compHtml(){
    if(selEdge){const [a,b]=selEdge.split('>');const A=nodeById(a),B=nodeById(b);if(!A||!B){selEdge=null;return compHtml()}return `<h4>连线</h4><p>${esc(specN(L,A).label)} → ${esc(specN(L,B).label)}</p><p>现在流过 <b>${fmt(cur.edge[selEdge]||0)}/s</b></p><button class="bd-del" data-deledge="1">删除这条连线</button>`}
    const n=sel&&nodeById(sel);
    if(!n)return `<h4>怎么玩</h4><p>1. 从画布左边的组件栏把组件拖上来（点一下也行；「+」里有全部组件，可以搜）。</p><p>2. 从组件右边的圆点拉线到下一个组件；手机上用顶栏的「连线模式」点两下。</p><p>3. 点「▶ 跑起来」或去「压测」页加压，看请求粒子往哪流、谁先变红。</p><p>4. 点组件在这里加台数、配副本/分片/主备、拔掉一台。</p><p class="hint">评级看：撑到多少倍、单点故障、延迟、成本${FREE?'':'（预算）'}、有没有引入风险。</p>`;
    const s=specN(L,n);const u=cur.util[n.id]||0;
    const others=S.nodes.filter(o=>o.id!==n.id&&o.type!=='client');
    const linked=b=>S.edges.some(e=>e[0]===n.id&&e[1]===b);
    let cfg='';
    if(n.type==='db'&&s.spanner){
      cfg=`<div class="bd-row2"><span>节点数</span><div class="stepper"><button data-k="shards" data-d="-1" aria-label="减少节点">−</button><b>${n.shards||1}</b><button data-k="shards" data-d="1" aria-label="增加节点">+</button></div></div>
        <p class="hint">每个节点：读 ${fmt(s.capR)}/s、写 ${fmt(s.capW)}/s，${money(s.cost)}/月。读写都靠加节点扩，自带多副本高可用，不用另开主备和只读副本。</p>
        <p>现在：读 ${fmt(cur.load.loadR[n.id]||0)}/s / ${fmt(capOf(L,n).r)} · 写 ${fmt(cur.load.loadW[n.id]||0)}/s / ${fmt(capOf(L,n).w)}</p>`;
    }else if(n.type==='db'){
      cfg=`<div class="bd-row2"><span>分片</span><div class="stepper"><button data-k="shards" data-d="-1" aria-label="减少分片">−</button><b>${n.shards||1}</b><button data-k="shards" data-d="1" aria-label="增加分片">+</button></div></div>
        <div class="bd-row2"><span>每片只读副本</span><div class="stepper"><button data-k="rep" data-d="-1" aria-label="减少副本">−</button><b>${n.rep||0}</b><button data-k="rep" data-d="1" aria-label="增加副本">+</button></div></div>
        <div class="bd-row2"><span>主备切换</span><button class="tog${n.ha?' on':''}" data-ha="1">${n.ha?'已开':'没开'}</button></div>
        <p class="hint">每片：读 ${fmt(s.capR)}/s（每加一个副本再加 ${fmt(s.capR)}）、写 ${fmt(s.capW)}/s。主 ${money(s.cost)}，副本 ${money(s.repCost)}，备用 ${money(s.cost)}。</p>
        <p>现在：读 ${fmt(cur.load.loadR[n.id]||0)}/s / ${fmt(capOf(L,n).r)} · 写 ${fmt(cur.load.loadW[n.id]||0)}/s / ${fmt(capOf(L,n).w)}</p>`;
    }else if(n.type!=='client'&&!s.managed){
      cfg=`<div class="bd-row2"><span>台数</span><div class="stepper"><button data-k="n" data-d="-1" aria-label="减少台数">−</button><b>×${n.n||1}</b><button data-k="n" data-d="1" aria-label="增加台数">+</button><button data-k="n" data-d="x2">×2</button></div></div>
        <p class="hint">单台 ${fmt(s.cap)}/s · ${money(s.cost)}/台 · 最多 ${s.max} 台${n.type==='cache'?` · 命中率约 ${Math.round(((FREE?S.traffic.hit:s.hit)||0)*100)}%`:''}</p>
        <p>现在负载 <b>${fmt((cur.load.loadR[n.id]||0)+(cur.load.loadW[n.id]||0))}/s</b>，${isFinite(u)?Math.round(u*100)+'%':'宕机'}</p>`;
    }else if(s.managed){cfg=`<p>现在负载 <b>${fmt((cur.load.loadR[n.id]||0)+(cur.load.loadW[n.id]||0))}/s</b>${s.cap<1e7?` / 上限 ${fmt(s.cap)}/s`:''}</p>${n.type==='rl'&&cur.blocked?`<p>挡掉机器人 ${fmt(cur.blocked)}/s</p>`:''}`}
    const cl=L.cloud,cc=cl&&CLOUD[cl][n.type];
    const svcBox=cc?`<div class="bd-recb" style="margin:8px 0"><b>${esc(CLOUD[cl].name)} · ${esc(s.svcName||cc.svc)}</b><p class="hint" style="margin:4px 0">${esc(s.itName?`${s.itName} · ${s.itSpec}`:s.specTxt||cc.spec)}</p>${cc.os&&!s.usage&&!s.spanner&&(!s.svcName||s.svcName===cc.svc)?`<p class="hint" style="margin:4px 0">系统 / 磁盘：${esc(cc.os)}</p>`:''}<p class="hint" style="margin:4px 0">价格：${s.usage?'按用量计费，看「压测」页的账单明细':s.spanner?`约 ${money(s.cost)}/节点·月（$0.90/小时 + 500 GB × $0.30）`:`${esc(s.itName&&!s.managed?'按这个机型':cc.how)}${s.cost?` → 约 ${money(s.cost)}/${s.managed?'月':n.type==='db'?'实例·月':'台·月'}`:''}`}</p>${s.svcDesc?`<p class="hint" style="margin:4px 0">${esc(s.svcDesc)}</p>`:''}</div>`:'';
    const VL=cl&&VARS[cl][n.type],ITL=cl&&!s.managed&&!s.noIt&&IT[cl][n.type==='worker'?'api':n.type];
    const curSC=cl&&n.type==='blob'?(SC[cl].find(y=>y[0]===n.sc)||SC[cl][0]):null;
    const choose=(VL&&VL.length>1?`<p style="margin:10px 0 4px"><b>换成哪个服务</b></p><div class="bd-chips">${VL.map(v=>`<button data-var="${v[0]}" class="${varOf(cl,n)[0]===v[0]?'on':''}" aria-pressed="${varOf(cl,n)[0]===v[0]}">${esc(v[1])}</button>`).join('')}</div>`:'')
      +(ITL?`<p style="margin:10px 0 4px"><b>机型</b></p><div class="bd-chips">${ITL.map(d=>`<button data-it="${esc(d[0])}" class="${itOf(cl,n)[0]===d[0]?'on':''}" aria-pressed="${itOf(cl,n)[0]===d[0]}" title="${esc(d[1])}">${esc(d[0])}</button>`).join('')}</div><p class="hint">${esc(itOf(cl,n)[1])} · 容量是默认机型的 ×${itOf(cl,n)[2]} · ${money(s.cost)}/${n.type==='db'?'实例':'台'}·月。大机型少开几台、小机型多开几台，看哪个总价低。</p>`:'')
      +(curSC?`<p style="margin:10px 0 4px"><b>存储类别</b></p><div class="bd-chips">${SC[cl].map(x=>`<button data-sc="${x[0]}" class="${curSC[0]===x[0]?'on':''}" aria-pressed="${curSC[0]===x[0]}">${esc(x[1])}</button>`).join('')}</div><p class="hint">${esc(curSC[2])}。账单按保留 12 个月、约 20% 的读打到旧文件算。</p>`:'');
    return `<h4>${esc(s.label)}</h4><p class="hint">${FREE?GLK(esc(s.desc||'流量从这里进来。')):esc(s.desc||'流量从这里进来。')}</p>${GLK(svcBox)}${GLK(choose)}${cfg}
      ${STORE.has(n.type)?'':`<p style="margin-top:12px"><b>连到</b></p><div class="bd-lk">${others.map(o=>`<button class="${linked(o.id)?'on':''}" data-link="${esc(o.id)}">${esc(specN(L,o).label)}${S.nodes.filter(x=>x.type===o.type).length>1?' '+esc(o.id):''}</button>`).join('')||'<span class="hint">先放几个组件</span>'}</div>`}
      ${n.type!=='client'&&!s.managed?`<div class="bd-row2"><span>宕机测试</span><button class="tog${chaos[n.id]?' on':''}" data-chaos="1">${chaos[n.id]?(n.type==='db'?'主库已挂':'已拔掉一台'):(n.type==='db'?'把主库拔掉':'拔掉一台')}</button></div>`:''}
      ${n.type!=='client'?`<button class="bd-del" data-delnode="1">删除这个组件</button>`:''}`;
  }
  function stats(){
    const R=ev;
    const st=(v,k,sub,cls)=>`<div class="stt ${cls==='ok'?'ok':cls==='bad'?'bad':'L'+cls}"><b>${esc(v)}</b><span>${esc(k)}</span><small>${esc(sub)}</small></div>`;
    $('bd-stats').innerHTML=st(R.letter,'当前评级',`${R.score}/100 · ${LNAME[R.letter]}`,R.letter)+st('×'+fmt(R.best),'撑到',FREE?'你设定流量的倍数':`目标 ×${R.target}`,R.best>=R.target?'ok':'bad')
      +st(money(R.cost),'月成本',FREE?(R.waste?`按 ×${mx(T)} 扩容只要 ${money(R.waste)}`:`${CLOUD[S.cloud||'aws'].name} · 机器 ${money(R.bill.machine)} + 用量 ${money(R.bill.usage)}`):lvl.budget?`预算 ${money(budOf(lvl,S))}（${CLOUD[S.cloud||'aws'].name} 价，只算机器和数据库）${R.bill&&R.bill.usage>R.cost-R.bill.machine+1?` · 流量费另约 ${money(R.bill.usage-(R.cost-R.bill.machine))} 不计入`:''}`:'',FREE?(R.waste?'bad':'ok'):R.cost<=(budOf(lvl,S)||Infinity)?'ok':'bad')+st(R.spof.length,'单点故障',R.spof.map(id=>specN(L,nodeById(id)).label).join('、')||'无',R.spof.length?'bad':'ok');
    const msgs=[];
    for(const c of L.classes)if(!c.bot&&cur.unr[c.id]>1e-6)msgs.push(['e',`「${c.label}」请求无处可去：从用户出发找不到能落到 ${sinksOf(c).map(t=>CAT[t].label).join(' / ')} 的路${c.kind==='write'&&S.nodes.some(n=>n.type==='cache')?'（缓存不转发写，服务要直连存储）':''}${c.kind!=='write'&&c.kind!=='upload'&&!c.async&&S.nodes.some(n=>n.type==='queue')?'（队列只接可以异步的写）':''}。`]);
    const direct=Object.values(cur.G.nodes).filter(n=>n.direct&&(n.n||1)>1&&['api','worker','search'].includes(n.type));
    if(direct.length)msgs.push(['e',`用户直连 ${direct.map(n=>specN(L,n).label).join('、')}：没有负载均衡，DNS 只指向其中一台，多开的台数用不上。`]);
    const orphan=S.nodes.filter(n=>n.type!=='client'&&!cur.used.has(n.id));
    {const fsn=S.nodes.filter(n=>n.type==='fs');
     if(fsn.some(n=>(cur.load.loadW[n.id]||0)>0))msgs.push(['w',`用户上传存进了共享文件系统（${L.cloud==='gcp'?'Filestore':'EFS'}）：${L.cloud==='gcp'?'Filestore 按开通容量收、最少 1 TiB':'EFS 每 GB 每月 $0.30，是 S3 的 13 倍'}，而且 CDN 不能直接从它回源、客户端也拿不到预签名 URL。共享盘适合「多台机器读写同一批文件」，用户上传放对象存储。`]);
     if(S.edges.some(([a,b])=>nodeById(a)&&nodeById(b)&&nodeById(a).type==='cdn'&&nodeById(b).type==='fs'))msgs.push(['e','CDN 不能直接回源 EFS / Filestore：它们是挂在服务器上的 NFS 目录，不是 HTTP 服务。要么中间隔一层服务器，要么换对象存储。'])}
    if(orphan.length)msgs.push(['w',`没接进流量的组件（照样收钱）：${orphan.map(n=>specN(L,n).label).join('、')}`]);
    for(const r of R.risks)msgs.push(['w','引入的风险：'+r]);
    if(!FREE&&R.cost>(budOf(lvl,S)||Infinity))msgs.push(['w',`超预算 ${money(R.cost-budOf(lvl,S))}。`]);
    $('bd-msgs').innerHTML=msgs.map(([c,t])=>`<p class="${c}">${esc(t)}</p>`).join('');
  }
  function applyRec(m){
    stopRun();const rec=window.Builder.recommend(lvl,S,m);const box=$('bd-rec');box.hidden=false;
    if(!rec.ok||!rec.regions){const L0=eff(lvl,{...S,goal:m},null);const tot=L0.classes.reduce((a,c)=>a+c.rate,0)*m;
      box.className='bd-rate bd-rec';box.innerHTML=`<div class="hd"><div><h3>×${mx(m)} 超出这个沙盘能画的范围</h3><p class="hint" style="margin:4px 0 0">×${mx(m)} 时每秒 ${fmt(tot)} 个请求，30 个区域都分不下。全世界最大的网站峰值也就千万级/秒——先确认题目的数字对不对，或者把流量调小、选小一点的倍数。</p></div><button class="ghost" data-closerec="1" style="margin-left:auto">收起</button></div>`;
      return box.scrollIntoView({behavior:'smooth',block:'nearest'})}
    const keep=S.traffic,kc=S.cloud;S=rec.S;S.traffic=keep;S.cloud=kc;S.goal=rec.m;S.m=1;$('bd-rate').hidden=true;
    sel=null;selEdge=null;chaos={};cg={server:false,db:false,cold:false,bot:false};view.auto=true;view.init=false;
    draw();commit();pane(true);
    const N=window.Builder.recNotes(lvl,{...rec,S});const e=N.ev;
    box.className='bd-rate bd-rec L'+e.letter;
    box.innerHTML=GLK(`<div class="hd"><span class="L">${e.letter}</span><div><h3>推荐设计 · 扛住 ×${mx(rec.full)}${rec.regions>1?`（${rec.regions} 个区域）`:''}</h3><p class="hint" style="margin:4px 0 0">${rec.regions>1?'画的是其中一个区域 · ':''}${S.nodes.length} 个组件 · 月成本 ${money(e.cost)}${rec.regions>1?`（全部区域约 ${money(e.cost*rec.regions)}）`:''} · ×1 时 p99 ${ms(e.R1.p99)} · ${e.score}/100</p></div><button class="ghost" data-closerec="1" style="margin-left:auto">收起</button></div>
      <h4 style="margin:12px 0 0">为什么这么搭</h4><dl>${N.out.map(([k,v])=>`<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join('')}</dl>
      ${N.tip?`<p><b>成本</b>：${esc(N.tip)}</p>`:''}
      ${N.next.over.length?`<p><b>再往上</b>：${rec.regions>1?'这个区域':''}流量到 ×${fmt(N.next.m)} 时先撑不住的是 ${N.next.over.map(esc).join('、')}——面试官追问「再涨十倍怎么办」就从这里答。</p>`:''}
      <p class="hint">画布现在是平常日（×1）。点「▶ 跑起来（到 ×${mx(rec.m)}）」看流量一路涨上去它怎么扛；去压测页拔机器、清缓存试试它的韧性。这是参考答案之一，写理由时用你自己的话说清每个组件扛多少。</p>${e.bill?billHtml(e.bill,S.cloud||'aws'):''}`);
    box.scrollIntoView({behavior:'smooth',block:'nearest'});
  }
  function rate(){
    const D=diagnose(lvl,S,ev);const box=$('bd-rate');box.hidden=false;box.className='bd-rate L'+ev.letter;
    const b=D.brk;
    box.innerHTML=`<div class="hd"><span class="L">${ev.letter}</span><div><h3>${LNAME[ev.letter]} · ${ev.score}/100</h3><p class="hint" style="margin:4px 0 0">撑到你流量的 <b>×${fmt(ev.best)}</b>${FREE?`（×${mx(T)} 拿满）`:`，目标 ×${mx(T)}`} · 月成本 ${money(ev.cost)} · 单点 ${ev.spof.length} 个 · ×1 时 p99 ${ms(ev.R1.p99)}</p></div><button class="ghost" data-closerate="1" style="margin-left:auto">收起</button></div>
      ${b.over.length?`<div class="brk"><b>×${fmt(b.m)} 时崩了</b> — ${b.over.slice(0,3).map(o=>`${esc(o.label)} 到 ${isFinite(o.u)?Math.round(o.u*100)+'%':'宕机'}`).join('、')} · ${pct(b.err)} 的请求失败</div>`:''}
      <h4 style="margin:12px 0 4px">按优先级的修法</h4>${D.fixes.length?`<ol>${D.fixes.map(f=>`<li>${esc(f)}</li>`).join('')}</ol>`:'<p>没什么要修的了。试试压测页的故障演练。</p>'}
      ${D.auto.length?`<h4 style="margin:12px 0 4px">按 ×${fmt(Math.max(b.m,T))} 自动扩容会这么改</h4><div class="as">${D.auto.map(x=>`<span>${esc(x)}</span>`).join('')}</div><button class="bd-act" data-autorate="${Math.max(b.m,T)}" style="width:auto">照这个扩容</button>`:''}
      <p class="hint" style="margin-top:10px">自动扩容只加台数，不会帮你改架构（加缓存、CDN、队列、换库这些要你自己想）。</p>${FREE&&ev.bill?billHtml(ev.bill,S.cloud||'aws'):''}`;if(FREE)box.innerHTML=GLK(box.innerHTML);
    box.scrollIntoView({behavior:'smooth',block:'nearest'});
  }
  function anim(ts){
    if(!el.isConnected){cancelAnimationFrame(raf);return}
    const now=ts/1000;const dt=Math.min(0.05,now-(anim.last||now));anim.last=now;
    for(let i=0;i<parts.length;i++){const p=parts[i];p.t=(p.t+dt*p.v)%1;const q=bez(p.g,p.t);const c=svg.querySelector('#bdp'+i);if(c){c.setAttribute('cx',q.x);c.setAttribute('cy',q.y)}}
    raf=requestAnimationFrame(anim);
  }
  /* 交互 */
  const freeSpot=()=>{for(let x=240;x<1400;x+=220)for(let y=60;y<560;y+=100)if(!S.nodes.some(n=>Math.abs(n.x-x)<NW+20&&Math.abs(n.y-y)<NH+20))return {x,y};return {x:420,y:250}};
  function addNode(t,p){if(!allowed(t))return;const s=spec(L||lvl,t);const id=t+(++S.seq);const q=p||freeSpot();
    const n={id,type:t,x:Math.round(q.x),y:Math.round(q.y),n:s.min||1};if(t==='db'){n.shards=1;n.rep=0;n.ha=false}
    S.nodes.push(n);sel=id;selEdge=null;tab='comp';closeMenu();draw();commit();pane(true)}
  function addEdge(a,b){const B=nodeById(b),A=nodeById(a);if(!A||!B||a===b||B.type==='client'||STORE.has(A.type))return false;if(S.edges.some(x=>x[0]===a&&x[1]===b))return false;S.edges.push([a,b]);return true}
  function menuHtml(q){q=(q||'').trim().toLowerCase();
    return MENU.map(([cat,ts])=>{const items=ts.filter(t=>{const s=CAT[t];return !q||(s.label+s.sh+(s.desc||'')).toLowerCase().includes(q)});if(!items.length)return '';
      return `<h5>${cat}</h5>${items.map(t=>{const s=spec(lvl,t);return `<button data-add="${t}" ${allowed(t)?'':'disabled'}><i style="background:${s.c}">${esc(s.sh)}</i><span>${esc(s.label)} <small>${s.managed?'托管':money(s.cost)+'/台'} · ${esc((s.desc||'').slice(0,34))}${(s.desc||'').length>34?'…':''}</small></span></button>`}).join('')}`}).join('')||'<p class="ft">没有匹配的组件</p>'}
  function openMenu(){menuOpen=true;const m=$('bd-menu');m.hidden=false;m.innerHTML=`<input id="bd-q" placeholder="搜组件：缓存、队列、CDN…" aria-label="搜索组件"><div id="bd-ml">${menuHtml('')}</div><p class="ft">点一下添加，或直接拖到画布上${FREE?'':'；灰色的是这关用不上的'}</p>`;
    const q=$('bd-q');q.focus();q.addEventListener('input',()=>{$('bd-ml').innerHTML=menuHtml(q.value)})}
  function closeMenu(){menuOpen=false;$('bd-menu').hidden=true}
  // 组件栏 / 菜单：按下后拖到画布
  const startPal=e=>{const b=e.target.closest('button[data-add]');if(!b||b.disabled)return;e.preventDefault();const t=b.dataset.add;drag={kind:'pal',t,sx:e.clientX,sy:e.clientY,moved:false};
    const s=spec(lvl,t);const ghost=document.createElement('div');ghost.textContent=s.label;ghost.style.cssText=`position:fixed;left:${e.clientX}px;top:${e.clientY}px;pointer-events:none;z-index:99;background:#111a40;color:#eef1ff;border:2px solid ${s.c};border-radius:12px;padding:10px 14px;font-size:14px;transform:translate(-50%,-50%);opacity:.92`;document.body.appendChild(ghost);drag.ghost=ghost};
  $('bd-strip').addEventListener('pointerdown',startPal);$('bd-menu').addEventListener('pointerdown',startPal);
  const onMove=e=>{if(!drag||drag.kind!=='pal')return;if(Math.hypot(e.clientX-drag.sx,e.clientY-drag.sy)>6)drag.moved=true;drag.ghost.style.left=e.clientX+'px';drag.ghost.style.top=e.clientY+'px'};
  const onUp=e=>{if(!drag||drag.kind!=='pal')return;const d=drag;drag=null;d.ghost.remove();if(!el.isConnected){removeEventListener('pointermove',onMove);removeEventListener('pointerup',onUp);return}
    const r=svg.getBoundingClientRect();const inside=e.clientX>=r.left&&e.clientX<=r.right&&e.clientY>=r.top&&e.clientY<=r.bottom;
    if(!d.moved)addNode(d.t);else if(inside){const p=pt(e);addNode(d.t,{x:p.x-NW/2,y:p.y-NH/2})}};
  addEventListener('pointermove',onMove);addEventListener('pointerup',onUp);
  svg.addEventListener('pointerdown',e=>{
    if(menuOpen)closeMenu();
    const port=e.target.closest('[data-port]');const g=e.target.closest('[data-node]');const ed=e.target.closest('[data-edge]');
    if(connect&&g){e.preventDefault();const id=g.dataset.node;if(!cfrom){if(STORE.has(nodeById(id).type))return;cfrom=id;draw()}else{if(addEdge(cfrom,id)){commit()}cfrom=null;draw()}return}
    if(port){e.preventDefault();svg.setPointerCapture(e.pointerId);drag={kind:'link',from:port.dataset.port};const p=pt(e);const tmp=document.createElementNS('http://www.w3.org/2000/svg','line');const A=nodeById(drag.from);tmp.setAttribute('x1',A.x+NW);tmp.setAttribute('y1',A.y+NH/2);tmp.setAttribute('x2',p.x);tmp.setAttribute('y2',p.y);tmp.setAttribute('class','bd-temp');svg.appendChild(tmp);drag.tmp=tmp;return}
    if(g){e.preventDefault();svg.setPointerCapture(e.pointerId);const n=nodeById(g.dataset.node);const p=pt(e);drag={kind:'move',id:n.id,ox:p.x-n.x,oy:p.y-n.y,moved:false,sx:p.x,sy:p.y};return}
    if(ed){selEdge=ed.dataset.edge;sel=null;tab='comp';draw();pane(true);return}
    if(e.pointerType==='mouse'){svg.setPointerCapture(e.pointerId);drag={kind:'pan',sx:e.clientX,sy:e.clientY,cx:view.cx,cy:view.cy,moved:false};return}
    sel=null;selEdge=null;draw();
  });
  svg.addEventListener('pointermove',e=>{if(!drag)return;
    if(drag.kind==='pan'){const r=svg.getBoundingClientRect();const k=(view.bw/view.z)/r.width;const dx=e.clientX-drag.sx,dy=e.clientY-drag.sy;if(Math.hypot(dx,dy)>4){drag.moved=true;svg.classList.add('panning')}if(!drag.moved)return;view.auto=false;view.cx=drag.cx-dx*k;view.cy=drag.cy-dy*k;setVB();return}
    const p=pt(e);
    if(drag.kind==='link'){drag.tmp.setAttribute('x2',p.x);drag.tmp.setAttribute('y2',p.y)}
    else if(drag.kind==='move'){if(Math.hypot(p.x-drag.sx,p.y-drag.sy)>4)drag.moved=true;if(!drag.moved)return;const n=nodeById(drag.id);n.x=Math.round(p.x-drag.ox);n.y=Math.round(p.y-drag.oy);draw()}});
  svg.addEventListener('pointerup',e=>{if(!drag)return;const d=drag;drag=null;svg.classList.remove('panning');
    if(d.kind==='pan'){if(!d.moved){sel=null;selEdge=null;draw();pane(true)}return}
    if(d.kind==='link'){d.tmp.remove();const p=pt(e);const tgt=S.nodes.find(n=>p.x>=n.x&&p.x<=n.x+NW&&p.y>=n.y&&p.y<=n.y+NH);
      if(tgt&&addEdge(d.from,tgt.id))commit();draw();return}
    if(d.kind==='move'){if(!d.moved){sel=d.id;selEdge=null;tab='comp'}draw();pane(true);if(d.moved)commit()}});
  svg.addEventListener('wheel',e=>{if(!e.ctrlKey&&!e.metaKey)return;e.preventDefault();zoom(e.deltaY<0?1.12:1/1.12,pt(e))},{passive:false});
  el.addEventListener('keydown',e=>{const tg=e.target.tagName;const typing=tg==='TEXTAREA'||tg==='INPUT';
    const g=e.target.closest&&e.target.closest('[data-node]');if(g&&(e.key==='Enter'||e.key===' ')){e.preventDefault();sel=g.dataset.node;selEdge=null;tab='comp';draw();pane(true)}
    if(e.key==='Escape'){if(menuOpen)closeMenu();if(connect){connect=false;cfrom=null;draw()}}
    if(typing)return;
    if(e.key==='f'||e.key==='F'){view.auto=true;view.init=false;setVB()}
    if((e.metaKey||e.ctrlKey)&&e.key.toLowerCase()==='z'){e.preventDefault();e.shiftKey?redo():undo();return}
    if(e.key==='Delete'||e.key==='Backspace'){if(selEdge){delEdge()}else if(sel&&nodeById(sel)&&nodeById(sel).type!=='client'){delNode()}}});
  function undo(){if(hi<=0)return;hi--;const m=S.m;S=JSON.parse(hist[hi]);S.m=m;sel=null;selEdge=null;draw();pane(true);persist()}
  function redo(){if(hi>=hist.length-1)return;hi++;const m=S.m;S=JSON.parse(hist[hi]);S.m=m;sel=null;selEdge=null;draw();pane(true);persist()}
  function delEdge(){S.edges=S.edges.filter(x=>x[0]+'>'+x[1]!==selEdge);selEdge=null;draw();pane(true);commit()}
  function delNode(){S.nodes=S.nodes.filter(n=>n.id!==sel);S.edges=S.edges.filter(x=>x[0]!==sel&&x[1]!==sel);delete chaos[sel];sel=null;draw();pane(true);commit()}
  el.addEventListener('input',e=>{const t=e.target;if(!t.id)return;
    if(t.id==='bd-m'){stopRun();S.m=+unlog(+t.value,1,1000).toPrecision(2);if(S.m<1)S.m=1;draw();return}
    if(!FREE)return;const tr=S.traffic;
    if(t.id==='bd-reads')tr.reads=Math.max(10,unlog(+t.value,10,5e6));else if(t.id==='bd-writes')tr.writes=Math.max(1,unlog(+t.value,1,1e6));
    else if(t.id==='bd-media')tr.media=+t.value/100;else if(t.id==='bd-hit')tr.hit=+t.value/100;else return;
    draw()});
  el.addEventListener('change',e=>{if(['bd-reads','bd-writes','bd-media','bd-hit'].includes(e.target.id))commit()});
  el.addEventListener('click',e=>{
    const t=e.target.closest('button');if(!t||!el.contains(t)||t.dataset.add)return;
    if(t.dataset.tab){tab=t.dataset.tab;return pane(true)}
    if(t.dataset.menu){return menuOpen?closeMenu():openMenu()}
    if(t.dataset.m){stopRun();S.m=+t.dataset.m;return draw()}
    if(t.dataset.run){return run?stopRun(true):startRun(t.dataset.run)}
    if(t.dataset.undo)return undo();if(t.dataset.redo)return redo();
    if(t.dataset.zoom)return zoom(t.dataset.zoom==='in'?1.2:1/1.2);
    if(t.dataset.fit){view.auto=true;view.init=false;return setVB()}
    if(t.dataset.connect){connect=!connect;cfrom=null;return draw()}
    if(t.dataset.rate)return rate();
    if(t.dataset.rec)return applyRec(+t.dataset.rec);
    if(t.dataset.cloud){S.cloud=t.dataset.cloud;pane(true);draw();return commit()}
    if(t.dataset.goal){S.goal=+t.dataset.goal;draw();pane(true);return commit()}
    if(t.dataset.closerec){$('bd-rec').hidden=true;return}
    if(t.dataset.closerate){$('bd-rate').hidden=true;return}
    if(t.dataset.cg){cg[t.dataset.cg]=!cg[t.dataset.cg];return draw()}
    if(t.dataset.auto||t.dataset.autorate){const m=t.dataset.autorate?+t.dataset.autorate:S.m;S=Object.assign(autoSize(eff(lvl,S,null),S,m).S,{m:S.m});draw();commit();if(t.dataset.autorate)rate();return}
    if(t.dataset.preset){const [r,w]=t.dataset.preset.split(',').map(Number);S.traffic.reads=r;S.traffic.writes=w;pane(true);draw();return commit()}
    if(t.dataset.trt){const k=t.dataset.trt;S.traffic[k]=!S.traffic[k];pane(true);draw();return commit()}
    if(t.dataset.deledge)return delEdge();
    if(t.dataset.delnode)return delNode();
    if(t.dataset.chaos){chaos[sel]=!chaos[sel];return draw()}
    if(t.dataset.ha){const n=nodeById(sel);n.ha=!n.ha;draw();return commit()}
    if(t.dataset.link){const b=t.dataset.link;const i=S.edges.findIndex(x=>x[0]===sel&&x[1]===b);if(i>=0)S.edges.splice(i,1);else addEdge(sel,b);draw();return commit()}
    if(t.closest&&t.closest('#bd-billd summary')){billOpen=!$('bd-billd').open}
    if(t.dataset.var&&sel){const n=nodeById(sel);n.v=t.dataset.var;delete n.it;const s=specN(L,n);if(s.managed)n.n=1;else if(s.min)n.n=Math.max(n.n||1,s.min);if(s.spanner)n.rep=0;draw();return commit()}
    if(t.dataset.it&&sel){const n=nodeById(sel);n.it=t.dataset.it;draw();return commit()}
    if(t.dataset.sc&&sel){const n=nodeById(sel);n.sc=t.dataset.sc;draw();return commit()}
    if(t.dataset.k){const n=nodeById(sel);const s=specN(L,n);const k=t.dataset.k;
      if(k==='n'){const v=t.dataset.d==='x2'?(n.n||1)*2:(n.n||1)+(+t.dataset.d);n.n=Math.max(s.min||1,Math.min(s.max||1,v))}
      if(k==='shards')n.shards=Math.max(1,Math.min(s.maxShards,(n.shards||1)+(+t.dataset.d)));
      if(k==='rep')n.rep=Math.max(0,Math.min(s.maxRep,(n.rep||0)+(+t.dataset.d)));
      draw();return commit()}
    if(t.id==='bd-reset'){stopRun();const keep=FREE?S.traffic:null;S=fresh();if(keep&&!lvl.traffic)S.traffic=keep;sel=null;selEdge=null;chaos={};cg={server:false,db:false,cold:false,bot:false};view.auto=true;view.init=false;draw();pane(true);return commit()}
    if(t.id==='bd-submit')return submit();
  });
  document.addEventListener('pointerdown',e=>{if(menuOpen&&el.isConnected&&!e.target.closest('#bd-menu')&&!e.target.closest('[data-menu]'))closeMenu()});
  function startRun(mode){
    const steps=mode==='break'?STEPS.slice():STEPS.filter(x=>x<=T);if(mode!=='break'&&steps[steps.length-1]!==T)steps.push(T);
    run={mode,i:0,steps,first:null};
    const tick=()=>{if(!run)return;S.m=run.steps[run.i];draw();
      const over=Object.entries(cur.util).filter(([,u])=>u>1).sort((a,b)=>b[1]-a[1]);
      if(!run.first&&(over.length||cur.unrouted>1e-6))run.first={m:S.m,who:over.length?over.slice(0,2).map(([id,u])=>`${specN(L,nodeById(id)).label} 到 ${isFinite(u)?Math.round(u*100)+'%':'宕机'}`).join('、'):'有请求无处可去',err:cur.errRate};
      $('bd-run').textContent=run.first?`×${fmt(run.first.m)} 时崩了 — ${run.first.who} · ${pct(run.first.err)} 请求失败`:`×${fmt(S.m)} ${scen(S.m)} · 一切正常`;
      if(run.mode==='break'&&run.first)return stopRun(false);
      run.i++;if(run.i>=run.steps.length)return stopRun(false)};
    tick();if(run)run.t=setInterval(tick,mode==='break'?600:750);draw();
  }
  function stopRun(manual){if(!run)return;clearInterval(run.t);const f=run.first,mode=run.mode;run=null;
    if(manual===false)$('bd-run').textContent=f?`×${fmt(f.m)} 时崩了 — ${f.who} · ${pct(f.err)} 请求失败。点「评我的设计」看怎么修。`:mode==='break'?'一路加到 ×1000 都没崩。':`跑完了：一路到 ×${mx(T)} 都没出错。`;draw()}
  function summary(){
    const R=ev;const G=graph(S);
    const nodes=S.nodes.filter(n=>n.type!=='client').map(n=>{const s=specN(L,n);return n.type==='db'?`${s.label}(${n.shards||1} 分片, 每片 ${n.rep||0} 副本${n.ha?', 主备':''})`:s.managed?s.label:`${s.label}×${n.n||1}`}).join('，');
    const edges=S.edges.map(([a,b])=>`${specN(L,G.nodes[a]).label}→${specN(L,G.nodes[b]).label}`).join('，');
    const Le=eff(lvl,S,null);const Rt=evalRaw(Le,S,T);
    return {R,text:`组件：${nodes||'无'}。连线：${edges||'无'}。模拟：最多撑到 ×${fmt(R.best)}（${FREE?'满分线':'目标'} ×${mx(T)}），×${mx(T)} 时错误率 ${pct(Rt.errRate)}、p99 ${ms(Rt.p99)}，月成本 ${money(R.cost)}${FREE?'':`（预算 ${money(budOf(lvl,S))}，按 ${CLOUD[S.cloud||'aws'].name} 价）`}，单点故障：${R.spof.map(id=>spec(L,G.nodes[id].type).label).join('、')||'无'}${R.risks.length?'，风险：'+R.risks.join('；'):''}，评级 ${R.letter}（${R.score}/100）。`,Le};
  }
  async function submit(){
    const why=$('bd-why').value.trim();const {R,text,Le}=summary();const out=$('bd-out');const simOk=R.score>=70;
    if(why.length<20){out.innerHTML=`<p class="warn">先写下你搭了什么、为什么——只有图跑通不算过。</p>`;return}
    const btn=$('bd-submit');btn.disabled=true;btn.innerHTML='<span class="spin"></span> 面试官在看…';
    const flow=Le.classes.map(c=>`${c.label} ${Math.round(c.rate)}/s${c.async?'（可异步）':''}${c.burst>1?`（尖峰是平均的 ${c.burst} 倍）`:''}${c.tx?'（需要事务）':''}${c.hit!=null?`（缓存命中 ${Math.round(c.hit*100)}%）`:''}`).join('；');
    const prompt=FREE?`你是严格的系统设计面试官。候选人在白板上从零搭了一套架构（组件和连线都是他自己放的），并写了理由。没有标准答案：判断理由是否站得住——每个组件解决了哪个瓶颈、用数字算过没有、代价和剩下的风险是什么。理由与模拟结果矛盾、只说结论不说为什么，都不能 pass。

【流量】${flow}；满分线是扛住 ×${mx(T)}
【组件单机能力】应用服务 2000/s；Redis 8 万/s；SQL 每片读 5000/s、写 1000/s，每个副本再加 5000 读；Cassandra 每节点 1 万/s；Elasticsearch 每节点 3000/s；S3 5 万/s；CDN 对图片命中约 95%
【他搭的架构和模拟结果】${text}
【他写的理由】
"""${why.slice(0,3000)}"""

只输出 JSON：{"verdict":"pass|partial|fail","hit":["说对了的点，短"],"missed":["该说没说的，短"],"wrong":["错误或与数字不符的地方，短"],"feedback":"面试官口吻的中文点评 2-3 句","nudge":"一句追问，不直接给答案"}`
    :`你是严格的系统设计面试官。候选人在白板上自己搭了一套架构（组件和连线都是他自己放的），并写了理由。判断理由是否站得住：必须用数字推理，说清每个组件解决了哪个瓶颈、为什么这么连、代价是什么。图跑通了但说不出为什么，不能通过；理由与模拟结果矛盾也不能通过。

【场景】${lvl.title}：${lvl.brief}
【流量】${flow}；目标 ×${lvl.target}
【已知】${(lvl.facts||[]).join('；')}
【参考解法】${lvl.rubric.answer}
【必须说到的理由】${lvl.rubric.must.map((m,i)=>`\n${i+1}. ${m}`).join('')}
【常见错误】${(lvl.rubric.traps||[]).join('；')||'无'}
【他搭的架构和模拟结果】${text}
【他写的理由】
"""${why.slice(0,3000)}"""

只输出 JSON：{"verdict":"pass|partial|fail","hit":["说到了的必须理由，短"],"missed":["漏掉的，短"],"wrong":["错误或与数字不符的地方，短"],"feedback":"面试官口吻的中文点评 2-3 句","nudge":"不是 pass 时的一句追问，不直接给答案；pass 时为空"}`;
    let g=null;try{g=hooks.grade?await hooks.grade(prompt):null}catch(e){g=null}
    btn.disabled=false;btn.textContent=FREE?'再请面试官看一次':'再交一次';
    const TT={pass:'理由站住了',partial:'理由差一点',fail:'理由没站住'};
    if(!g){
      if(FREE){out.innerHTML=`<div class="verdict partial"><h3>评级 ${R.letter} · 面试官离线</h3><p class="hint">连不上 Claude。先点上面的「评我的设计」，对照修法自己检查理由里有没有数字。</p></div>`;return}
      out.innerHTML=`<div class="verdict partial selfck"><h3>评级 ${R.letter} · 自己对照理由</h3><p class="hint">连不上 Claude，照实勾选你写到的理由。评级 B 以上且全部勾上才算过。</p>${lvl.rubric.must.map(m=>`<label><input type="checkbox" class="bdck"> <span>${esc(m)}</span></label>`).join('')}<details class="ref" open><summary>参考解法</summary><p>${esc(lvl.rubric.answer)}</p></details><div class="acts"><button class="go" id="bd-self">确认</button></div></div>`;
      el.querySelector('#bd-self').onclick=()=>{const all=[...el.querySelectorAll('.bdck')].every(c=>c.checked);finish(all&&simOk,R)};
      return;
    }
    const pass=g.verdict==='pass'&&simOk;
    out.innerHTML=`<div class="verdict ${pass?'pass':g.verdict==='fail'?'fail':'partial'}"><h3>评级 ${R.letter} · ${TT[g.verdict]||'—'}</h3>
      ${!simOk?`<p class="warn">模拟评级要到 B（70 分）以上才算过，现在是 ${R.score}。</p>`:''}
      <p>${esc(g.feedback)}</p><ul class="pts">${(g.hit||[]).map(x=>`<li class="h">${esc(x)}</li>`).join('')}${(g.missed||[]).map(x=>`<li class="m">${esc(x)}</li>`).join('')}${(g.wrong||[]).map(x=>`<li class="w">${esc(x)}</li>`).join('')}</ul>
      ${(!pass||FREE)&&g.nudge?`<div class="nudge"><b>面试官追问：</b>${esc(g.nudge)}</div>`:''}
      ${pass&&!FREE?`<details class="ref"><summary>参考解法</summary><p>${esc(lvl.rubric.answer)}</p></details>`:''}</div>`;
    finish(pass,R);
  }
  function finish(pass,R){hooks.done&&hooks.done({pass,letter:R.letter,score:R.score,why:$('bd-why').value})}
  L=eff(lvl,S,cg);draw();pane(true);raf=requestAnimationFrame(anim);
}
window.Builder={injectCss,render,recommend:(lvl,S,m)=>recommendAny(lvl,S,m),recNotes:(lvl,r)=>recNotes(lvl,r),evaluate:(lvl,S)=>evaluate(lvl,S),evalAt:(lvl,S,m,ch)=>evalRaw(eff(lvl,S,null),S,m,ch),autoSize:(lvl,S,m)=>autoSize(eff(lvl,S,null),S,m),diagnose:(lvl,S)=>diagnose(lvl,S,evaluate(lvl,S)),CAT,CLOUD,SHORT,freeClasses};
})();
