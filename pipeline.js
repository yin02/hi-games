/* 数据管道关卡：拖组件搭批处理（回填 / join / 同步 / 重建索引）或流处理（Kafka 落湖）管道。
   按真实吞吐算：读多少字节、多少核时、内存放不放得下、写入端吃不吃得下、挂一次要多久、重跑会不会重复。
   带动画回放（分区一个个提交、executor 槽位、热点拖尾、OOM、故障重跑）和标准答案。 */
(()=>{
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>{if(!isFinite(n))return '∞';const a=Math.abs(n);if(a>=1e9)return +(n/1e9).toPrecision(3)+'B';if(a>=1e6)return +(n/1e6).toPrecision(3)+'M';if(a>=1e4)return +(n/1e3).toPrecision(3)+'K';return a>=10?Math.round(n).toLocaleString('en-US'):String(+n.toFixed(1))};
const money=n=>!isFinite(n)?'∞':Number.isInteger(n)?'$'+n.toLocaleString('en-US'):n<10?'$'+n.toFixed(2):n<100?'$'+n.toFixed(1):'$'+Math.round(n).toLocaleString('en-US');
const dur=s=>!isFinite(s)?'跑不完':s<90?Math.round(s)+' 秒':s<5400?Math.round(s/60)+' 分钟':s<172800?(s/3600).toFixed(s<36000?1:0)+' 小时':(s/86400).toFixed(1)+' 天';
const size=mb=>!isFinite(mb)?'∞':mb<1?Math.max(1,Math.round(mb*1000))+' KB':mb>=1e6?+(mb/1e6).toPrecision(3)+' TB':mb>=1e3?+(mb/1e3).toPrecision(3)+' GB':+mb.toPrecision(3)+' MB';
const rowsT=r=>r>=1e8?+(r/1e8).toPrecision(3)+' 亿行':r>=1e4?+(r/1e4).toPrecision(3)+' 万行':Math.round(r)+' 行';
const LETTER=s=>s>=95?'S':s>=85?'A':s>=70?'B':s>=55?'C':s>=40?'D':'F';
const LNAME={S:'久经考验',A:'经得起考验',B:'基本靠谱',C:'勉强能跑',D:'地基不稳',F:'一碰就倒'};
const clone=o=>JSON.parse(JSON.stringify(o));
const GL=(s,seen)=>window.Gloss?window.Gloss.link(esc(s),seen):esc(s);
const NW=176,NH=66;

/* 机型（GCP 按需价，美国区，约数） */
const MACH={std8:{label:'8 核 32G',full:'n2-standard-8',vcpu:8,mem:32,price:0.39},hm8:{label:'8 核 64G',full:'n2-highmem-8',vcpu:8,mem:64,price:0.52},std32:{label:'32 核 128G',full:'n2-standard-32',vcpu:32,mem:128,price:1.55},
  df4:{label:'4 核 15G',full:'n1-standard-4（Dataflow）',vcpu:4,mem:15,price:0.33,df:true},df8:{label:'8 核 30G',full:'n1-standard-8（Dataflow）',vcpu:8,mem:30,price:0.66,df:true}};
const SPK=t=>t==='spark'||t==='beam';
/* 吞吐常数：每关的 facts 里都写给玩家看 */
const K={
  scan:100,        // 每核读 Parquet（压缩后字节）MB/s
  aggRow:2e6,      // 每核简单聚合 行/s
  eff:0.85,        // 集群并行效率
  startup:300,     // 拉起集群 s
  batchOv:20,      // 每批调度开销 s
  loadJob:30,      // 每批一个 BigQuery load job s
  expand:5,        // Parquet 解压进内存约 5 倍
  shufX:1.5,       // shuffle 数据 ≈ 压缩后字节 × 1.5
  shufNode:400,    // 每台 shuffle 网络+磁盘 MB/s
  sortCore:60,     // 每核排序 MB/s
  skewTask:40,     // 单 task 处理倾斜分区 MB/s
  taskMemFrac:0.6, // executor 内存给执行的比例
  oomX:25,         // 溢写最多撑到 task 内存的倍数
  bcastX:3,bcastFrac:0.3,
  pyMem:64,pyPrice:0.5,
  pgMBs:150,pgIncSec:120,
  mergeAmp:10,     // MERGE 写时复制放大
  bqStreamGB:0.025,
  spot:0.3,
  esNode:6000,esFast:2.5,esPrice:1.0,esPush:5000,esReplMBs:100,docKB:1,
  streamCore:20,   // 每核反序列化 + 写 Parquet MB/s
  compactCore:50,  // 合并小文件每核 MB/s
  fileOpen:0.05,   // 每个文件打开 + 读 footer 约 50 ms（占一个核）
  listPer:2e-5,    // driver 列文件：每个文件约 0.02 ms（串行）
  fileMetaKB:0.5,  // driver 内存里每个文件的元数据约 0.5 KB
  drvFrac:0.6,     // driver 内存能用来放这些的比例
  getPrice:4e-7,   // S3 GET 每次 $0.0004/1000，每个文件约 2 次
  commitPer:0.01,  // 提交时每个输出文件约 10 ms（driver 串行）
  writeCore:50,    // 每核写 Parquet MB/s
  targetFile:256,  // 合并 / repartition 后每个文件约 256 MB
  row2g:2000,      // Spark 单行（单个值）上限约 2 GB
  localDisk:375e3, // 每台本地盘 375 GB，溢写上限
  dfStart:180,     // Dataflow 拉起 worker 约 3 分钟
  dfRetry:300,     // Dataflow 批作业挂一台：失败的 bundle 自动重试，约多 5 分钟
  combineX:0.05,   // Combine.perKey 先在每个 worker 局部聚合，shuffle 只剩约 5%
  kafkaPart:10,    // 回放 Kafka 每个分区约 10 MB/s
  beamEv:1000,     // Beam 每核每秒处理事件（解析 + 校验 + 去重状态 + 更新特征）
  keyShuf:1.3,     // Kafka 不按 customer_id 分区：多一次 shuffle，算力 ÷1.3
  crmApi:1000,     // CRM API 限流 1,000 次/秒
  cacheHit:0.9,    // worker 本地缓存命中率
  featProc:15,     // 窗口触发后处理 + 写入约 15 秒
  fsNode:10000,    // 在线特征库每节点约 10,000 次读写/秒
  fsBase:8,        // 空载时读特征 p95 约 8 ms
  fsPrice:0.65,    // 在线特征库每节点每小时
  modelMs:120,     // 模型推理本身 p95 约 120 ms
  fsPush:2000,     // 批作业每核每秒往特征库写
  fsRebal:1200,    // 特征库加节点后约 20 分钟才均衡完
  validateSec:600, // 校验行数 + 分布约 10 分钟
  keyEv:2000,      // 有状态 DoFn：同一个 key 只能在一个线程上串行处理，约 2,000 条/秒
  fanout:16,       // 热点客户拆成 16 个分片 key
  scaleLag:240,    // 自动扩容从发现积压到新 worker 干活约 4 分钟
  minW:2,          // 自动扩缩容最少留 2 台
  gw:10,           // 网关 + 网络约 10 ms
  modelCPU:35,     // 给 20 个候选打分，一次约 35 ms CPU
  podCores:4,podPrice:0.19, // 推理 pod 4 核 $0.19/时
  rdMean:3,        // 在线库空载时单次读平均 3 ms（p95 是 fsBase 8 ms）
  dedupRocks:10,   // 去重 + RocksDB 查状态：每核约 10 MB/s
  dedupHeap:16,    // 去重 + 堆内 HashMap：每核约 16 MB/s
  keyRocks:40,     // RocksDB 里每个 event_id 约 40 B（压缩后）
  keyHeap:150,     // 堆内每个 key 约 150 B（Java 对象头 + 指针）
  heapFrac:0.5,    // TaskManager 内存一半给状态
  ckUp:200,        // 每台往 S3 传 checkpoint 约 200 MB/s
  ckTimeout:600,   // checkpoint 默认超时 10 分钟
  gStd:20,gBulk:2.5,gReqStd:1e-4,gReqBulk:2.5e-5,gStdH:12,gBulkH:48, // Glacier Deep Archive 恢复：$/TB、每次请求、最长小时
  s3TBm:23,        // S3 标准存储 $/TB·月
  kTBm:45,kRF:3,   // Kafka broker 盘（st1）$/TB·月、3 副本
};
const CURVE_CRM=[.2,.2,.2,.2,.2,.3,.5,.9,1.5,2.0,5.0,1.75,1.6,1.8,1.5,1.4,1.5,1.0,.6,.5,.4,.3,.25,.2];// 全天均值 1，10 点群发邮件 ×5
const TRIG=[[900,'15 分钟'],[300,'5 分钟'],[60,'1 分钟'],[10,'10 秒'],[0,'每条都写']];
const COLLAPSE={900:0.15,300:0.3,60:0.6,10:0.9,0:1};// 窗口越长，同一客户的多次更新合并成一次写
const trigName=v=>(TRIG.find(x=>x[0]===v)||[0,v+' 秒'])[1];
const p95At=u=>u>=0.98?K.modelMs+400:K.modelMs+K.fsBase/(1-u);
const PC={
  pq:{role:'src',label:'Parquet 表',nm:'Parquet',sh:'PQ',c:'#4fc1c6',desc:'对象存储上的列式文件：可以只读要的列、只读要的日期分区',def:{col:false,part:false,compact:false,bucket:false,rtier:'none',rdays:1}},
  pg:{role:'src',label:'线上 Postgres',nm:'PG',sh:'PG',c:'#f7e463',desc:'导出约 150 MB/s，读多了拖慢线上',def:{inc:false,replica:false}},
  cdc:{role:'src',label:'CDC 变更流',nm:'CDC',sh:'CDC',c:'#fb923c',desc:'Debezium 读 WAL：只拿新增、更新、删除的行',def:{}},
  kafka:{role:'src',label:'Kafka 主题',nm:'Kafka',sh:'K',c:'#fb923c',desc:'分区数 = 能同时消费的上限',def:{parts:32,key:'customer',ret:24}},
  py:{role:'cmp',label:'单机 Python 脚本',nm:'Python',sh:'Py',c:'#5ee0a0',desc:'一台 8 核 64G，一天一个分区地循环',def:{procs:1,vec:false}},
  spark:{role:'cmp',label:'Spark 集群',nm:'Spark',sh:'Sp',c:'#ff9f5a',desc:'N 台 worker，每核同时跑一个 task',def:{n:4,mach:'std8',spot:false,vec:false,join:'shuffle',skew:'none',batch:0,throttle:false,drv:8,agg:'list',win:'global',wmode:'none',mau:'distinct'}},
  flink:{role:'cmp',label:'Flink 流作业',nm:'Flink',sh:'Fl',c:'#c4a5ff',desc:'常驻消费 Kafka，checkpoint 时提交',def:{n:3,mach:'std8',ckpt:60,shuf:false,time:'proc',wm:1,late:'drop',sb:'heap',ttl:1440,inc:false,burst:0}},
  beam:{role:'cmp',label:'Beam / Dataflow',nm:'Beam',sh:'Bm',c:'#facc15',desc:'Apache Beam 写的作业跑在 Dataflow 上：同一套代码能跑流（常驻）也能跑批（回填）',def:{n:4,mach:'df4',batch:0,throttle:false,agg:'gbk',trig:900,dedup:false,enrich:'api',auto:'off',hotfan:false}},
  req:{role:'src',label:'推荐请求',nm:'请求',sh:'Rq',c:'#7dd3fc',desc:'线上推荐接口的请求：每次要给 20 个候选打分',def:{}},
  inf:{role:'cmp',label:'推理服务',nm:'推理',sh:'Inf',c:'#c4a5ff',desc:'每个请求：读客户特征 + 20 个候选的特征 → 模型打分',def:{n:88,item:'seq',cust:'none',par:false}},
  bq:{role:'snk',label:'BigQuery 分区表',nm:'BQ',sh:'BQ',c:'#8f9bff',desc:'load job 导入免费；流式写入按未压缩字节收费',def:{mode:'load',trunc:false}},
  lake:{role:'snk',label:'Iceberg 湖表',nm:'Iceberg',sh:'Ice',c:'#7dd3fc',desc:'S3 上的表：追加 / 按分区覆盖 / MERGE',def:{mode:'append',compact:false,dmode:'cow',expire:0,compactD:0,hist:'scd1'}},
  fs:{role:'snk',label:'特征库（在线 + 离线）',nm:'特征库',sh:'FS',c:'#a3e635',desc:'在线库（类似 Bigtable，毫秒级读）给推理用；离线库（BigQuery）给训练用',def:{n:2,offline:false,ver:false,validate:false}},
  es:{role:'snk',label:'ES 新索引',nm:'ES',sh:'ES',c:'#ff8fa3',desc:'每个数据节点写入有上限，超了返回 429',def:{n:12,bulk:false,docid:false}},
};
const CK=[[10,'10 秒'],[60,'1 分钟'],[300,'5 分钟'],[900,'15 分钟'],[0,'关']];
const LAKE={append:'追加',overwrite:'按分区覆盖',merge:'MERGE'};
const ckName=v=>(CK.find(x=>x[0]===v)||[0,v+' 秒'])[1];
const withDef=n=>({...PC[n.type].def,...n});
const ttlName=v=>!v?'永不过期':v>=60?v/60+' 小时':v+' 分钟';const retName=v=>v==='tier'?'7 天（分层）':v>=24?v/24+' 天':v+' 小时';

/* ---------- 结构 ---------- */
function analyze(lvl,S){
  const by=Object.fromEntries(S.nodes.map(n=>[n.id,n]));const role=n=>n&&PC[n.type]?PC[n.type].role:null;
  let best=null;
  for(const c of S.nodes.filter(n=>role(n)==='cmp')){
    const srcs=S.edges.filter(e=>e[1]===c.id&&role(by[e[0]])==='src').map(e=>by[e[0]]);
    const snks=S.edges.filter(e=>e[0]===c.id&&role(by[e[1]])==='snk').map(e=>by[e[1]]);
    const sc=srcs.length*2+(snks.length?1:0);if(!best||sc>best.sc)best={c,srcs,snks,sc}}
  const prob=[];
  if(!best)prob.push('画布上还没有计算组件（'+(lvl.mode==='stream'?'Flink':'Spark / Python')+'）');
  else if(!best.srcs.length)prob.push('数据源还没连到计算组件');
  else if(!best.snks.length)prob.push('计算组件还没连到写入目标');
  if(best&&best.srcs.length)for(const d of lvl.need||[])if(!best.srcs.some(s=>s.ds===d))prob.push(`「${lvl.ds[d].label}」还没接进计算`);
  if(best&&best.srcs.length&&lvl.needAny){const k=best.srcs.filter(s=>lvl.needAny.includes(s.ds)).length;if(!k)prob.push('还没接特征来源：最新快照 / 每日快照 / 特征变更日志，选一个接到 Spark');else if(k>1)prob.push('特征来源只接一个：最新快照、每日快照、变更日志是三种不同的拼法')}
  return {...(best||{}),prob,ok:!prob.length}
}
function srcRead(lvl,s){
  const d=lvl.ds[s.ds]||{};const T=(d.tb||0)*1e6,R=(d.rowsB||0)*1e9;
  if(s.type==='pq'){const pf=s.part&&d.needDays?d.needDays/d.days:1;const cf=s.col&&d.colFrac?d.colFrac:1;
    const files=d.files?(s.compact?Math.max(1,Math.ceil(T*pf/K.targetFile)):Math.round(d.files*pf)):0;
    return {mb:T*pf*cf,rows:R*pf,parts:d.days?Math.round(d.days*pf):1,kind:'full',d,serial:0,dim:!!d.dim,hot:d.hot,files,bk:!!(s.bucket&&d.bucket)}}
  if(s.type==='pg'){if(s.inc){const mb=T*d.changeFrac;return {mb,rows:R*d.changeFrac,parts:1,kind:'delta',d,serial:mb/K.pgMBs+K.pgIncSec,inc:true}}
    return {mb:T,rows:R,parts:1,kind:'full',d,serial:T/K.pgMBs}}
  if(s.type==='cdc'){const mb=T*d.changeFrac;return {mb,rows:R*d.changeFrac,parts:1,kind:'delta',d,serial:0}}
  if(s.type==='kafka'&&lvl.mode==='batch'){const need=d.needDays||d.days||1;const av=Math.min(d.retDays||need,need);const f=av/(d.days||need);const mb=T*f;
    return {mb,rows:R*f,parts:1,kind:'full',d,serial:mb/((s.parts||32)*K.kafkaPart),kafka:true,short:need>av,avDays:av,needDays:need}}
  return {mb:0,rows:0,parts:1,kind:'full',d,serial:0}
}

/* ---------- 批处理 ---------- */
function batchEval(lvl,S,opt={}){
  const A=analyze(lvl,S);const R={mode:'batch',A,issues:[],risks:[],cor:[],ok:A.ok,lvl};
  if(!A.ok){Object.assign(R,{score:0,letter:'F',H:Infinity,Hf:Infinity,Hrun:Infinity,cost:0,parts:{time:0,cost:0,cor:0,res:0}});
    R.issues=A.prob.map(t=>({sev:'e',t,fix:'把「数据源 → 计算 → 写入目标」连通：从组件右边的圆点拉线到下一个组件。'}));return R}
  const c=withDef(A.c),k=withDef(A.snks[0]);const srcs=A.srcs.map(s=>{const n=withDef(s);return {n,...srcRead(lvl,n)}});
  const fact=srcs.find(s=>!s.dim)||srcs[0];const dim=srcs.find(s=>s.dim&&s!==fact);
  const W=lvl.work||{};let rows=fact.rows;
  let cores,price,nodes,mem,taskMB=0,eff=K.eff,startup=K.startup,m=null;
  if(c.type==='py'){cores=c.procs||1;nodes=1;price=K.pyPrice;mem=K.pyMem;eff=1;startup=0}
  else{m=MACH[c.mach]||MACH.std8;nodes=c.n;cores=c.n*m.vcpu;price=m.price*(c.spot?K.spot:1);mem=m.mem;taskMB=m.mem*K.taskMemFrac/m.vcpu*1000;if(c.type==='beam')startup=K.dfStart}
  const parts=fact.parts;
  let nb=1;if(c.type==='py')nb=parts;else if(c.type==='spark'&&c.batch>0&&parts>1)nb=Math.ceil(parts/c.batch);
  let scanCS=srcs.reduce((a,s)=>a+s.mb/K.scan,0);
  const udfCS=W.udf?rows/(c.vec?W.udf.vec:W.udf.plain):0;
  let aggCS=W.agg?rows/K.aggRow:0;
  const mergeCS=k.type==='lake'&&k.mode==='merge'&&!W.scd?fact.mb*(fact.kind==='delta'?K.mergeAmp:1)/K.scan:0;
  let shufSec=0,sortCS=0,hotSec=0,hotMB=0,oom=null,split=1,fail=null,hotLabel=fact.hot?fact.hot.label:'';
  if(c.type==='py'){const dayMB=fact.mb/Math.max(1,parts);const need=dayMB*K.expand/1000*cores;
    R.mem={need,cap:mem*0.8,what:`${cores} 个进程，每个一次装一天：${size(dayMB)} 解压后约 ${size(dayMB*K.expand)}`};
    if(need>mem*0.8)oom={k:'py',t:`单机内存不够：${cores} 个进程 × 一天 ${size(dayMB*K.expand)}（解压后）≈ ${need.toFixed(0)} GB，机器只有 ${mem} GB`}}
  else if(dim){
    if(c.join==='broadcast'){const need=dim.mb*K.bcastX/1000;const cap=mem*K.bcastFrac;
      R.mem={need,cap,what:`广播维表：读进来 ${size(dim.mb)}，在内存里约 ${size(dim.mb*K.bcastX)}；每台能给广播的约 ${cap.toFixed(1)} GB`};
      if(need>cap)oom={k:'bcast',t:`广播表放不进 executor：${size(dim.mb)} 在内存里约 ${need.toFixed(0)} GB，每台只能给约 ${cap.toFixed(1)} GB`}}
    else{const sh=((fact.bk?0:fact.mb)+(dim.bk?0:dim.mb))*K.shufX;shufSec=sh/(nodes*K.shufNode);sortCS=sh/K.sortCore;R.bkj={fact:fact.bk,dim:dim.bk,sh};
      const asof=dim.d.pit==='asof';if(asof)sortCS+=sh/K.sortCore*0.5;
      if(fact.hot){split=asof?(c.skew==='bucket'?30:1):c.skew==='salt'?32:c.skew==='aqe'?64:1;hotMB=fact.hot.share*(asof?fact.mb+dim.mb:fact.mb)*K.shufX/split/nb;
        R.mem={need:hotMB/1000,cap:taskMB*K.oomX/1000,what:`最大的 shuffle 分区：${size(hotMB)}（${fact.hot.label}${asof?' 的样本 + 它的全部特征历史':''}${split>1?`，${asof?'按天分桶':'拆成'} ${split} 份后`:''}${nb>1?`，每批 ${c.batch} 天`:''}）；每个 task 内存约 ${size(taskMB)}，溢写到磁盘最多撑约 ${K.oomX} 倍`};
        if(hotMB>taskMB*K.oomX)oom={k:'skew',t:`${fact.hot.label} 这一个 key 有 ${size(hotMB)} 全进了一个 task（task 内存 ${size(taskMB)}，溢写也撑不到 ${size(taskMB*K.oomX)}）→ executor OOM，作业失败`};
        hotSec=hotMB/K.skewTask*nb}}}
  /* 整表 shuffle（groupBy / 窗口 / 去重）*/
  if(SPK(c.type)&&(W.group||W.win||W.shuffle)){const cx=c.type==='beam'&&c.agg==='combine'?K.combineX:1;const sh=fact.mb*K.shufX*cx;shufSec+=sh/(nodes*K.shufNode);sortCS+=sh/K.sortCore;
    if(c.type==='beam'){if(c.agg!=='combine'&&fact.hot){hotMB=fact.hot.share*fact.mb*K.shufX;hotLabel=fact.hot.label;hotSec=Math.max(hotSec,hotMB/K.skewTask)}
      R.mem={need:0.1,cap:1,beam:true,what:c.agg==='combine'?`Combine.perKey：每个 worker 先把手上的事件按客户局部聚合成几个计数，shuffle 只剩约 ${Math.round(K.combineX*100)}%（${size(sh)}），最大客户也被拆在各个 worker 上`:`GroupByKey：Dataflow Shuffle 把数据放在服务端，worker 不会 OOM；但${fact.hot?` ${fact.hot.label} 的 ${size(fact.hot.share*fact.mb*K.shufX)} 要在一个 worker 上串行遍历`:'每个客户的全部事件要先挪到一起'}`}}}
  if(c.type==='spark'&&W.group){const G=W.group;const rowMB=c.agg==='cap'?G.capRowMB:c.agg==='filter'?G.filterRowMB:G.hotRowMB;const who=c.agg==='filter'?G.realLabel:G.label;
    R.mem={need:rowMB*2/1000,cap:taskMB/1000,what:`最大的一行：${who} 的 list 约 ${size(rowMB)}。一行不能拆、不能溢写，序列化时要约 2 倍；每个 task 内存约 ${size(taskMB)}`};
    if(rowMB>K.row2g)oom={k:'row2g',t:`${who} 一个人的 collect_list 有 ${size(rowMB)}：Spark 单行最大约 2 GB（字节数组上限），机器内存再大也放不下 → task 失败 4 次，作业挂掉`};
    else if(rowMB*2>taskMB)oom={k:'row',t:`${who} 那一行有 ${size(rowMB)}，序列化要约 ${size(rowMB*2)}，每个 task 只有 ${size(taskMB)} → OOM`};
    hotMB=rowMB;hotLabel=who;hotSec=Math.max(hotSec,rowMB*20/K.skewTask)}
  if(c.type==='spark'&&W.win){
    if(c.win!=='part'){const one=fact.mb*K.shufX;hotMB=one;hotLabel='全部数据（窗口没有 partitionBy）';hotSec=Math.max(hotSec,one/K.skewTask);
      R.mem={need:one/1000,cap:K.localDisk/1000,what:`窗口只有 orderBy 没有 partitionBy：Spark 把全部 ${size(one)} 挪进一个 task，内存放不下就溢写到这一台的本地盘（${size(K.localDisk)}）`};
      if(one>K.localDisk)fail={k:'disk',t:`窗口没有 partitionBy：${size(one)} 全挪进一个 task，溢写把这台机器 ${size(K.localDisk)} 的本地盘写满 → No space left on device，作业失败`}}
    else{hotMB=W.win.hotMB;hotLabel=W.win.label;hotSec=Math.max(hotSec,hotMB/K.skewTask);
      R.mem={need:hotMB/1000,cap:K.localDisk/1000,what:`按 user_id 分窗口后最大的一组：${W.win.label} 约 ${size(hotMB)}，窗口算子放不下会溢写到本地盘（${size(K.localDisk)}）`}}}
  /* 小文件（读） */
  const files=srcs.reduce((a,s)=>a+(s.files||0),0);
  const fileCS=files*K.fileOpen,listSec=files*K.listPer,getCost=files*2*K.getPrice;
  let compCost=0;for(const s of srcs)if(s.n.compact&&s.d.dailyMB)compCost+=s.d.dailyMB/K.compactCore/3600*(MACH.std8.price/MACH.std8.vcpu);
  if(c.type==='spark'&&files){const need=files*K.fileMetaKB/1e6,cap=(c.drv||8)*K.drvFrac;
    if(!R.mem||need/cap>R.mem.need/R.mem.cap)R.mem={need,cap,what:`driver 要把 ${fmt(files)} 个文件的元数据都装进内存：每个约 ${K.fileMetaKB} KB ≈ ${need.toFixed(1)} GB；driver ${c.drv||8} GB 能用约 ${cap.toFixed(1)} GB`};
    if(need>cap&&!oom)oom={k:'driver',t:`driver OOM：列出 ${fmt(files)} 个小文件，光元数据就约 ${need.toFixed(0)} GB，driver ${c.drv||8} GB 只能用约 ${cap.toFixed(1)} GB——executor 一个都还没开始干活`}}
  /* 30 天去重用户数（MAU）*/
  let delW=0;
  if(W.mau){const M=W.mau;const how=c.mau||'distinct';const one=how==='hll'||how==='sum';const days=one?1:M.days;
    const mb=M.dayTB*1e6*days*(fact.n.col?fact.d.colFrac:1);rows=M.dayRowsB*1e9*days;fact.mb=mb;fact.rows=rows;
    scanCS=mb/K.scan;aggCS=rows/K.aggRow;
    if(how==='distinct'||how==='set'){const sh=mb*K.shufX*0.5;shufSec+=sh/(nodes*K.shufNode);sortCS+=sh/K.sortCore}
    R.mau={how,days,mb,rows,mau:M.mau,dau:M.dau,sum:M.dau*M.days,err:M.err};
    if(how==='set'){R.mem={need:M.usRowMB*2/1000,cap:taskMB/1000,what:`size(collect_set(user_id)) 按国家聚合：${M.topLabel}一行要装 ${fmt(M.topUsers)} 个 user_id ≈ ${size(M.usRowMB)}；一行不能拆、不能溢写，单行上限约 2 GB`};
      oom={k:'set',t:`collect_set 把${M.topLabel} ${fmt(M.topUsers)} 个 user_id 装进一行 ≈ ${size(M.usRowMB)}：Spark 单行上限约 2 GB → task 失败 4 次，作业挂掉`};hotMB=M.usRowMB;hotLabel=M.topLabel}
    else R.mem={need:(how==='hll'?0.02:0.64),cap:taskMB/1000,what:how==='hll'?`每个 task 给每个国家维护一个 HLL sketch（lg_k=14，约 16 KB），内存几乎不占；30 天的 sketch 求并集只是 30 × 200 个国家 × 16 KB`:how==='sum'?'每天只算一个 DAU 数，内存几乎不占':`COUNT(DISTINCT) 会被改写成两阶段聚合：先按（国家, user_id）去重再计数，每个 task 读 128 MB 分片，解压后约 640 MB`}}
  /* GDPR 删除 */
  if(W.del){const D=W.del;const full=fact.d.tb*1e6;const touched=full*D.touch;const dm=k.dmode||'cow',E=k.expire||0,Cd=k.compactD||0;
    const readMB=dm==='cow'?touched:fact.mb;delW=dm==='cow'?touched:D.delMB;scanCS=readMB/K.scan;
    const corePrice=MACH.std8.price/MACH.std8.vcpu;
    const compCS=dm==='mor'&&Cd?(7/Cd)*(full/K.scan+full/K.writeCore):0;const cCost=compCS/3600*corePrice/K.eff;
    const copyTB=(dm==='cow'?touched:Cd?full:0)/1e6;const per=dm==='cow'?7:Cd||Infinity;
    const extraTB=!isFinite(per)?0:E?copyTB*E/per:copyTB*26*7/per; // 不清理：按一年平均攒 26 份
    const stor=extraTB*1000*D.s3GB*7/30;
    const worst=7+(dm==='mor'?(Cd||Infinity):0)+(E||Infinity);
    R.del={dm,E,Cd,touched,readMB,writeMB:delW,files:Math.round(D.files*D.touch),compCS,cCost,extraTB,stor,worst,copyTB};
    R._delExtra=cCost+stor}
  /* 维表留历史（SCD）*/
  let scdM=0;
  if(W.scd&&k.type==='lake'){const Z=W.scd;const h=k.hist||'scd1';const full=Z.fullGB*1000;const chg=full*Z.chg;let stor=0,diff=0;
    if(fact.kind==='full'&&h!=='snap'){diff=full*2*K.shufX;shufSec+=diff/(nodes*K.shufNode);sortCS+=diff/K.sortCore}
    if(h==='snap'){if(fact.kind==='delta')scanCS+=full/K.scan;delW=full;stor=Z.fullGB/1000*(Z.keepDays+1)/2*K.s3TBm/30}
    else scdM=chg*K.mergeAmp/K.scan;
    if(h==='scd2')stor=Z.fullGB*Z.chg*Z.keepDays/2/1000*K.s3TBm/30;
    R.scd={h,full,chg,stor,diff,kind:fact.kind};R._scdExtra=stor}
  /* 写出文件 */
  let writeCS=0,outFiles=0,fileMB=0,commitSec=0,coal=0,postF=0;
  if(c.type==='spark'&&W.write){const Wr=W.write;const out=Wr.outGB*1000;const wm=c.wmode||'none';writeCS=out/K.writeCore;
    if(wm==='none')outFiles=Wr.shufParts*Wr.fanout;
    else if(wm==='coalesce'){outFiles=20*Wr.fanout;coal=20;postF=Wr.postFrac}
    else{outFiles=Math.max(Wr.fanout,Math.ceil(out/K.targetFile));const sh=out*K.shufX;shufSec+=sh/(nodes*K.shufNode);sortCS+=sh/K.sortCore;
      if(wm==='rp'){const top=Wr.topShare*out;if(top/K.skewTask>hotSec){hotSec=top/K.skewTask;hotMB=top;hotLabel=Wr.topLabel}}}
    fileMB=out/outFiles;commitSec=outFiles*K.commitPer}
  if(delW)writeCS+=delW/K.writeCore;
  if(!R.mem){const pMB=128*K.expand;R.mem={need:pMB/1000,cap:taskMB/1000,what:`每个 task 读一个 128 MB 的分片，解压后约 ${size(pMB)}；每个 task 内存约 ${size(taskMB)}`}}
  const CS=scanCS+udfCS+aggCS+sortCS+mergeCS+fileCS+writeCS+scdM;
  const postCS=coal?(writeCS+sortCS*0.5):0;
  const evenSec=(CS-postCS)/(cores*eff)+(coal?postCS/(Math.min(cores,coal)*eff):0)+shufSec;
  const srcSec=Math.max(0,...srcs.map(s=>s.serial));
  const tail=Math.max(0,hotSec-evenSec);
  const computeSec=Math.max(evenSec,srcSec)+tail;
  const ovSec=SPK(c.type)&&nb>1?nb*K.batchOv:0;
  let sinkSeq=commitSec,sinkPar=0,extraCost=getCost+compCost,idem=false,progressive=false,es=null,repl=0;
  if(k.type==='bq'){if(k.mode==='load'){sinkSeq+=nb*K.loadJob;idem=!!k.trunc}else{progressive=true;extraCost+=rows*(fact.d.rowB||300)/1e9*K.bqStreamGB}}
  else if(k.type==='lake'){idem=k.mode!=='append'||!!W.del||!!W.scd}
  else if(k.type==='es'){const rate=k.n*K.esNode*(k.bulk?K.esFast:1);let push=cores*K.esPush;if(c.throttle)push=Math.min(push,rate);const ratio=push/rate;
    es={rate,push,ratio};progressive=true;idem=!!k.docid;
    if(ratio>2)fail={k:'es429',t:`Spark ${cores} 核每秒推 ${fmt(push)} 条，ES ${k.n} 个节点只吃得下 ${fmt(rate)} 条/秒（${ratio.toFixed(1)} 倍）：bulk 一直返回 429，task 重试 3 次后整个作业失败`};
    const effRate=ratio>1.05?rate*0.8:push;sinkPar=rows/effRate;es.eff=effRate;
    if(k.bulk)repl=rows*K.docKB/1000/(k.n*K.esReplMBs);
    if(!fail&&ratio>1.05)R.risks.push({soft:true,t:`Spark 推得比 ES 吃得快 ${ratio.toFixed(1)} 倍：一直有 bulk 被 429 拒绝、重试，集群负载打满，搜索线上也受影响`})}
  else if(k.type==='fs'){const F=W.feat||{};const serve=lvl.serveQPS||0;const cap=k.n*K.fsNode;let push=cores*K.fsPush;const room=Math.max(500,cap*0.7-serve);
    if(c.throttle)push=Math.min(push,room);const u=(serve+push)/cap;const p95=p95At(u);
    sinkPar=(F.onlineRows||0)/push;sinkSeq+=K.loadJob+(k.ver&&k.validate?K.validateSec:0);idem=true;progressive=!k.ver;
    const base=lvl.fsBase||2;if(k.n>base){startup+=K.fsRebal;extraCost+=0}
    es=null;R.fsw={push,room,cap,u,p95,serve,base,rows:F.onlineRows||0,off:F.offRows||0};
    if(u>=0.95)R.cor.push({k:'serve',t:`回填每秒往在线库写 ${fmt(push)} 次，加上线上推理读 ${fmt(serve)} 次/秒，${k.n} 个节点只扛得住 ${fmt(cap)}（负载 ${Math.round(u*100)}%）：线上推荐读特征超时，推理 p95 飙到 ${Math.round(p95)} ms 以上`,fix:`回填作业限速：写入 ≤ ${fmt(room)} 次/秒（节点容量 × 70% − 线上读）；或者回填前临时给在线库加节点，跑完再缩回去`});
    else if(p95>150)R.risks.push({t:`回填期间在线库负载 ${Math.round(u*100)}%：推理 p95 从平时的约 ${Math.round(p95At(serve/cap))} ms 涨到 ${Math.round(p95)} ms，超过 150 ms`});
    if(!k.ver)R.cor.push({k:'mixed',t:'原地覆盖线上特征表：回填跑的这段时间，一半客户是新逻辑、一半是旧逻辑；作业中途失败就停在半新半旧，模型拿到的特征前后不一致',fix:'写到新版本表（features_v2），跑完校验通过再一次性把读指针切过去；出问题切回 v1 就是回滚'});
    else if(!k.validate)R.risks.push({t:'写到新版本表了，但切过去之前没校验：行数少了一半、某个特征全是 0 也会直接上线'})}
  if(R._delExtra)extraCost+=R._delExtra;if(R._scdExtra)extraCost+=R._scdExtra;
  const workSec=Math.max(computeSec,sinkPar)+ovSec;
  const C=workSec+sinkSeq;
  let pre=listSec;
  /* 冷数据：先从 Glacier Deep Archive 恢复 */
  if(fact.d.glacier){const G=fact.d.glacier;const tier=fact.n.rtier||'none',days=fact.n.rdays||1;const tb=fact.d.tb*(fact.n.part&&fact.d.needDays?fact.d.needDays/fact.d.days:1);
    const objs=tb*1e6/K.targetFile;const ok=tier==='std'||tier==='bulk';const sec=tier==='std'?K.gStdH*3600:tier==='bulk'?K.gBulkH*3600:0;
    const rCost=tier==='std'?tb*K.gStd+objs*K.gReqStd:tier==='bulk'?tb*K.gBulk+objs*K.gReqBulk:0;const tmp=ok?tb*K.s3TBm*days/30:0;
    R.glc={tier,days,tb,objs,sec,rCost,tmp,years:G.years};
    if(tier==='none')fail={k:'glacier',t:`这 ${G.years} 年的数据在 S3 Glacier Deep Archive 里：没先恢复就直接读，每个 GET 都返回 InvalidObjectState（403）——第一个 task 就失败`};
    else if(tier==='exp')fail={k:'gexp',t:'Deep Archive 不支持 Expedited（加急）恢复，只有 Standard（12 小时内）和 Bulk（48 小时内）：RestoreObject 直接报错，一个对象都没恢复'};
    else if(days*86400<sec+startup+C)fail={k:'gexpire',t:`恢复出来的副本只留 ${days} 天：${tier==='bulk'?'Bulk':'Standard'} 恢复要陆续花 ${tier==='bulk'?K.gBulkH:K.gStdH} 小时，最早恢复好的那批在作业读到之前就过期了 → 读到一半又是 InvalidObjectState，作业失败`};
    pre+=sec;extraCost+=rCost+tmp}
  const gW=R.glc?R.glc.sec:0;
  const H=startup+pre+C+repl;
  const commF=nb>1?Math.floor(0.6*nb)/nb:0;
  const Hf=c.type==='beam'?H+K.dfRetry:nb>1?H+60+(0.6-commF)*C:H+0.6*C+startup+pre-gW;
  const Hrun=c.spot?Hf:H;const Hm=Hrun-gW; // 等恢复的时候还没开机器
  if(R.glc&&!fail&&R.glc.days*86400<Hf-startup)R.risks.push({t:`副本留 ${R.glc.days} 天刚好够跑一次：作业挂一次重跑时，最早恢复的那批已经过期，要再等一轮恢复（${R.glc.tier==='bulk'?'48':'12'} 小时）`,fix:'副本天数 ≥ 恢复 + 跑完 + 挂一次重跑：Bulk 48 小时 + 约 2 小时 → 留 3 天'});
  const cost=nodes*price*Hm/3600+(k.type==='es'?k.n*K.esPrice*Hm/3600:0)+(k.type==='fs'&&R.fsw&&k.n>R.fsw.base?(k.n-R.fsw.base)*K.fsPrice*Hm/3600:0)+extraCost;
  R.resume=c.type==='beam';
  Object.assign(R,{c,k,srcs,fact,dim,rows,cores,nodes,price,memGB:mem,taskMB,m,nb,parts,startup,pre,C,H,Hf,Hrun,commF,cost,extraCost,getCost,compCost,idem,progressive,es,repl,oom,fail,split,hotMB,hotLabel,files,outFiles,fileMB,coal,
    t:{scanCS,udfCS,aggCS,sortCS,mergeCS,fileCS,writeCS,CS,evenSec,srcSec,tail,shufSec,ovSec,sinkSeq,sinkPar,computeSec,workSec,listSec,commitSec}});
  /* 正确性 */
  if(W.scd){}
  else if(fact.kind==='delta'){
    if(k.type==='lake'&&k.mode==='overwrite')R.cor.push({k:'wipe',t:`只读到了 ${(fact.d.changeFrac*100).toFixed(1)}% 变化的行，却按整表覆盖写：剩下的 ${(100-fact.d.changeFrac*100).toFixed(1)}% 全被删掉了`,fix:'变更数据要用 MERGE（按主键 upsert），不能覆盖'});
    else if(k.type==='lake'&&k.mode==='append')R.cor.push({k:'dupup',t:'变更行直接追加：一个订单更新一次就多一行，湖里同一单同时有好几个状态',fix:'用 MERGE INTO … ON order_id：有就更新，没有就插入，删除的标记删除'});
  }else if(!idem){
    R.cor.push({k:'dup',t:k.type==='bq'&&k.mode==='stream'?'流式写入只能追加：作业挂了重跑、或者以后再回填一次，同一行会写两遍':k.type==='bq'?'load job 用的是追加（WRITE_APPEND）：重跑一次就多一份':k.type==='es'?'文档 _id 让 ES 自动生成：重试的那批会变成重复文档':'追加写：重跑一次就多一份',
      fix:k.type==='bq'?'BigQuery 用 load job + 按分区覆盖（WRITE_TRUNCATE 写到 表$YYYYMMDD），重跑哪天就整天替换':k.type==='es'?'用业务主键（商品 ID）当 _id：重试只是覆盖同一个文档':'按分区覆盖写（INSERT OVERWRITE 对应日期分区）'})}
  if(dim&&dim.d.pit==='latest')R.cor.push({k:'leak',t:'每条样本都配上「今天」的特征：30 天前的样本拿到的是之后才发生的点击、会议数——特征里偷看了答案（标签泄漏）。离线 AUC 虚高，上线一看效果掉，线上线下预测对不上',fix:'按样本发生的时间点拼特征（point-in-time / as-of join）：每条样本只取 ts ≤ 样本时间的最后一个特征值'});
  if(dim&&dim.d.pit==='daily')R.risks.push({t:'用前一天的日快照：没有泄漏，但训练看到的特征最多旧 24 小时，线上推理用的是 90 秒内的值——两边分布不一样（training-serving skew），预测还是对不上'});
  if(dim&&dim.d.pit==='asof'&&(c.skew==='salt'||c.skew==='aqe')&&fact.hot)R.risks.push({soft:true,t:`${c.skew==='salt'?'加盐':'AQE 拆分'}会把同一个客户的时间线拆到不同 task：as-of 要找「这条样本之前最近的一条特征」，拆开就可能找不到，所以引擎不会这么拆，热点照旧`});
  if(W.write&&W.write.minFileMB&&fileMB<W.write.minFileMB)R.cor.push({k:'small',t:`写出 ${fmt(outFiles)} 个文件，平均 ${size(fileMB)}：下游每次查一天都要打开几十万个文件（每个约 50 ms），查询慢几十倍`,fix:'写之前按分区列 repartition，再加一个随机盐把大国家打散：每个文件约 256 MB'});
  for(const s of srcs)if(s.kafka){if(s.short)R.cor.push({k:'kshort',t:`Kafka 只保留 ${s.d.retDays} 天：要补 ${s.needDays} 天，前面 ${s.needDays-s.avDays} 天的事件早就被删了，补出来的特征是缺的`,fix:'历史回填从 GCS 上的 Parquet 读（那里存着全部历史）；Kafka 只用来跑实时'});
    R.risks.push({soft:true,t:`回放 Kafka 读 ${size(s.mb)}：和线上实时消费者抢 broker 磁盘和网络，实时作业的延迟会被拖高`})}
  if(R.del){const D=R.del;
    if(D.dm==='mor'&&!D.Cd)R.cor.push({k:'legal',t:'merge-on-read 只写了 delete 文件：查询时看不到这些行了，但原来的数据文件里还在——不合并就永远不会被物理删除，法律要求的「删除」没做到',fix:'每两周跑一次 compaction（rewrite_data_files）把标了删除的行真正去掉，再 expire_snapshots 清掉旧快照：7 + 14 + 7 = 28 天 ≤ 30'});
    else if(!D.E)R.cor.push({k:'legal',t:'没跑 expire_snapshots：删除只是生成了一个新快照，旧快照还引用着原来的数据文件——time travel 一下（VERSION AS OF）就能把被删的人查回来，S3 上的文件一直都在',fix:'删除之后跑 expire_snapshots（保留 7 天，够回滚坏写入），再 remove_orphan_files：旧数据文件这时才真正从 S3 上删掉'});
    else if(D.worst>30)R.cor.push({k:'legal',t:`最晚 ${D.worst} 天才真正从 S3 上消失：等这周的删除作业最多 7 天 + 等合并 ${D.Cd} 天 + 旧快照保留 ${D.E} 天，超过法定 30 天`,fix:'合并改成每两周一次：7 + 14 + 7 = 28 天 ≤ 30（或者 copy-on-write：7 + 7 = 14 天，但每周重写整张表，贵）'});
    if(D.dm==='mor'&&!fact.n.col)R.risks.push({soft:true,t:`merge-on-read 找行号只要 user_id 一列，却读了全部列 ${size(D.readMB)}：多读约 ${Math.round(1/fact.d.colFrac)} 倍`})}
  if(R.mau){const M=R.mau;if(M.how==='sum')R.cor.push({k:'sum',t:`把 30 天的 DAU 加起来 ≈ ${fmt(M.sum)}，真实 MAU 约 ${fmt(M.mau)}：一个人 30 天里活跃几天就被算几次，高估约 ${(M.sum/M.mau).toFixed(1)} 倍`,fix:'去重计数不能相加。每天按国家存一个 HLL sketch（可以合并），MAU = 最近 30 个 sketch 求并集再估基数'});
  }
  if(R.scd){const Z=R.scd;
    if(Z.h==='scd1')R.cor.push({k:'hist',t:'MERGE 直接改掉客户的当前值（SCD Type 1）：张三 3 月从「华东 · 普通」搬到「华南 · VIP」，他去年在华东下的单今天再查就算到华南 VIP 头上——去年的报表每天都在变；审计问「去年 6 月 1 日他是什么等级」也查不到',fix:'SCD Type 2：每次变化关掉旧行（valid_to = 变化时间、is_current = false）、插一行新的（valid_from = 变化时间）；订单按 o.ts 落在 [valid_from, valid_to) 里去 join'});
    if(Z.kind==='full'&&Z.h==='scd2')R.risks.push({soft:true,t:`每天全量导出 ${size(Z.full)} 再和当前表比对（shuffle ${size(Z.diff)}），只为找出 ${(W.scd.chg*100).toFixed(1)}% 变化的行`,fix:'用 CDC（Debezium 读 WAL）只拿变化的 1.5 GB：不用每天比对整张表，删除也拿得到'})}
  if(srcs.some(s=>s.inc))R.risks.push({soft:true,t:'按 updated_at 增量导出：看不到被删掉的行；还要求每次改动都更新 updated_at、这一列有索引'});
  if(srcs.some(s=>s.n.type==='pg'&&!s.n.replica&&!s.inc))R.risks.push({t:`在线上主库跑全量导出：几个小时持续 ${K.pgMBs} MB/s 顺序读，线上查询会变慢`});
  if(k.type==='lake'&&k.mode==='merge'&&fact.kind!=='delta')R.risks.push({soft:true,t:'全量数据用 MERGE：每一行都要去目标表里找一遍，比直接按分区覆盖贵得多'});
  /* 打分 */
  const sla=lvl.sla*3600,bud=lvl.budget;const dead=!!(oom||fail);
  const pt={time:dead?0:Hrun<=sla?35:Math.max(0,Math.round(35*(1-(Hrun/sla-1)))),
    cost:cost<=bud?20:Math.max(0,Math.round(20*(1-(cost/bud-1)))),
    cor:R.cor.length?0:25,
    res:dead?0:Hf<=sla?20:Hf<=sla*1.3?10:0};
  let score=pt.time+pt.cost+pt.cor+pt.res;
  for(const r of R.risks)score-=8;
  if(R.risks.some(r=>!r.soft))score=Math.min(score,79);
  if(dead)score=Math.min(score,20);
  if(R.cor.some(x=>x.k==='wipe'||x.k==='serve'||x.k==='kshort'||x.k==='leak'||x.k==='legal'||x.k==='sum'||x.k==='hist'))score=Math.min(score,30);else if(R.cor.length)score=Math.min(score,65);
  if(!dead&&Hrun>sla)score=Math.min(score,65);
  if(cost>bud)score=Math.min(score,cost>bud*1.5?65:79);
  if(lvl._ansCost&&!dead&&cost>Math.max(lvl._ansCost*4,bud*0.6)){score-=8;R.waste=true}
  score=Math.max(0,Math.min(100,Math.round(score)));
  Object.assign(R,{score,letter:LETTER(score),pt,dead,sla,bud});
  if(!opt.noIssues)R.issues=batchIssues(lvl,R);
  return R;
}
function nodesFor(lvl,S,R,target){ // 让 Spark 在 target 秒内跑完至少要几台
  const c=R.c;if(!c||!SPK(c.type))return null;
  for(let n=1;n<=400;n=n<10?n+1:Math.ceil(n*1.15)){const S2=clone(S);const x=S2.nodes.find(q=>q.id===c.id);x.n=n;const r=batchEval(lvl,S2,{noIssues:true});if(!r.dead&&r.Hrun<=target)return n}
  return null}
function batchIssues(lvl,R){
  const I=[];const t=R.t,c=R.c,k=R.k,f=R.fact,sla=R.sla;const W=lvl.work||{};
  const add=(sev,tx,fix)=>I.push({sev,t:tx,fix});
  if(R.oom){const o=R.oom;
    if(o.k==='py')add('e',o.t,'单机装不下也算不完：换 Spark 集群，让几十个核一起分着读');
    if(o.k==='set')add('e',o.t,'别把人装进集合再数：COUNT(DISTINCT user_id) 会被拆成两阶段聚合（先按国家 + user_id 去重），每行都很小；能接受 ±1% 就每天存 HLL sketch');
    if(o.k==='bcast')add('e',o.t,`先列裁剪：join 只要几列，维表读进来就小几十倍，才放得进广播（或者换大内存机型）`);
    if(o.k==='driver')add('e',o.t,`根子是小文件：在表上开定时合并（compaction 到 256 MB），文件数从 ${fmt(R.files)} 降到几千个；把 driver 调到 32 GB 只是止血，executor 还是要一个个去开这些文件`);
    if(o.k==='row2g'||o.k==='row')add('e',o.t,'先把这一行变小：只留每个用户最近 1,000 条（row_number() ≤ 1000 再 collect_list，或 slice），或者先过滤掉已知的机器人账号。加内存、换大机器、AQE、加盐都没用——AQE 只拆 join，加盐的两阶段聚合最后还是要把这个人的 list 拼成一行');
    if(o.k==='skew'&&R.dim&&R.dim.d.pit==='asof')add('e',o.t,'as-of join 不能随便加盐（同一客户的时间线不能拆散）：按（customer_id, 日期）分桶——每天的样本只和当天的特征变更拼，再带上「前一天最后一个值」当起点；最大客户被拆成 30 份');
    else if(o.k==='skew')add('e',o.t,`三种修法：① 开 AQE 倾斜拆分（spark.sql.adaptive.skewJoin.enabled），自动把这个大分区切开；② 手动加盐：热 key 后面拼 0–31 的随机数，维表那边复制 32 份；③ 维表列裁剪后够小的话直接广播 join，根本不 shuffle`)}
  if(R.fail&&R.fail.k==='disk')add('e',R.fail.t,'Window.partitionBy("user_id").orderBy("ts")：每个用户各自排序、各自切会话，数据按用户散到几千个 task；Spark 日志里那句 No Partition Defined for Window operation 就是在提醒这个');
  if(R.fail&&R.fail.k==='glacier')add('e',R.fail.t,`先发 RestoreObject（几十万个对象用 S3 Batch Operations 批量发）：Bulk 48 小时、$2.5/TB 最便宜；只恢复要的 ${f.d.needDays} 天分区`);
  if(R.fail&&R.fail.k==='gexp')add('e',R.fail.t,`Deep Archive 只能选 Standard（12 小时，$20/TB）或 Bulk（48 小时，$2.5/TB）；业务给 ${lvl.sla} 小时，选 Bulk`);
  if(R.fail&&R.fail.k==='gexpire')add('e',R.fail.t,'副本天数 ≥ 恢复时长 + 作业时长 + 挂一次重跑：Bulk 48 小时 + 约 2 小时 → 留 3 天');
  if(R.fail&&R.fail.k==='es429')add('e',R.fail.t,`写入端才是瓶颈：开「限制写入并发」让 Spark 推的量 ≈ ES 能吃的量（约 ${fmt(R.es.rate)} 条/秒），或者导入期间副本设 0、关 refresh，再不够就加 ES 数据节点`);
  for(const x of R.cor)add('e',x.t,x.fix);
  const slow=!R.dead&&R.Hrun>sla,pricey=R.cost>R.bud;
  if(R.glc&&(R.glc.tier==='std'||R.glc.tier==='bulk')){const G=R.glc;
    if(!f.n.part)add(pricey?'w':'t',`恢复了全部 ${G.years} 年 ${Math.round(G.tb)} TB：恢复费 ${money(G.rCost)}，临时副本 ${money(G.tmp)}`,`只恢复要的 ${f.d.needDays} 天：按 dt= 前缀列出对象再发 RestoreObject，约 ${Math.round(f.d.tb*f.d.needDays/f.d.days)} TB`);
    if(G.tier==='std'&&pricey)add('w',`Standard 恢复 $20/TB：${Math.round(G.tb)} TB 光恢复费就 ${money(G.rCost)}`,`业务给 ${lvl.sla} 小时，Bulk（48 小时、$2.5/TB）来得及，便宜 8 倍`);
    if(G.days>3&&(pricey||R.waste))add('w',`临时副本留 ${G.days} 天：${Math.round(G.tb)} TB × $23/TB·月 × ${G.days}/30 = ${money(G.tmp)}`,'留够「恢复 + 跑完 + 挂一次重跑」就行：Bulk 是 3 天');
    if(f.n.col)add('t',`恢复是按整个对象的：列裁剪让读和算少了 ${Math.round((1-f.d.colFrac)*100)}%，但恢复费和临时副本还是按 ${Math.round(G.tb)} TB 算`,'面试里主动说：冷存储省的是存储费，代价是取回费 + 等待时间；常要回查的数据别放 Deep Archive，放 Glacier Instant Retrieval / Standard-IA')}
  if(R.scd&&R.scd.h==='snap')add(pricey?'w':'t',`每天存一份 ${size(R.scd.full)} 的全量快照：一年 365 份，平均约 ${Math.round(W.scd.fullGB*(W.scd.keepDays+1)/2/1000)} TB 在 S3 上 ≈ ${money(R.scd.stor)}/天`,`SCD2 只存变化：每天 ${(W.scd.chg*100).toFixed(1)}%（${size(R.scd.chg)}），一年的历史也就约 ${size(W.scd.fullGB*W.scd.chg*W.scd.keepDays*1000)}；查任意一天 = WHERE valid_from <= d AND d < valid_to`);
  if(R.scd&&R.scd.h==='scd2')add('t','订单按时间区间去 join SCD2（o.ts 落在 [valid_from, valid_to)）是范围 join，比等值 join 慢','先按 customer_id 等值 join，再在同一个客户的几行版本里按时间挑；或者事实表写入时就带上当时的 customer_sk（代理键），报表直接等值 join');
  if(R.bkj&&(f.d.bucket||(R.dim&&R.dim.d.bucket))&&c.join==='shuffle'&&!(R.bkj.fact&&R.bkj.dim)&&R.bkj.sh>1e6)add(slow||pricey?'w':'t',`sort-merge join 每天都要把 ${size(R.bkj.sh)} 在集群里重新 shuffle + 排序：光这一步 ${fmt(t.sortCS/3600)} 核时，网络 ${dur(t.shufSec)}`,`两张表都按 user_id 分成同样多的桶（bucketBy(${f.d.bucket||R.dim.d.bucket}, "user_id").sortBy("user_id")；Iceberg 叫 storage-partitioned join）：同号的桶直接对着读、已经排好序，join 不用 shuffle。至少把大的那张（${f.d.short||f.d.label}）分桶`);
  if(R.del&&R.del.dm==='cow')add(pricey?'w':'t',`copy-on-write：5,000 个人散在每一天的分区里，约 ${Math.round(W.del.touch*100)}% 的文件都含至少一个人 → 每周重写 ${size(R.del.touched)}；旧文件还要随快照留 ${R.del.E||'∞'} 天，多存 ${R.del.extraTB.toFixed(1)} TB ≈ ${money(R.del.stor)}/周`,'merge-on-read：只扫 user_id 一列找出行号，写 position delete 文件（几 GB）；每两周 compaction 一次，才把删掉的行物理去掉');
  if(R.del&&R.del.dm==='mor'&&R.del.Cd)add('t',`合并之前查询要多读 delete 文件（每周约 ${size(R.del.writeMB)}），扫描慢几个百分点；${R.del.Cd} 天合并一次就清掉`,'面试里主动说：merge-on-read 是把写的代价挪到读和合并上');
  if(R.mau&&R.mau.how==='hll')add('t',`HLL 是估算：lg_k=14 误差约 ±${(R.mau.err*100).toFixed(1)}%，产品接受 ±1%`,'财务对账要精确数就不能用 HLL：那种口径每天存（日期, user_id）去重表，月底精确算一次');
  if(R.mau&&R.mau.how==='distinct'&&(slow||pricey))add('w',`每天重扫 30 天：读 ${size(R.mau.mb)}、${rowsT(R.mau.rows)}，聚合 ${fmt(t.aggCS/3600)} 核时——其中 29 天昨天已经算过一遍了`,'增量：每天只算昨天那 1 天，按国家存一份 HLL sketch（可合并）；MAU = 最近 30 个 sketch 求并集，几秒钟');
  if(f.n.type==='pq'&&f.d.needDays&&f.d.needDays<f.d.days&&!f.n.part)add(slow||pricey?'w':'t',`这次只需要 ${f.d.needDays} 天，却扫了全部 ${f.d.days} 天（${size(f.mb)}）`,'在 Parquet 上打开分区裁剪：WHERE dt BETWEEN …，只读这几天的目录');
  for(const s of R.srcs)if(s.n.type==='pq'&&s.d.colFrac&&!s.n.col&&(slow||pricey||R.oom||s.dim))add(slow||pricey||s.dim?'w':'t',`「${s.d.label}」读了所有列：${size(s.mb)}，其实只要 ${s.d.cols||'几列'}`,`打开列裁剪：Parquet 是列式的，只读要的列，字节只剩 ${Math.round(s.d.colFrac*100)}% → ${size(s.mb*s.d.colFrac)}`);
  if(W.udf&&!c.vec&&t.udfCS>t.CS*0.5&&(slow||pricey))add('w',`逐行 Python UDF 占了 ${fmt(t.udfCS/3600)} 核时（每核 ${fmt(W.udf.plain)} 行/秒）`,`改 pandas 向量化 UDF（Arrow 一批批传）：每核 ${fmt(W.udf.vec)} 行/秒，核时降到 ${fmt(t.udfCS*W.udf.plain/W.udf.vec/3600)}`);
  if(c.type==='py'&&slow)add('w',`单机算力就这么多：${fmt(t.CS/3600)} 核时 ÷ ${R.cores} 个进程 ≈ ${dur(t.CS/R.cores)}${R.nb>1&&k.type==='bq'&&k.mode==='load'?`，再加上一天一个 load job 串行 ${R.nb} 次（${dur(t.sinkSeq)}）`:''}`,'换 Spark 集群：几十个核一起读、一起算');
  if(f.kafka&&t.srcSec>sla*0.3)add(slow?'w':'t',`回放 Kafka：${f.n.parts||32} 个分区 × ${K.kafkaPart} MB/s = ${fmt((f.n.parts||32)*K.kafkaPart)} MB/s，读 ${size(f.mb)} 要 ${dur(t.srcSec)}，而且读不到列裁剪`,'历史从 GCS Parquet 读：几十个核并行读、只读要的列、只读要的日期分区');
  else if(t.srcSec>sla*0.5)add(slow?'w':'t',`Postgres 导出 ${K.pgMBs} MB/s：读 ${size(f.mb)} 要 ${dur(t.srcSec)}，再多机器也快不了`,'只拿变化的行：CDC（Debezium 读 WAL）最好；退一步按 updated_at 增量导出');
  if(R.es&&t.sinkPar>t.computeSec*1.2&&(slow||R.fail))add('w',`ES 写入是瓶颈：${fmt(R.es.eff)} 条/秒 × ${rowsT(R.rows)} → ${dur(t.sinkPar)}`,`导入期间副本数设 0、refresh_interval 设 -1（每个节点约 ${fmt(K.esNode*K.esFast)} 条/秒，是平时的 ${K.esFast} 倍），导完再改回来；还不够就加数据节点`);
  if(R.files&&t.fileCS>t.scanCS)add(slow||pricey||R.oom?'w':'t',`${fmt(R.files)} 个小文件（平均 ${size(R.srcs.reduce((a,s)=>a+s.d.tb*1e6*(s.n.part&&s.d.needDays?s.d.needDays/s.d.days:1),0)/R.files)}）：每个打开约 50 ms，光开文件就 ${fmt(t.fileCS/3600)} 核时，是真正读数据（${fmt(t.scanCS/3600)} 核时）的 ${Math.round(t.fileCS/t.scanCS)} 倍；S3 GET 每跑一次还要 ${money(R.getCost)}`,'在表上开定时合并（Iceberg rewrite_data_files / Delta OPTIMIZE，合到 256 MB）；上游写入也要攒批，按 128–256 MB 滚动文件');
  if(R.coal)add(slow?'w':'t',`coalesce(20) 不只是少写文件：shuffle 之后的整个阶段（去重 + 写 ${size(W.write.outGB*1000)}）都挤在 20 个 task 上，${R.cores} 个核只用了 20 个`,'换成 repartition：多一次 shuffle，但前面的阶段照样全并行；再按分区列 + 随机盐分发，文件又少又匀');
  if(t.commitSec>R.H*0.25)add(slow?'w':'t',`提交 ${fmt(R.outFiles)} 个输出文件要 ${dur(t.commitSec)}（driver 一个个登记到表里）`,'少写文件：写之前按分区列 repartition');
  if(W.group&&c.skew!=='none'&&R.oom)add('t',`你开了${c.skew==='aqe'?' AQE':'加盐'}，但这里不是 join：一个人的 list 最后还是要拼成一行`,'从业务上把这一行变小（只留最近 N 条 / 过滤机器人）');
  if(R.nb>1&&t.ovSec>R.H*0.2&&SPK(c.type))add(slow?'w':'t',`分批太碎：${R.nb} 批 × 每批调度 ${K.batchOv} 秒${k.type==='bq'&&k.mode==='load'?` + load job ${K.loadJob} 秒`:''} = ${dur(t.ovSec+t.sinkSeq)}`,'批开大一点（比如 30 天一批）：挂了只重跑一批，调度次数也少');
  if(t.tail>R.H*0.15&&!R.oom&&!R.fail)add('w',`热点拖尾：别的 task 都跑完了，${R.hotLabel||'最大的分区'} 那个 task 还要 ${dur(t.tail)}${c.type==='beam'?'（加机器没用：一个 key 只能在一个 worker 上遍历）':''}`,c.type==='beam'?'把 GroupByKey + 遍历换成 Combine.perKey（计数、求和这类可以合并的聚合）：每个 worker 先局部聚合再 shuffle，最大客户被拆到所有 worker 上；实在不能合并的用 withHotKeyFanout':W.write&&c.wmode==='rp'?`按国家 repartition 后，${W.write.topLabel} 的 ${Math.round(W.write.topShare*100)}% 全由一个 task 串行写：再加一个随机盐 repartition(country, salt)，让大国家分给几十个 task`:W.win&&c.win!=='part'?'给窗口加 partitionBy(user_id)':'开 AQE 倾斜拆分或加盐；能广播就广播');
  if(slow&&SPK(c.type)&&!R.oom&&!R.fail&&!(c.type==='beam'&&t.tail>R.H*0.3)){const n=lvl._curS?nodesFor(lvl,lvl._curS,R,sla*0.75):null;if(n&&n>c.n)add('w',`照现在的配置要 ${dur(R.Hrun)}，超过 SLA ${dur(sla)}`,`加机器：大约 ${n} 台能在 SLA 的 75% 内跑完（批处理加机器几乎不加钱：核时不变，只是更快）`)}
  if(k.type==='bq'&&k.mode==='stream')add(pricey?'e':'w',`流式写入按未压缩字节收费：${rowsT(R.rows)} × ${f.d.rowB||300} B ≈ ${size(R.rows*(f.d.rowB||300)/1e6)} → ${money(R.extraCost)}`,'回填用 load job：先写 Parquet 到 GCS，再 bq load，导入不要钱，还能按分区覆盖');
  if(c.type==='spark'&&c.mach==='hm8'&&(R.mem.need<R.mem.cap*0.5||!R.dim)&&pricey)add('w','大内存机型贵 33%，但这关内存不是瓶颈','换回 8 核 32G');
  if(!R.dead&&R.Hf>sla&&c.type!=='beam')add('w',R.nb>1?`挂一次要 ${dur(R.Hf)}，超过 SLA`:`没分批：跑到 60% 挂一次只能从头再来，总共 ${dur(R.Hf)}${c.spot?'（spot 机器随时会被收回，等于一定会挂）':''}`,R.nb>1?'加机器留出余量':'按日期分批：每批 30 天、跑完一批提交一批；挂了只重跑那一批（前提是写入能按分区覆盖，重跑不重复）');
  if(c.spot&&R.nb>1&&R.idem)add('t','spot 便宜 70%，分批 + 覆盖写让它被收回也不怕','保持');
  else if(!c.spot&&R.nb>1&&R.idem&&c.type==='spark'&&pricey)add('t','已经分批且覆盖写，可以放心用 spot','打开 spot：便宜 70%');
  for(const r of R.risks)add(r.soft?'t':'w',r.t,r.fix||(/回放 Kafka/.test(r.t)?'历史从 GCS 读；回填和实时作业彻底分开（两个 Dataflow 作业、两套资源）':/切过去之前没校验/.test(r.t)?'切指针前先比：行数 vs 源数据、每个特征的均值/空值率/分布 vs 旧版本，差太多就不切':/推理 p95/.test(r.t)?'写入再限低一点，或者临时加在线库节点':/429/.test(r.t)?'开「限制写入并发」，或者 Spark 少开几台，让推的量 ≈ ES 能吃的量':r.soft?'能接受就在面试里主动说出来':'从只读副本导出，或者改用 CDC'));
  if(pricey)add('w',`花了 ${money(R.cost)}，预算 ${money(R.bud)}`,'看上面哪一项最贵先砍哪一项');
  if(R.waste)add('t',`花了 ${money(R.cost)}，标准做法大约 ${money(lvl._ansCost)}`,'看看哪里配多了（机型、台数、ES 节点）');
  const order={e:0,w:1,t:2};return I.sort((a,b)=>order[a.sev]-order[b.sev]);
}

/* ---------- 流处理 ---------- */
const CURVE=[.45,.45,.45,.45,.45,.45,.45,.8,.8,.8,1,1,1,1,1,1,1,1,1.4,1.4,2,2,1.4,.8];// 相对白天均值，晚 8–10 点 ×2
const curveAt=h=>{const i=Math.floor(h)%24;return CURVE[i]};
function streamEval(lvl,S,opt={}){
  const A=analyze(lvl,S);const R={mode:'stream',A,issues:[],risks:[],cor:[],ok:A.ok,lvl};
  if(!A.ok){Object.assign(R,{score:0,letter:'F',cost:0,util:Infinity,fresh:Infinity,pt:{thr:0,fresh:0,files:0,eo:0,cost:0}});R.issues=A.prob.map(t=>({sev:'e',t,fix:'把「Kafka → Flink → 湖表」连通：从组件右边的圆点拉线。'}));return R}
  const c=withDef(A.c),k=withDef(A.snks[0]),src=withDef(A.srcs[0]);const d=lvl.ds[src.ds];
  const base=d.eps*d.kb/1000,peak=base*2,avg=base*CURVE.reduce((a,b)=>a+b,0)/24;
  const m=MACH[c.mach]||MACH.std8;const cores=c.n*m.vcpu;const P=src.parts||32;const par=Math.min(cores,P);
  let cap=par*K.streamCore,hotW=0;
  if(c.shuf){hotW=peak*d.topShare;cap=Math.min(cap,K.streamCore/d.topShare)}
  if(lvl.dedup)cap=par*(c.sb==='rocks'?K.dedupRocks:c.sb==='heap'?K.dedupHeap:K.streamCore);
  const util=peak/cap;const ck=c.ckpt;
  let fresh=!ck?Infinity:util>1?Infinity:(ck+30)/60;
  const fpc=c.shuf?Math.min(par,d.fanout):par*d.fanout;
  const fileMB=ck?avg*ck/fpc:0,filesHour=ck?fpc*3600/ck:0;
  const compCost=k.compact?avg*730*3600/K.compactCore/3600/m.vcpu*m.price:0;
  const mergeX=k.mode==='merge'&&!lvl.late?1.5:1;
  let cost=c.n*m.price*730*mergeX+compCost;
  /* 去重状态 */
  if(lvl.dedup){const D=lvl.dedup;const tl=x=>{let f=1;for(const [mn,v] of D.tail)if(x>=mn)f=v;return f};const sb=c.sb||'heap';
    const kMin=d.eps*(avg/base)*60;const ttl=c.ttl||0;const B=sb==='rocks'?K.keyRocks:K.keyHeap;
    const keys=sb==='none'?0:ttl?kMin*ttl:kMin*1440*30;const stGB=keys*B/1e9;const dayGB=kMin*1440*B/1e9;
    const heapCap=c.n*m.mem*K.heapFrac;const diskCap=c.n*K.localDisk/1000*0.7;
    const inc=!!c.inc&&sb==='rocks';const ckGB=sb==='none'?0:inc?kMin*(ck||60)/60*K.keyRocks*2/1e9:keys*K.keyRocks/1e9;
    const ckSec=ck?ckGB*1000/(c.n*K.ckUp):0;const dupLeft=sb==='none'?D.rate:ttl?D.rate*tl(ttl):0;
    const fullDays=sb==='none'||ttl?Infinity:(sb==='rocks'?diskCap:heapCap)/dayGB;
    const s3=keys*K.keyRocks/1e12*K.s3TBm;cost+=s3;
    R.dd={sb,ttl,kMin,keys,stGB,dayGB,heapCap,diskCap,inc,ckGB,ckSec,dupLeft,fullDays,s3,in1:1-tl(ttl||1440)};
    if(ck&&isFinite(fresh))fresh=ckSec>K.ckTimeout?Infinity:(Math.max(ck,ckSec)+30)/60;
    const heapOOM=sb==='heap'&&(ttl?stGB:dayGB)>heapCap;
    if(sb==='none')R.cor.push({k:'nodd',t:`没去重：${Math.round(D.rate*100)}% 的事件是重发的，原样写进湖里，下游按点击计费就多收 ${Math.round(D.rate*100)}%`,fix:'按 event_id 去重：keyBy(event_id)，状态里记住见过的 id；TTL 要覆盖重复最晚到达的时间（24 小时）'});
    if(heapOOM)R.cor.push({k:'heapoom',t:`去重状态放在堆内存：${ttl?(ttl>=60?ttl/60+' 小时':ttl+' 分钟'):'一天'}内的 event_id 有 ${fmt(ttl?keys:kMin*1440)} 个 × 约 ${K.keyHeap} B ≈ ${size((ttl?stGB:dayGB)*1000)}，${c.n} 台只能给状态 ${heapCap} GB → 一直 Full GC、OOM，作业反复重启`,fix:`state backend 换 RocksDB：状态放本地 SSD、每个 key 约 ${K.keyRocks} B，内存只当缓存；24 小时约 ${size(kMin*1440*K.keyRocks/1e6)}`});
    else if(sb!=='none'&&!ttl)R.cor.push({k:'grow',t:`状态没设 TTL：event_id 只进不出，每天多 ${size(dayGB*1000)}，约 ${fullDays.toFixed(1)} 天后${sb==='rocks'?'本地盘':'内存'}写满，作业挂掉`,fix:'StateTtlConfig 设 24 小时（= 重复最晚多久到），过期的 key 在 RocksDB compaction 时自动清掉'});
    if(sb==='rocks'&&ttl&&stGB>diskCap)R.cor.push({k:'disk',t:`去重状态 ${size(stGB*1000)} 超过 ${c.n} 台本地盘能用的 ${Math.round(diskCap)} GB`,fix:'加 TaskManager：状态按 key 分散到每台'});
    if(sb!=='none'&&!heapOOM&&dupLeft>=D.max)R.cor.push({k:'dupleft',t:`TTL 只有 ${ttl>=60?ttl/60+' 小时':ttl+' 分钟'}：${Math.round((1-tl(ttl))*100)}% 的重复在这之内到、能挡住；剩下 ${(dupLeft*100).toFixed(2)}% 的事件是过了 TTL 才到的重复（App 离线后重发），又被当成新点击写进去——要求 < ${(D.max*100).toFixed(2)}%`,fix:'TTL 要覆盖重复最晚到达的时间：24 小时；状态变大就用 RocksDB + 增量 checkpoint 扛'});
    if(ck&&ckSec>K.ckTimeout)R.cor.push({k:'ckto',t:`每次 checkpoint 都把全部状态 ${size(ckGB*1000)} 传到 S3：${c.n} 台 × ${K.ckUp} MB/s 要 ${dur(ckSec)}，超过默认超时 10 分钟 → checkpoint 一直失败，Iceberg 永远不提交`,fix:'打开增量 checkpoint（RocksDB 只传新写的 SST 文件，每分钟几百 MB）'})}
  /* 挂了 N 小时：Kafka 留多久、恢复后多快追平 */
  if(lvl.outage){const O=lvl.outage;const ret=src.ret??24;const keepH=ret==='tier'?168:ret;const bn=Math.max(c.n,c.burst||0);const bcores=bn*m.vcpu;const bpar=Math.min(P,bcores);
    const bcap=bpar*K.streamCore;const backlog=base*O.hours*3600;const catchSec=bcap>base?backlog/(bcap-base):Infinity;
    const hourTB=avg*3600/1e6;const retCost=hourTB*Math.min(keepH,24)*K.kRF*K.kTBm*(ret==='tier'?1:keepH/Math.min(keepH,24))+(ret==='tier'?hourTB*(168-24)*K.s3TBm:0);
    const burstCost=bn>c.n&&isFinite(catchSec)?(bn-c.n)*m.price*(catchSec+180)/3600*O.perMonth:0;
    const lostH=Math.max(0,O.hours-keepH);cost+=retCost+burstCost;
    R.out={ret,keepH,bn,bcores,bpar,bcap,backlog,catchSec,hourTB,retCost,burstCost,lostH};
    if(lostH>0)R.cor.push({k:'lost',t:`Kafka 只保留 ${keepH} 小时：作业挂了 ${O.hours} 小时，最早那 ${lostH} 小时的 ${size(base*lostH*3600)} 消息在恢复前就被删了——永远丢了`,fix:`retention 要覆盖「最长可能挂多久」再留余量：24 小时（每小时 ${hourTB.toFixed(2)} TB × 3 副本，约 ${money(hourTB*K.kRF*K.kTBm)}/月 每小时 retention）`});
    else if(keepH<O.hours*4)R.risks.push({soft:true,t:`retention ${keepH} 小时只有最坏故障的 ${(keepH/O.hours).toFixed(0)} 倍余量：周末夜里没人值班、或者修好后发现要从更早重放，就不够`,fix:'retention 设 24 小时；更久的回放从湖里的原始数据读'});
    if(!lostH&&catchSec>O.catchMin*60)R.risks.push({t:`恢复后追平要 ${isFinite(catchSec)?dur(catchSec):'追不上'}，要求 ${O.catchMin} 分钟：${bpar<bcores?`扩到 ${bcores} 核，但只有 ${P} 个分区，只能 ${P} 个并行`:`只有 ${bpar} 个并行 × ${K.streamCore} MB/s = ${fmt(bcap)} MB/s，减掉还在进来的 ${fmt(base)} MB/s`}`,
      fix:bpar<bcores?`分区数按「追积压」规划：(${fmt(base)} + ${size(backlog)} ÷ ${O.catchMin*60} 秒) ÷ ${K.streamCore} MB/s ≈ ${Math.ceil((base+backlog/(O.catchMin*60))/K.streamCore)} 个并行 → 64 个分区（建 topic 时就要定，之后加分区会打乱 key → 分区的映射）`:`恢复时临时扩容：至少 ${Math.ceil((base+backlog/(O.catchMin*60))/K.streamCore)} 核 → ${Math.ceil((base+backlog/(O.catchMin*60))/K.streamCore/m.vcpu)} 台，追平后缩回去（只按那 1 小时计费）`})}
  const recover=90+(ck||0);const back=peak*recover;const catchup=cap>peak?back/(cap-peak):Infinity;
  if(lvl.late){const L=lvl.late;const ev=c.time==='event';const wm=ev?c.wm:0;const lm=ev?c.late:'drop';
    const tail=x=>{let f=1;for(const [mn,v] of L.tail)if(x>=mn)f=v;return f};
    const dropped=!ev?0:lm==='drop'?tail(wm):lm==='update'?tail(wm+L.allowMin):0;
    if(isFinite(fresh))fresh=wm+(ck+30)/60;
    if(lm==='side')cost+=L.sideCost;
    R.lt={ev,wm,lm,dropped,late1:tail(1),open:wm+(lm==='drop'?0:L.allowMin)};
    if(!ev)R.cor.push({k:'proc',t:`按处理时间开窗：约 ${Math.round(tail(1)*100)}% 的订单晚到 1 分钟以上（地铁里、飞机上、App 在后台），晚到跨了整点的就被算进「上报的那个小时」——每小时收入和订单真实发生的时间对不上，回放历史也算不出同样的数`,fix:'按事件时间（订单的 created_at）开窗；watermark 决定等多久才出这个小时的数'});
    else if(dropped>=0.005)R.cor.push({k:'drop',t:`watermark 只等 ${wm<1?Math.round(wm*60)+' 秒':wm+' 分钟'}：晚到更久的 ${(dropped*100).toFixed(dropped<0.01?1:0)}% 订单直接被丢掉，每小时收入少算 ${(dropped*100).toFixed(dropped<0.01?1:0)}%`,fix:`watermark 设 10 分钟（覆盖 99%），再「允许迟到 ${L.allowMin/60} 小时」让晚到的更新那一小时；更晚的进侧输出，凌晨批作业补`});
    else if(dropped>0)R.risks.push({t:`晚到 ${L.allowMin/60} 小时以上的 ${(dropped*100).toFixed(1)}% 订单（手机离线一整晚）还是被丢了：看板差 ${(dropped*100).toFixed(1)}%，财务月底对账对不上`});
    if(ev&&lm!=='drop'&&k.mode==='append')R.cor.push({k:'lupd',t:'允许迟到以后，同一个小时会先出一次数、晚到的再出一次更新：追加写就变成同一个（小时, 国家）有好几行，看板 SUM 起来重复计算',fix:'写入用 MERGE INTO … ON (hour, country)：有就更新、没有就插入'})}
  Object.assign(R,{c,k,src,d,base,peak,avg,cores,P,par,cap,util,ck,fresh,fpc,fileMB,filesHour,compCost,cost,recover,catchup,hotW,m});
  if(k.mode==='overwrite')R.cor.push({k:'ow',t:'每次 checkpoint 都按分区覆盖：这个小时分区里只剩最近一批，前面的全被冲掉',fix:'事件只增不改，用追加；Flink 的 Iceberg sink 在 checkpoint 时原子提交，不会重复'});
  if(!ck)R.cor.push({k:'nock',t:'checkpoint 关了：Iceberg sink 只在 checkpoint 时提交，数据永远不可见；挂了也不知道从哪个 offset 接着读',fix:'打开 checkpoint：offset 和湖表提交一起做（两阶段提交），挂了从上一个 checkpoint 接着跑，不丢不重'});
  if(k.mode==='merge'&&!lvl.late)R.risks.push({soft:true,t:'事件只增不改，MERGE 每次都要去目标表里找匹配，白白多花约 50% 的算力'});
  const bud=lvl.budget;
  const pt={thr:util<=0.8?35:util<=1?20:0,fresh:fresh<=lvl.freshMin?20:fresh<=lvl.freshMin*2?8:0,files:lvl.late&&ck?15:(fileMB>=64||k.compact)&&ck?15:fileMB>=16?7:0,eo:ck&&k.mode!=='overwrite'?15:0,cost:cost<=bud?15:Math.max(0,Math.round(15*(1-(cost/bud-1))))};
  let score=pt.thr+pt.fresh+pt.files+pt.eo+pt.cost;
  for(const r of R.risks)score-=8;
  if(util>1)score=Math.min(score,55);
  if(isFinite(fresh)&&fresh>lvl.freshMin)score=Math.min(score,79);
  if(ck&&fileMB<32&&!k.compact&&!lvl.late)score=Math.min(score,79);
  if(R.risks.some(r=>!r.soft))score=Math.min(score,79);
  if(lvl.late&&isFinite(fresh)&&fresh>lvl.freshMin*2)score=Math.min(score,60);
  if(R.out&&!R.out.lostH&&R.out.catchSec>lvl.outage.catchMin*60*2)score=Math.min(score,60);
  if(R.cor.length)score=Math.min(score,30);
  if(cost>bud)score=Math.min(score,cost>bud*1.5?65:79);
  if(lvl._ansCost&&cost>lvl._ansCost*2){score-=8;R.waste=true}
  score=Math.max(0,Math.min(100,Math.round(score)));
  Object.assign(R,{score,letter:LETTER(score),pt,bud});
  if(!opt.noIssues)R.issues=streamIssues(lvl,R);
  return R;
}
function streamIssues(lvl,R){
  const I=[];const add=(sev,t,fix)=>I.push({sev,t,fix});const c=R.c,d=R.d;
  for(const x of R.cor)add('e',x.t,x.fix);
  if(R.util>1){
    if(c.shuf&&R.hotW>K.streamCore)add('e',`按（小时, 国家）hash 分发后，最大的国家占 ${Math.round(d.topShare*100)}%：高峰 ${fmt(R.hotW)} MB/s 全压在一个 writer 上（单核只能写 ${K.streamCore} MB/s）`,'别按低基数的键 hash：保持每个 writer 都写所有分区，小文件交给定时合并');
    else if(R.cores>R.P&&R.P*K.streamCore<R.peak)add('e',`Kafka 只有 ${R.P} 个分区，最多 ${R.P} 个消费者：并行度卡在 ${R.par}，高峰 ${fmt(R.peak)} MB/s 要 ${Math.ceil(R.peak/K.streamCore)} 个核才吃得下`,`把 topic 扩到 ${[64,128,256].find(p=>p*K.streamCore*0.8>=R.peak)||256} 个分区（分区只能加不能减，提前规划）`);
    else add('e',`高峰 ${fmt(R.peak)} MB/s，现在只能消费 ${fmt(R.cap)} MB/s：晚上延迟会一直涨`,`加 TaskManager：每核 ${K.streamCore} MB/s，留 20% 余量要 ${Math.ceil(R.peak/K.streamCore/0.8)} 个核以上（同时分区数也要够）`)}
  else if(R.util>0.8)add('w',`高峰负载 ${Math.round(R.util*100)}%：挂一台或者流量再涨一点就追不上`,'留 20% 以上余量');
  if(R.cores>R.P)add('w',`Kafka ${R.P} 个分区，Flink 却开了 ${R.cores} 个核：多出来的 ${R.cores-R.P} 个核闲着`,'分区数 ≥ 并行度');
  if(R.lt&&isFinite(R.fresh)&&R.fresh>lvl.freshMin)add('w',`整点后 ${R.fresh.toFixed(1)} 分钟才出这个小时的数：要先等 watermark ${R.lt.wm<1?Math.round(R.lt.wm*60)+' 秒':R.lt.wm+' 分钟'}，再等一次 checkpoint 提交；要求 ${lvl.freshMin} 分钟`,`watermark 不用等到最晚的那一条：设 10 分钟（覆盖 99%），更晚的靠「允许迟到」再更新`);
  else if(R.ck&&isFinite(R.fresh)&&R.fresh>lvl.freshMin)add('w',`新鲜度 ${R.fresh.toFixed(1)} 分钟：Iceberg 只在 checkpoint 时提交，超过要求的 ${lvl.freshMin} 分钟`,'checkpoint 改成 1 分钟');
  if(R.ck&&R.fileMB<64&&!R.k.compact&&!lvl.late)add('w',`小文件：每次提交 ${fmt(R.fpc)} 个文件（${R.par} 个 writer × ${c.shuf?1:d.fanout} 个国家分区），平均 ${R.fileMB.toFixed(1)} MB，一小时 ${fmt(R.filesHour)} 个`,'湖表上开定时合并（Iceberg rewrite_data_files，每小时把上一个小时合成 512 MB 的文件）；查询扫的文件数少几百倍');
  if(R.ck===10)add('t','10 秒一次 checkpoint：提交太频繁，元数据和小文件都爆炸','1 分钟足够满足 5 分钟新鲜度');
  if(R.dd&&R.ck&&R.dd.ckSec>R.ck&&R.dd.ckSec<=K.ckTimeout)add(isFinite(R.fresh)&&R.fresh>lvl.freshMin?'w':'t',`全量 checkpoint：每次把 ${size(R.dd.ckGB*1000)} 状态传到 S3 要 ${dur(R.dd.ckSec)}，比间隔 ${ckName(R.ck)}还长，实际每 ${dur(R.dd.ckSec)} 才提交一次`,'打开增量 checkpoint：只传这段时间新写的 SST 文件（每分钟约 '+size(R.dd.kMin*K.keyRocks*2/1e6)+'）');
  if(R.out&&R.out.ret===168)add(R.cost>R.bud?'w':'t',`Kafka 本地盘留 7 天：每小时 ${R.out.hourTB.toFixed(2)} TB × 168 小时 × 3 副本 ≈ ${Math.round(R.out.hourTB*168*3)} TB 盘，${money(R.out.retCost)}/月`,'只为扛故障，24 小时够了；要回放更久，用分层存储（旧段放 S3）或者从湖里的原始数据读');
  for(const r of R.risks)add(r.soft?'t':'w',r.t,r.fix?r.fix:R.lt?'更晚的进侧输出（side output）存原始订单，凌晨批作业按事件时间重算昨天、MERGE 回去':'改回追加');
  if(R.cost>R.bud)add('w',`每月 ${money(R.cost)}，预算 ${money(R.bud)}`,'机器开多了，或者用了大机型');
  if(R.waste)add('t',`每月 ${money(R.cost)}，标准做法约 ${money(lvl._ansCost)}`,'看看哪里配多了');
  const order={e:0,w:1,t:2};return I.sort((a,b)=>order[a.sev]-order[b.sev]);
}
/* ---------- 实时特征（Kafka → Beam 流 → 特征库）---------- */
function featEval(lvl,S,opt={}){
  const A=analyze(lvl,S);const R={mode:'feat',A,issues:[],risks:[],cor:[],ok:A.ok,lvl};
  if(!A.ok){Object.assign(R,{score:0,letter:'F',cost:0,util:Infinity,fresh:Infinity,p95:Infinity,pt:{thr:0,fresh:0,serve:0,cor:0,cost:0}});R.issues=A.prob.map(t=>({sev:'e',t,fix:'把「Kafka → Beam → 特征库」连通：从组件右边的圆点拉线。'}));return R}
  const c=withDef(A.c),k=withDef(A.snks[0]),src=withDef(A.srcs[0]);const d=lvl.ds[src.ds];
  if(c.type!=='beam'||k.type!=='fs'){Object.assign(R,{ok:false,score:0,letter:'F',cost:0,util:Infinity,fresh:Infinity,p95:Infinity,pt:{thr:0,fresh:0,serve:0,cor:0,cost:0}});R.issues=[{sev:'e',t:'这关要 Beam 流作业写进特征库',fix:'Kafka → Beam / Dataflow → 特征库'}];return R}
  const avgEv=d.eps,peakEv=d.eps*Math.max(...CURVE_CRM),mbs=avgEv*d.kb/1000,peakMBs=peakEv*d.kb/1000;
  const m=MACH[c.mach]||MACH.df4;const cores=c.n*m.vcpu;const P=src.parts||32;const par=cores;
  const perW=m.vcpu*K.beamEv/(src.key==='customer'?1:K.keyShuf);
  let cap=c.n*perW;const readEv=P*K.kafkaPart*1000/d.kb;cap=Math.min(cap,readEv);const beamCap=cap;let apiCap=Infinity;
  if(c.enrich==='api')apiCap=K.crmApi;else if(c.enrich==='cache')apiCap=K.crmApi/(1-K.cacheHit);
  cap=Math.min(cap,apiCap);
  const util=peakEv/cap;const T=c.trig;
  /* 一天按分钟模拟：自动扩缩容时容量跟着需求走，但扩容晚 4 分钟（提前扩容则看后 10 分钟的需求） */
  const auto=lvl.autoscale&&c.auto!=='off';const inAt=mi=>avgEv*CURVE_CRM[Math.floor(mi/60)%24];
  const need=mi=>Math.min(c.n,Math.max(K.minW,Math.ceil(inAt(mi)/(perW*0.8))));
  const capArr=[];let wSum=0,lag=0,worst=0,worstAt=0;const lagM=Math.round(K.scaleLag/60);
  for(let mi=0;mi<=1440;mi++){let w=c.n;
    if(auto){if(c.auto==='sched'){w=0;for(let j=0;j<=10;j++)w=Math.max(w,need(mi+j))}else w=Math.min(need(mi),need(Math.max(0,mi-lagM)))}
    const cp=Math.min(w*perW,readEv,apiCap===Infinity?Infinity:apiCap);capArr.push(cp);if(mi<1440)wSum+=w;
    lag=Math.max(0,lag+(inAt(mi)-cp)*60);const f=T+K.featProc+lag/Math.max(cp,1e-9);if(f>worst){worst=f;worstAt=mi}}
  const avgW=wSum/1440;
  const fresh=util>1?Infinity:worst;
  let hotEv=0,hotCap=Infinity,hotOver=false;if(d.hotShare){hotEv=peakEv*d.hotShare;hotCap=K.keyEv*(c.hotfan?K.fanout:1);hotOver=hotEv>hotCap}
  const fsW=peakEv*COLLAPSE[T]*(util>1?cap/peakEv:1);const serve=lvl.serveQPS;const fsCap=k.n*K.fsNode;const fsU=(serve+fsW)/fsCap;const p95=p95At(fsU);
  const cost=((auto?avgW:c.n)*m.price+k.n*K.fsPrice)*730;
  const recover=120;const catchup=cap>peakEv?peakEv*recover/(cap-peakEv):Infinity;
  Object.assign(R,{c,k,src,d,avgEv,peakEv,mbs,peakMBs,cores,P,par,cap,beamCap,apiCap,util,T,fresh,fsW,serve,fsCap,fsU,p95,cost,recover,catchup,m,auto,avgW,capArr,worstAt,perW,readEv,hotEv,hotCap,hotOver});
  if(hotOver)R.risks.push({hot:true,t:`最大的企业客户占 ${Math.round(d.hotShare*100)}%：高峰 ${fmt(hotEv)} 条/秒全是同一个 customer_id，有状态 DoFn 对同一个 key 只能串行处理（约 ${fmt(K.keyEv)} 条/秒）——这个客户的特征越来越旧，加机器也没用`});
  if(!c.dedup)R.cor.push({k:'dup',t:'没去重：Kafka 是 at-least-once（至少一次），生产端重试、消费端重启都会让同一事件出现两次（约 0.5%）；email_clicks_7d 这类计数特征偏大，和训练时用的去重数据对不上',fix:'按 event_id 去重：Beam 有状态 DoFn 记住最近 10 分钟见过的 event_id（状态按客户分片存，过期自动清）'});
  if(!k.offline)R.cor.push({k:'skew',t:'只写在线库：训练用的特征是另一条批任务、另一套代码算的——同一个客户线上和训练时特征值对不上（training-serving skew），预测就会前后不一致',fix:'同一个 Beam 作业同时写在线库（推理读）和离线库（训练读），两边是同一份逻辑、同一个时间点的值'});
  if(src.key!=='customer')R.risks.push({soft:true,t:`Kafka 没按 customer_id 分区：同一客户的事件散在不同分区，到 Beam 要多一次 shuffle 才能按客户聚到一起（算力 ÷${K.keyShuf}），而且顺序没保证`});
  if(c.enrich==='cache')R.risks.push({soft:true,t:`本地缓存 + 未命中调 API：命中 ${Math.round(K.cacheHit*100)}% 时 API 每秒约 ${fmt(peakEv*(1-K.cacheHit))} 次；但缓存里的账号属性最多旧 10 分钟，冷启动时全部未命中会瞬间打爆限流`});
  const bud=lvl.budget,req=lvl.freshSec;
  const pt={thr:util<=0.8?30:util<=1?15:0,fresh:fresh<=req?20:fresh<=req*2?8:0,serve:p95<=lvl.p95Ms?20:p95<=lvl.p95Ms*1.3?8:0,cor:R.cor.length?0:15,cost:cost<=bud?15:Math.max(0,Math.round(15*(1-(cost/bud-1))))};
  let score=pt.thr+pt.fresh+pt.serve+pt.cor+pt.cost;
  for(const r of R.risks)score-=8;
  if(hotOver)score=Math.min(score,65);
  if(util>1)score=Math.min(score,55);
  if(isFinite(fresh)&&fresh>req)score=Math.min(score,fresh>req*2?65:79);
  if(p95>lvl.p95Ms)score=Math.min(score,p95>lvl.p95Ms*1.5?65:79);
  if(R.cor.length)score=Math.min(score,65);
  if(cost>bud)score=Math.min(score,cost>bud*1.5?65:79);
  if(lvl._ansCost&&cost>lvl._ansCost*2){score-=8;R.waste=true}
  score=Math.max(0,Math.min(100,Math.round(score)));
  Object.assign(R,{score,letter:LETTER(score),pt,bud,req});
  if(!opt.noIssues)R.issues=featIssues(lvl,R);
  return R;
}
function featIssues(lvl,R){
  const I=[];const add=(sev,t,fix)=>I.push({sev,t,fix});const c=R.c,k=R.k;
  if(R.util>1){
    if(R.apiCap<R.beamCap&&R.apiCap<R.peakEv)add('e',c.enrich==='api'?`每条事件都去调一次 CRM API 补账号信息：高峰 ${fmt(R.peakEv)} 条/秒，API 限流 ${fmt(K.crmApi)} 次/秒（平均 ${fmt(R.avgEv)} 条/秒都超了）——一直被 429，积压只涨不跌`:`缓存命中 ${Math.round(K.cacheHit*100)}% 也不够：未命中的 ${fmt(R.peakEv*(1-K.cacheHit))} 次/秒还是超限流`,'账号表做成侧输入（side input）：每 5 分钟从 BigQuery 读一次全量账号（200 万 × 1 KB ≈ 2 GB），每个 worker 内存里查，不再逐条调 API');
    else add('e',`高峰 ${fmt(R.peakEv)} 条/秒，${R.cores} 核只能处理 ${fmt(R.cap)} 条/秒（每核 ${fmt(K.beamEv)} 条/秒${R.src.key!=='customer'?`，多一次 shuffle 再 ÷${K.keyShuf}`:''}）`,`加 worker：留 20% 余量要 ${Math.ceil(R.peakEv/(K.beamEv/(R.src.key==='customer'?1:K.keyShuf))/0.8)} 个核以上；或者开 Dataflow 自动扩缩容（按积压加 worker）`)}
  else if(R.util>0.8)add('w',`10 点群发邮件那一下负载 ${Math.round(R.util*100)}%：挂一台 worker 就追不上`,'留 20% 以上余量，或开自动扩缩容');
  for(const x of R.cor)add('e',x.t,x.fix);
  if(R.hotOver)add('e',R.risks.find(r=>r.hot).t,`把热点客户拆开：key 用 (customer_id, 0–${K.fanout-1} 的分片号)，每个分片各自累计，再按 customer_id 合并（计数、求和可以合并；Beam 里 Combine 可以直接 withHotKeyFanout(${K.fanout})）。拆成 ${K.fanout} 份后每份约 ${fmt(R.hotEv/K.fanout)} 条/秒`);
  if(isFinite(R.fresh)&&R.fresh>R.req&&R.fresh>R.T+K.featProc+5)add('w',`10 点群发邮件：自动扩容要约 ${dur(K.scaleLag)} 才跟上，这几分钟积压，最差新鲜度 ${dur(R.fresh)}（要求 ${R.req} 秒）`,'群发时间是已知的：9:50 按计划提前扩容（或者把最少 worker 数调高），平时照样自动缩容省钱');
  else if(isFinite(R.fresh)&&R.fresh>R.req)add('w',`特征新鲜度 ${dur(R.fresh)}：窗口 ${trigName(R.T)}才触发一次写入，要求 ${R.req} 秒以内`,'窗口改成 1 分钟（或 10 秒）：每分钟把这一分钟里变了的客户特征写一次');
  if(lvl.autoscale&&!R.auto&&R.cost>R.bud)add('w',`按 10 点高峰固定开 ${R.c.n} 台：一天里只有那一个小时用得满，平均只要约 ${Math.ceil(R.avgEv/(R.perW*0.8))} 台`,'开自动扩缩容（最多台数按高峰定），夜里缩到 2 台');
  if(R.p95>lvl.p95Ms)add('w',`在线库负载 ${Math.round(R.fsU*100)}%（线上读 ${fmt(R.serve)} 次/秒 + 特征写 ${fmt(R.fsW)} 次/秒，${k.n} 个节点扛 ${fmt(R.fsCap)}）：读特征排队，推理 p95 ${Math.round(R.p95)} ms，超过 ${lvl.p95Ms} ms`,R.T<=10?'窗口别太短：10 秒窗口几乎每条事件写一次；1 分钟窗口把同一客户的多次更新合并成一次写，写入少 1/3。或者在线库加节点':`在线库加节点：负载降到 70% 以下，读 p95 才稳`);
  if(R.p95<=lvl.p95Ms&&R.fsU>0.7)add('t',`在线库负载 ${Math.round(R.fsU*100)}%，再涨一点 p95 就上去了`,'留余量');
  for(const r of R.risks.filter(r=>!r.hot))add('t',r.t,/customer_id/.test(r.t)?'producer 用 customer_id 当消息 key：同一客户进同一分区、有序，Beam 按客户的状态也不用再挪':'侧输入更稳：定时全量刷新，没有冷启动问题');
  if(R.cost>R.bud)add('w',`每月 ${money(R.cost)}，预算 ${money(R.bud)}`,'worker 或在线库节点开多了：先算峰值要几个核、几个节点');
  if(R.waste)add('t',`每月 ${money(R.cost)}，标准做法约 ${money(lvl._ansCost)}`,'看看哪里配多了');
  const order={e:0,w:1,t:2};return I.sort((a,b)=>order[a.sev]-order[b.sev]);
}
/* ---------- 线上推理延迟（请求 → 推理服务 → 在线特征库）---------- */
function serveEval(lvl,S,opt={}){
  const A=analyze(lvl,S);const R={mode:'serve',A,issues:[],risks:[],cor:[],ok:A.ok,lvl};
  const fail=t=>{Object.assign(R,{ok:false,score:0,letter:'F',cost:0,util:Infinity,p95:Infinity,pt:{lat:0,cor:0,room:0,cost:0}});R.issues=[{sev:'e',t,fix:'推荐请求 → 推理服务 → 特征库'}];return R};
  if(!A.ok){fail(A.prob[0]);R.issues=A.prob.map(t=>({sev:'e',t,fix:'把「推荐请求 → 推理服务 → 特征库」连通'}));return R}
  const c=withDef(A.c),k=withDef(A.snks[0]);if(c.type!=='inf'||k.type!=='fs')return fail('这关要「推荐请求 → 推理服务 → 特征库」');
  const qps=(lvl.serveQPS||6000)*(opt.surge||1),cand=lvl.cand||20,wr=lvl.fsWrites||0;
  const custOps=qps*(c.cust==='ttl60'?0.3:1),itemOps=c.item==='cache'?0:qps*cand;
  const fsCap=k.n*K.fsNode,u=(custOps+itemOps+wr)/fsCap,uu=Math.min(u,0.98);
  const rm=K.rdMean/(1-uu),r95=K.fsBase/(1-uu);
  const cust=r95,item=c.item==='seq'?(cand-1)*rm+r95:c.item==='multi'?1.6*r95:0.5;
  const fetch=c.par?Math.max(cust,item):cust+item;
  const um=qps*K.modelCPU/(c.n*K.podCores*1000),umm=Math.min(um,0.98);
  const model=K.modelCPU*(1+2*umm/(1-umm));
  const p95=(u>=0.98||um>=0.98)?Infinity:K.gw+fetch+model;
  const cost=(c.n*K.podPrice+k.n*K.fsPrice)*730;
  const fresh=(lvl.freshBase||75)+(c.cust==='ttl60'?60:0);
  Object.assign(R,{c,k,qps,cand,custOps,itemOps,wr,fsCap,u,rm,r95,cust,item,fetch,um,model,p95,cost,fresh,util:Math.max(u,um)});
  if(opt.surge)return R;
  const Sg=serveEval(lvl,S,{surge:1.5});R.surge=Sg;
  if(c.cust==='ttl60')R.cor.push({k:'stale',t:`客户特征在推理服务里缓存 60 秒：特征本来 ${lvl.freshBase||75} 秒内更新，现在最旧要 ${fresh} 秒——实时特征白做了；而且缓存只命中约 70%，p95 还是由没命中的那 30% 决定，延迟几乎没降`,fix:'客户特征是实时的，不缓存（或者 TTL ≤ 10 秒）；该缓存的是变化慢的候选（商品）特征'});
  if(c.item==='cache')R.risks.push({soft:true,quiet:true,t:'候选特征每 5 分钟全量刷新一次：新上的候选最多晚 5 分钟才有特征（先用默认值）'});
  const req=lvl.p95Ms,bud=lvl.budget;
  const pt={lat:p95<=req?40:p95<=req*1.3?15:0,cor:R.cor.length?0:20,room:(um<=0.7&&u<=0.7)?20:(um<=0.85&&u<=0.85)?10:0,cost:cost<=bud?20:Math.max(0,Math.round(20*(1-(cost/bud-1))))};
  let score=pt.lat+pt.cor+pt.room+pt.cost;
  for(const r of R.risks)if(!r.quiet)score-=8;
  if(!isFinite(p95))score=Math.min(score,20);
  else if(p95>req)score=Math.min(score,p95>req*1.3?65:79);
  if(R.cor.length)score=Math.min(score,65);
  if(cost>bud)score=Math.min(score,cost>bud*1.5?65:79);
  if(lvl._ansCost&&cost>lvl._ansCost*2){score-=8;R.waste=true}
  score=Math.max(0,Math.min(100,Math.round(score)));
  Object.assign(R,{score,letter:LETTER(score),pt,bud,req});
  if(!opt.noIssues)R.issues=serveIssues(lvl,R);
  return R;
}
function serveIssues(lvl,R){
  const I=[];const add=(sev,t,fix)=>I.push({sev,t,fix});const c=R.c,k=R.k;
  if(R.u>=0.98)add('e',`在线库扛不住：每秒 ${fmt(R.custOps+R.itemOps+R.wr)} 次读写，${k.n} 个节点只有 ${fmt(R.fsCap)}——请求全部超时`,'先砍读量：候选特征变化慢，放进推理服务的进程内缓存；不够再加节点');
  if(R.um>=0.98)add('e',`推理 pod 算不过来：${fmt(R.qps)} QPS × ${K.modelCPU} ms = 每秒要 ${fmt(R.qps*K.modelCPU/1000)} 个核，${c.n} 个 pod × ${K.podCores} 核只有 ${fmt(c.n*K.podCores)}`,`加 pod：负载压到 55% 左右排队才短（约 ${Math.ceil(R.qps*K.modelCPU/1000/K.podCores/0.55)} 个）`);
  for(const x of R.cor)add('e',x.t,x.fix);
  if(isFinite(R.p95)&&R.p95>R.req){
    if(c.item==='seq'&&R.item>40)add('w',`N+1 读：20 个候选的特征一个一个读，${c.cand||20} 次往返 × 每次约 ${R.rm.toFixed(1)} ms ≈ ${Math.round(R.item)} ms——占了 p95 的一大半，加机器也省不掉往返`,'候选特征变化慢（类目、价格、热度）：在推理服务里做进程内缓存、每 5 分钟全量刷新，读它几乎不花时间，还把在线库 95% 的读量砍掉；退一步至少改成一次批量读（multi-get）');
    if(R.model>R.req*0.6||R.um>0.6)add('w',`模型排队：pod 负载 ${Math.round(R.um*100)}%，打分本身 ${K.modelCPU} ms，排队后 p95 ${Math.round(R.model)} ms`,`加 pod 把负载压到 55% 左右（约 ${Math.ceil(R.qps*K.modelCPU/1000/K.podCores/0.55)} 个）：负载越高，排队时间涨得越快`);
    if(R.u>0.7)add('w',`在线库负载 ${Math.round(R.u*100)}%：单次读 p95 ${Math.round(R.r95)} ms`,c.item!=='cache'?'候选特征走进程内缓存，在线库只剩客户特征的读':'加节点');
    if(!c.par&&c.item!=='cache'&&R.item>5)add('t','客户特征和候选特征是先后读的','两个读互不依赖，可以并行发出去：取两者里慢的那个')}
  if(c.item==='multi'&&R.cost>R.bud)add('w',`批量读只省往返，读量没少：在线库每秒还要读 ${fmt(R.itemOps)} 行候选特征，要 ${k.n} 个节点（${money(k.n*K.fsPrice*730)}/月）`,'候选特征进程内缓存：在线库读量少 95%，2 个节点就够');
  if(R.surge&&isFinite(R.p95)&&R.p95<=R.req)add(R.surge.p95>R.req*2.5?'w':'t',`流量 ×1.5 时 p95 约 ${isFinite(R.surge.p95)?Math.round(R.surge.p95)+' ms':'超时'}（pod 负载 ${Math.round(R.surge.um*100)}%）`,'配 HPA 按 CPU 自动加 pod；特征读不到时用默认值兜底、给每次读设超时（比如 30 ms）');
  if(R.cost>R.bud)add('w',`每月 ${money(R.cost)}，预算 ${money(R.bud)}`,'在线库节点和 pod 哪个多开了？在线库节点 $474/月一个');
  if(R.waste)add('t',`每月 ${money(R.cost)}，标准做法约 ${money(lvl._ansCost)}`,'看看哪里配多了');
  const order={e:0,w:1,t:2};return I.sort((a,b)=>order[a.sev]-order[b.sev]);
}
function evaluate(lvl,S,opt){if(lvl.mode==='serve')return serveEval(lvl,S,opt);return lvl.mode==='feat'?featEval(lvl,S,opt):lvl.mode==='stream'?streamEval(lvl,S,opt):batchEval(lvl,S,opt)}
function prep(lvl){if(lvl._ansCost==null&&lvl.answer){lvl._ansCost=0;const r=evaluate(lvl,lvl.answer,{noIssues:true});lvl._ansCost=r.cost}}

/* ---------- 样式 ---------- */
const PCSS=`.pp-en{margin:6px 0;padding:8px 12px;border-left:3px solid var(--teal,#4fc1c6);background:var(--panel2,#141c40);border-radius:6px;font-size:13.5px;line-height:1.55}.pp-lab p{margin:4px 0;font-size:13.5px}.tag-e,.tag-c{display:inline-block;font-size:11.5px;padding:1px 7px;border-radius:9px;margin-right:6px}.tag-e{background:#f7b95533;color:#f7b955}.tag-c{background:#5ee0a033;color:#5ee0a0}
.pp-gl{margin-top:8px;display:flex;flex-wrap:wrap;align-items:center;gap:2px}
.pp-run{margin:12px 0;background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:14px 16px}
.pp-run h4{margin:0 0 8px;font:800 12px var(--hd);letter-spacing:.08em;color:var(--dim)}
.pp-tl{position:relative;height:30px;background:var(--panel2);border-radius:8px;overflow:hidden;margin:4px 0 10px}
.pp-tl i{position:absolute;left:0;top:0;bottom:0;background:#6b7bd6}.pp-tl i.bad{background:#e8452c}
.pp-tl em{position:absolute;top:0;bottom:0;width:2px;background:#f7e463}.pp-tl em::after{content:'SLA';position:absolute;top:7px;left:5px;font:800 11px var(--hd);color:#f7e463}
.pp-tl b{position:absolute;left:10px;top:6px;font:700 13px var(--hd);color:#fff;text-shadow:0 1px 2px #000a}
.pp-row{display:grid;grid-template-columns:minmax(0,1.3fr) minmax(0,1fr);gap:14px}
@media(max-width:800px){.pp-row{grid-template-columns:minmax(0,1fr)}}
.pp-run canvas{width:100%;display:block;border-radius:10px;background:#070d26}
.pp-leg{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:12px;color:var(--dim);margin-top:6px}.pp-leg i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px;vertical-align:-1px}
.pp-ev{font-size:14px;margin-top:10px;padding:8px 12px;border-radius:10px;background:var(--panel2);min-height:22px}
.pp-ev.bad{color:#fff;background:#8a2316}.pp-ev.ok{color:#0b1433;background:var(--ok)}
.pp-ans{margin:14px 0;border:2px solid #6b7bd6;border-radius:16px;padding:16px 18px;background:var(--panel)}
.pp-ans .hd{display:flex;gap:16px;align-items:center}.pp-ans .hd>div{flex:1;min-width:0}.pp-ans .L{font:800 56px var(--hd);line-height:1;color:var(--ok)}
.pp-ans h3{margin:0;font-size:22px}.pp-ans h4{margin:16px 0 6px;font:800 12px var(--hd);letter-spacing:.08em;color:var(--dim)}
.pp-ans ol,.pp-ans ul{margin:4px 0;padding-left:22px}.pp-ans li{margin:6px 0;line-height:1.55}
.pp-cmp{width:100%;border-collapse:collapse;font-size:14px}.pp-cmp td,.pp-cmp th{padding:7px 8px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}.pp-cmp th{color:var(--dim);font:700 12px var(--hd)}
.pp-cmp .cg{color:var(--ok)}.pp-cmp .cr{color:var(--red)}
.pp-bars{display:grid;gap:7px;margin:10px 0 4px}.pp-bars div{display:grid;grid-template-columns:64px minmax(0,1fr) 44px;gap:8px;align-items:center;font-size:13px}
.pp-bars s{display:block;height:8px;border-radius:4px;background:var(--panel2);position:relative;text-decoration:none;overflow:hidden}.pp-bars s i{position:absolute;left:0;top:0;bottom:0;border-radius:4px}
.pp-ds{background:var(--panel2);border-radius:10px;padding:10px 12px;margin:8px 0;font-size:13px;line-height:1.55}.pp-ds b{font-family:var(--hd)}
.pp-stack{display:flex;height:14px;border-radius:7px;overflow:hidden;margin:6px 0;background:var(--panel2)}.pp-stack i{display:block;height:100%}
.pp-iss li{margin:8px 0}.pp-iss li.e b{color:var(--red)}.pp-iss li.w b{color:var(--warn)}.pp-iss li.t b{color:var(--dim)}
.pp-iss li span{display:block;color:var(--dim);font-size:13.5px;margin-top:2px}
.pp-num{display:flex;align-items:center;gap:6px;margin:6px 0}.pp-num b{min-width:60px;text-align:center;font:800 18px var(--hd)}
.pp-num button{border:1px solid var(--line);background:var(--panel2);border-radius:10px;min-width:40px;min-height:36px;color:var(--ink);font-weight:700}
.bn .st{font:800 12px var(--hd)}
.elab{fill:#a9b2d9;font:700 11.5px var(--hd);text-anchor:middle}`;
function injectPp(){const o=document.getElementById('pp-css');if(o&&o.dataset.v==='4')return;if(o)o.remove();const s=document.createElement('style');s.id='pp-css';s.dataset.v='4';s.textContent=PCSS;document.head.appendChild(s)}

/* ---------- 画面 ---------- */
function render(el,lvl,hooks){
  if(window.Builder&&window.Builder.injectCss)window.Builder.injectCss();injectPp();prep(lvl);
  const FEAT=lvl.mode==='feat',SERVE=lvl.mode==='serve';const STREAM=lvl.mode==='stream'||FEAT||SERVE;
  const fresh=()=>({nodes:clone(lvl.start.nodes).map(withDef),edges:clone(lvl.start.edges),seq:100});
  let S=hooks.saved&&hooks.saved.nodes?clone(hooks.saved):fresh();
  let sel=null,selEdge=null,tab='data',chaos=false,run=null,last=null,raf=0,drag=null,connect=false,cfrom=null,mine=null,parts=[],R=null;
  let hist=[JSON.stringify(S)],hi=0;const calcSt={d:lvl.calc?lvl.calc.def[0]:7,v:lvl.calc?lvl.calc.def[1]:500};
  const view={auto:true,init:false,z:1,cx:0,cy:0,bw:1000,bh:560};
  const allowed=t=>(lvl.palette||[]).includes(t);
  const hSeen=new Set();const glTerms=window.Gloss?window.Gloss.find([lvl.title,lvl.brief,...(lvl.facts||[]),...lvl.answer.steps,...lvl.rubric.must,...lvl.rubric.traps].join('\n')):[];
  el.innerHTML=`<div class="bd">
   <div class="bd-head"><h2>${esc(lvl.title)}</h2><p>${GL(lvl.brief,hSeen)}</p>
    <div class="bd-cls">${SERVE?`<span>推理 p95 <b>≤ ${lvl.p95Ms} ms</b></span><span>特征新鲜度不能变差（≤ ${lvl.freshSec} 秒）</span><span>预算 <b>${money(lvl.budget)}</b>/月</span>`:FEAT?`<span>特征新鲜度 <b>≤ ${lvl.freshSec} 秒</b></span><span>推理 p95 <b>≤ ${lvl.p95Ms} ms</b></span><span>不重复计数、线上线下一致</span><span>预算 <b>${money(lvl.budget)}</b>/月</span>`:STREAM?`<span>新鲜度要求 <b>≤ ${lvl.freshMin} 分钟</b></span><span>不丢不重</span><span>预算 <b>${money(lvl.budget)}</b>/月</span>`:`<span>SLA <b>${lvl.sla} 小时</b>（挂一次也要赶上）</span><span>预算 <b>${money(lvl.budget)}</b></span><span>重跑不能出重复</span>`}</div>
    <div class="bd-cls">${(lvl.facts||[]).map(f=>`<span>${GL(f,hSeen)}</span>`).join('')}</div>
    ${glTerms.length?`<div class="pp-gl"><span class="hint">这关的术语（点开看意思和读法）：</span>${glTerms.map(g=>`<button type="button" class="gl chip" data-gl="${esc(g.t)}">${esc(g.t)}</button>`).join('')}</div>`:''}</div>
   <div class="bd-top" id="bd-top"></div>
   <div class="bd-grid">
    <aside class="bd-left"><div class="bd-tabs" role="tablist"><button data-tab="data">数据</button><button data-tab="fault">故障</button><button data-tab="comp">组件</button></div><div class="bd-pane" id="bd-pane"></div><div class="bd-mini" id="bd-mini"></div></aside>
    <div class="bd-cv" id="bd-cv">
     <div class="bd-strip" id="bd-strip" aria-label="组件栏">${(lvl.palette||[]).map(t=>{const s=PC[t];return `<button data-add="${t}" title="${esc(s.label+'：'+s.desc)}" aria-label="添加${esc(s.label)}"><i style="background:${s.c}">${esc(s.sh)}</i>${esc(s.nm)}</button>`}).join('')}</div>
     <div class="bd-stage"><div class="bd-run" id="bd-run"></div>
      <div class="bd-scroll"><svg class="bd-svg" id="bd-svg" viewBox="0 0 1000 560" preserveAspectRatio="xMidYMid meet" role="application" aria-label="管道画布：拖动组件，从右侧圆点拉线连接"></svg></div>
      <div class="bd-pill" id="bd-pill"></div>
      <div class="bd-foot"><span>数据源 → 计算 → 写入目标 · 拖背景平移 · ⌘/Ctrl+滚轮缩放 · 点组件改配置</span><span id="bd-count"></span></div></div>
    </div>
   </div>
   <div class="pp-run" id="pp-run"></div>
   <div class="bd-rate" id="bd-rate" hidden></div>
   <div class="pp-ans" id="pp-ans" hidden></div>
   <div class="sb-sub"><label class="hint" for="bd-why">${SERVE?'搭完写下：一个请求的 p95 拆成哪几段、各多少 ms、每段为什么变短；在线库和 pod 的负载怎么算；哪些特征能缓存、哪些不能。要带数字。':FEAT?'搭完写下：每秒多少事件（平均 / 峰值）、要几个核、新鲜度怎么来的、在线库负载和 p95 怎么算、怎么去重、线上线下怎么保持一致。要带数字。':STREAM?'搭完写下：高峰多少 MB/s、要几个核和几个分区、新鲜度怎么来的、文件多大、挂了怎么不丢不重。要带数字。':'搭完写下：数据量怎么算的（读多少 TB、多少核时、几台机器、多久）、内存够不够、挂了怎么办、重跑为什么不会重复。要带数字。'}</label>
   <textarea id="bd-why" placeholder="${SERVE?'1. p95 拆解：网关 … + 读特征 … + 模型 … = …\n2. 读特征为什么慢 / 怎么改：…\n3. 在线库负载：… ÷ … = …\n4. pod：… QPS × … ms ÷ … 核 = 负载 … → 排队 …\n5. 缓存什么、不缓存什么：…':FEAT?'1. 事件量：… 条/天 → … 条/秒，峰值 …\n2. 算力：… 核 → … 台\n3. 新鲜度：窗口 … + 处理 … = …\n4. 在线库：读 … + 写 … ÷ … = 负载 … → p95 …\n5. 去重 / 线上线下一致：…':STREAM?'1. 高峰流量：… MB/s\n2. 算力和分区：… 核、… 个分区\n3. 新鲜度：…\n4. 文件：…\n5. 不丢不重：…':'1. 要读的数据：…\n2. 算力：… 核时 → … 台 → … 小时\n3. 内存：…\n4. 挂了 / 重跑：…'}">${esc(hooks.draft||'')}</textarea>
   <div class="acts"><button class="go" id="bd-submit">交卷：评级 + 面试官看理由</button><button class="ghost" id="bd-reset">清空重搭</button></div><div id="bd-out"></div></div></div>`;
  const $=id=>el.querySelector('#'+id);const svg=$('bd-svg');
  const persist=()=>hooks.persist&&hooks.persist(S,$('bd-why').value);
  const commit=()=>{const j=JSON.stringify(S);if(j!==hist[hi]){hist=hist.slice(0,hi+1);hist.push(j);if(hist.length>80)hist.shift();hi=hist.length-1}persist()};
  $('bd-why').addEventListener('input',persist);
  const nodeById=id=>S.nodes.find(n=>n.id===id);
  const pt=e=>{const p=svg.createSVGPoint();p.x=e.clientX;p.y=e.clientY;const q=p.matrixTransform(svg.getScreenCTM().inverse());return {x:q.x,y:q.y}};
  const geom=(a,b)=>{const x1=a.x+NW,y1=a.y+NH/2,x2=b.x,y2=b.y+NH/2;const dx=Math.max(40,Math.abs(x2-x1)/2);return [x1,y1,x1+dx,y1,x2-dx,y2,x2,y2]};
  const bez=(g,t)=>{const u=1-t;return {x:u*u*u*g[0]+3*u*u*t*g[2]+3*u*t*t*g[4]+t*t*t*g[6],y:u*u*u*g[1]+3*u*u*t*g[3]+3*u*t*t*g[5]+t*t*t*g[7]}};
  function fitBox(){const xs=S.nodes.map(n=>n.x),ys=S.nodes.map(n=>n.y);const x0=Math.min(...xs)-60,y0=Math.min(...ys)-50,x1=Math.max(...xs)+NW+60,y1=Math.max(...ys)+NH+90;
    const r=svg.getBoundingClientRect();const ar=r.width>50&&r.height>50?r.width/r.height:1.6;
    let w=Math.max(760,x1-x0),h=Math.max(380,y1-y0);if(w/h<ar)w=h*ar;else h=w/ar;view.cx=(x0+x1)/2;view.cy=(y0+y1)/2;view.bw=w;view.bh=h;view.z=1;view.init=true}
  function setVB(){if(view.auto){const w=view.bw,h=view.bh;const inside=view.init&&S.nodes.every(n=>n.x>=view.cx-w/2&&n.x+NW<=view.cx+w/2&&n.y>=view.cy-h/2&&n.y+NH<=view.cy+h/2-30);if(!inside)fitBox()}
    const w=view.bw/view.z,h=view.bh/view.z;svg.setAttribute('viewBox',[view.cx-w/2,view.cy-h/2,w,h].map(v=>Math.round(v)).join(' '));const z=$('bd-zoom');if(z)z.textContent=Math.round(view.z*100)+'%'}
  function zoom(f,at){view.auto=false;const nz=Math.max(0.3,Math.min(3,view.z*f));const k=nz/view.z;if(at){view.cx=at.x-(at.x-view.cx)/k;view.cy=at.y-(at.y-view.cy)/k}view.z=nz;setVB()}
  /* 每个节点的一行摘要和右上角状态 */
  function nodeInfo(n){const s=PC[n.type];const x=withDef(n);let l2='',st='',col='#5ee0a0';
    const inPipe=R&&R.ok;
    if(n.type==='pq'&&(lvl.ds[x.ds]||{}).glacier){const r=srcRead(lvl,x);l2=`${size(r.mb)} · ${({none:'未恢复',exp:'Expedited',std:'Standard 恢复',bulk:'Bulk 恢复'})[x.rtier]}`;st=x.rtier==='std'||x.rtier==='bulk'?'副本 '+x.rdays+' 天':'Glacier';if(!(x.rtier==='std'||x.rtier==='bulk'))col='#ff6b5a'}
    else if(n.type==='pq'){const r=srcRead(lvl,x);l2=`${size(r.mb)}${x.col?' · 裁列':''}${x.part?' · 裁分区':''}${x.bucket&&(lvl.ds[x.ds]||{}).bucket?' · 分桶':''}`;st=rowsT(r.rows).replace(' 行','')}
    else if(n.type==='pg'){l2=`${x.inc?'增量':'全量'} · ${x.replica?'只读副本':'主库'}`;const r=srcRead(lvl,x);st=size(r.mb);if(!x.replica&&!x.inc)col='#f7b955'}
    else if(n.type==='cdc'){const r=srcRead(lvl,x);l2=`每天 ${size(r.mb)} 变更`;st=rowsT(r.rows).replace(' 行','')}
    else if(n.type==='kafka'){const d=lvl.ds[x.ds]||{};if(lvl.mode==='batch'){const r=srcRead(lvl,x);l2=`保留 ${d.retDays} 天 · ${size(r.mb)}`;if(r.short){st='缺 '+(r.needDays-r.avDays)+' 天';col='#ff6b5a'}}else if(lvl.outage)l2=`${x.parts} 分区 · 保留 ${retName(x.ret)}`;else if(FEAT)l2=`${x.parts} 分区 · key ${x.key==='customer'?'customer_id':'随机'}`;else l2=`${x.parts} 分区 · ${fmt(d.eps*d.kb/1000)} MB/s`}
    else if(n.type==='beam'){const m=MACH[x.mach]||MACH.df4;l2=FEAT?`${lvl.autoscale&&x.auto!=='off'?'最多 ':''}${x.n} × ${m.label} · 窗口 ${trigName(x.trig)}`:`${x.n} × ${m.label} · ${x.agg==='combine'?'Combine':'GroupByKey'}`;if(inPipe&&R.c.id===n.id){if(FEAT){st=isFinite(R.util)?Math.round(R.util*100)+'%':'∞';col=R.util>1?'#ff6b5a':R.util>0.8?'#f7b955':'#5ee0a0'}else{st=R.dead?'失败':dur(R.Hrun);col=R.dead?'#ff6b5a':R.Hrun>R.sla?'#f7b955':'#5ee0a0'}}}
    else if(n.type==='req'){l2=`${fmt(lvl.serveQPS)} QPS · 每次 ${lvl.cand} 个候选`}
    else if(n.type==='inf'){l2=`${x.n} 个 pod · 候选${({seq:'逐个读',multi:'批量读',cache:'进程内缓存'})[x.item]}`;if(inPipe&&R.c.id===n.id){st=isFinite(R.p95)?'p95 '+Math.round(R.p95)+'ms':'超时';col=!isFinite(R.p95)||R.p95>lvl.p95Ms*1.3?'#ff6b5a':R.p95>lvl.p95Ms?'#f7b955':'#5ee0a0'}}
    else if(n.type==='fs'&&SERVE){l2=`${x.n} 节点 · 负载 ${R&&R.ok?Math.round(R.u*100)+'%':'—'}`;if(inPipe&&R.k.id===n.id){st='读 p95 '+(R.u>=0.98?'超时':Math.round(R.r95)+'ms');col=R.u>=0.98?'#ff6b5a':R.u>0.7?'#f7b955':'#5ee0a0'}}
    else if(n.type==='fs'){l2=`${x.n} 节点${FEAT?(x.offline?' · 在线+离线':' · 只在线'):(x.ver?' · 新版本表':' · 原地覆盖')}`;if(inPipe&&R.k&&R.k.id===n.id){if(FEAT){st='p95 '+Math.round(R.p95)+'ms';col=R.p95>lvl.p95Ms?'#ff6b5a':R.fsU>0.7?'#f7b955':'#5ee0a0'}else if(R.fsw){st=Math.round(R.fsw.u*100)+'%';col=R.fsw.u>=0.95?'#ff6b5a':R.fsw.p95>150?'#f7b955':'#5ee0a0'}}}
    else if(n.type==='py'){l2=`${x.procs} 进程 · ${x.vec?'向量化':'逐行'} UDF`;if(inPipe&&R.c.id===n.id){st=R.oom?'OOM':dur(R.Hrun);col=R.oom?'#ff6b5a':R.Hrun>R.sla?'#f7b955':'#5ee0a0'}}
    else if(n.type==='spark'){const m=MACH[x.mach];l2=`${x.n} × ${m.label}${x.spot?' · spot':''}`;if(inPipe&&R.c.id===n.id){st=R.oom?'OOM':R.fail?'失败':dur(R.Hrun);col=R.dead?'#ff6b5a':R.Hrun>R.sla?'#f7b955':'#5ee0a0'}}
    else if(n.type==='flink'){const m=MACH[x.mach];l2=lvl.dedup?`${x.n} × 8 核 · ${({none:'不去重',heap:'堆内',rocks:'RocksDB'})[x.sb]}${x.sb!=='none'?' · TTL '+ttlName(x.ttl):''}`:lvl.outage?`${x.n} 台 · 恢复时扩到 ${Math.max(x.n,x.burst||0)} 台`:`${x.n} × ${m.label} · ${lvl.late?(x.time==='event'?'wm '+(x.wm<1?'10 秒':x.wm>=60?x.wm/60+' 小时':x.wm+' 分钟'):'处理时间'):'ckpt '+ckName(x.ckpt)}`;if(inPipe&&R.c.id===n.id){st=Math.round(R.util*100)+'%';col=R.util>1?'#ff6b5a':R.util>0.8?'#f7b955':'#5ee0a0'}}
    else if(n.type==='bq'){l2=`${x.mode==='load'?'load job':'流式写入'}${x.mode==='load'&&x.trunc?' · 分区覆盖':''}`}
    else if(n.type==='lake'&&(lvl.work||{}).del){l2=`${x.dmode==='cow'?'copy-on-write':'merge-on-read'+(x.compactD?' · '+x.compactD+' 天合并':'')} · ${x.expire?'快照 7 天':'快照不清'}`;if(inPipe&&R.del){st='最晚 '+(isFinite(R.del.worst)?R.del.worst+' 天':'∞');col=R.del.worst>30?'#ff6b5a':'#5ee0a0'}}
    else if(n.type==='lake'&&(lvl.work||{}).scd){l2=({scd1:'覆盖当前值（SCD1）',snap:'每天全量快照',scd2:'SCD2 关旧行 + 插新行'})[x.hist]}
    else if(n.type==='lake'){l2=`${LAKE[x.mode]}${x.compact?' · 合并小文件':''}`}
    else if(n.type==='es'){l2=`${x.n} 节点${x.bulk?' · 导入模式':''}${x.docid?' · 业务 _id':''}`;if(inPipe&&R.es&&R.k.id===n.id){st=R.fail?'429':Math.round(Math.min(R.es.ratio,9.9)*100)+'%';col=R.fail?'#ff6b5a':R.es.ratio>1.05?'#f7b955':'#5ee0a0'}}
    if(s.role==='snk'&&inPipe&&R.k&&R.k.id===n.id&&R.cor.length&&!((FEAT||SERVE)&&n.type==='fs')){st='出错';col='#ff6b5a'}
    return {l2,st,col}}
  function draw(){
    if(!drag||drag.kind!=='move')setVB();
    lvl._curS=S;R=evaluate(lvl,S);
    let h='<defs><marker id="pp-ar" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10z" class="bd-arrow"/></marker></defs>';
    const flowOf=(a,b)=>{if(!R.ok)return 0;const A=nodeById(a),Bn=nodeById(b);
      if(SERVE)return (A.id===R.A.srcs[0].id&&Bn.id===R.c.id)||(A.id===R.c.id&&Bn.id===R.k.id)?1:0;
      if(FEAT)return (A.id===R.src.id&&Bn.id===R.c.id)?R.mbs:(A.id===R.c.id&&Bn.id===R.k.id)?R.fsW*0.5/1000:0;
      if(STREAM)return (A.id===R.src.id&&Bn.id===R.c.id)||(A.id===R.c.id&&Bn.id===R.k.id)?R.base:0;
      if(Bn.id===R.c.id){const s=R.srcs.find(x=>x.n.id===A.id);return s?s.mb/Math.max(1,R.t.workSec):0}
      if(A.id===R.c.id&&Bn.id===R.k.id)return R.rows/Math.max(1,R.t.workSec);return 0};
    for(const [a,b] of S.edges){const A=nodeById(a),Bn=nodeById(b);if(!A||!Bn)continue;const g=geom(A,Bn);const f=flowOf(a,b);const k=a+'>'+b;
      const d=`M${g[0]} ${g[1]} C${g[2]} ${g[3]},${g[4]} ${g[5]},${g[6]} ${g[7]}`;const hot=R.ok&&(R.dead||(R.util>1&&Bn.id===R.c.id));
      h+=`<path d="${d}" class="be${f>0?' live':''}${hot&&f>0?' hot':''}${selEdge===k?' sel':''}" marker-end="url(#pp-ar)"/>`;
      if(f>0){const mid=bez(g,0.5);const isRows=!STREAM&&A.id===R.c.id;h+=`<text x="${mid.x}" y="${mid.y-9}" class="elab">${SERVE?(A.id===R.c.id?'读 '+fmt(R.custOps+R.itemOps)+' 行/秒':fmt(R.qps)+' QPS'):FEAT?(A.id===R.c.id?'高峰写 '+fmt(R.fsW)+' 次/秒':'平均 '+fmt(R.avgEv)+' 条/秒'):isRows?fmt(f)+' 行/秒':fmt(f)+' MB/s'}</text>`}
      h+=`<path d="${d}" class="be-hit" data-edge="${esc(k)}"/>`}
    h+='<g id="pp-parts"></g>';
    for(const n of S.nodes){const s=PC[n.type];const I=nodeInfo(n);const bad=I.col==='#ff6b5a';
      h+=`<g class="bn${sel===n.id?' sel':''}${cfrom===n.id?' cfrom':''}${bad?' over':''}" data-node="${esc(n.id)}" tabindex="0" role="button" aria-label="${esc(s.label+' '+I.l2+' '+I.st)}">
       <rect class="box" x="${n.x}" y="${n.y}" width="${NW}" height="${NH}" rx="12" style="stroke:${s.c}"/>
       <circle cx="${n.x+24}" cy="${n.y+27}" r="15" fill="${s.c}"/><text class="bg" x="${n.x+24}" y="${n.y+30.5}" text-anchor="middle">${esc(s.sh)}</text>
       <text class="t1" x="${n.x+46}" y="${n.y+24}">${esc(n.type==='pq'||n.type==='kafka'||n.type==='pg'?(lvl.ds[n.ds]||{}).short||s.label:s.label)}</text><text class="t2" x="${n.x+46}" y="${n.y+44}">${esc(I.l2)}</text>
       ${I.st?`<text class="st" x="${n.x+NW-10}" y="${n.y+60}" text-anchor="end" fill="${I.col}">${esc(I.st)}</text>`:''}
       ${s.role==='snk'?'':`<circle class="port" cx="${n.x+NW}" cy="${n.y+NH/2}" r="8" data-port="${esc(n.id)}"/>`}</g>`}
    svg.innerHTML=h;
    parts=[];for(const [a,b] of S.edges){const f=flowOf(a,b);if(f<=0)continue;const A=nodeById(a),Bn=nodeById(b);const g=geom(A,Bn);const red=R.dead||(STREAM&&R.util>1);
      for(let i=0;i<5;i++)parts.push({g,t:i/5,v:0.18+Math.min(0.5,Math.log10(f+1)*0.06),red})}
    $('pp-parts').innerHTML=parts.map((p,i)=>`<circle r="3.4" class="pt${p.red?' r':''}" id="ppp${i}"/>`).join('');
    top();pane(false);mini();pill();if(!run)runPanel();
    if(!$('bd-rate').hidden)rate(true);if(!$('pp-ans').hidden)ans(true);
    $('bd-count').textContent=`${S.nodes.length} 个组件 · ${S.edges.length} 条连线`;
  }
  function top(){
    $('bd-top').innerHTML=`<button class="run${run?' on':''}" data-run="1">▶ 跑</button>
     <span class="sep"></span><button data-undo="1" ${hi>0?'':'disabled'} aria-label="撤销">↶</button><button data-redo="1" ${hi<hist.length-1?'':'disabled'} aria-label="重做">↷</button>
     <span class="sep"></span><button data-zoom="out" aria-label="缩小">−</button><span class="zm" id="bd-zoom">${Math.round(view.z*100)}%</span><button data-zoom="in" aria-label="放大">+</button><button data-fit="1">适配</button>
     <span class="sep"></span><button data-connect="1" class="${connect?'on':''}">${connect?(cfrom?'连线：再点目标':'连线：点起点'):'连线模式'}</button>
     <button data-ans="1">看标准答案</button><button class="rate" data-rate="1">评我的设计</button>`}
  function mini(){$('bd-mini').className='bd-mini L'+R.letter;
    $('bd-mini').innerHTML=`<b>${R.letter}</b><span><b style="font-size:14px">${LNAME[R.letter]}</b> ${R.score}/100<br>${!R.ok?'管道还没接通':SERVE?`p95 ${isFinite(R.p95)?Math.round(R.p95)+' ms':'超时'} · ${money(R.cost)}/月`:FEAT?`高峰负载 ${isFinite(R.util)?Math.round(R.util*100)+'%':'∞'} · p95 ${Math.round(R.p95)} ms · ${money(R.cost)}/月`:STREAM?`高峰负载 ${Math.round(R.util*100)}% · ${money(R.cost)}/月`:R.dead?(R.oom?'OOM，作业失败':'作业失败'):`${dur(R.Hrun)} / SLA ${lvl.sla} 小时 · ${money(R.cost)}`}</span>`}
  function pill(){if(!R.ok){$('bd-pill').innerHTML=`<span class="pr">${esc(R.issues[0]?R.issues[0].t:'没接通')}</span>`;return}
    if(SERVE){const P=R.p95;$('bd-pill').innerHTML=`<span class="${!isFinite(P)||P>lvl.p95Ms?'pr':'pg'}">推理 p95 ${isFinite(P)?Math.round(P)+' ms':'超时'}</span><span>读特征 ${Math.round(R.fetch)} ms</span><span class="${R.um>0.7?'py':''}">模型 ${Math.round(R.model)} ms</span><span class="${R.u>0.7?'py':'pg'}">在线库 ${Math.round(R.u*100)}%</span><span class="${R.cor.length?'pr':'pg'}">${R.cor.length?'特征变旧':'特征新鲜'}</span><span class="${R.cost>R.bud?'pr':''}">${money(R.cost)}/月</span>`;return}
    if(FEAT){$('bd-pill').innerHTML=`<span class="${R.util>1?'pr':R.util>0.8?'py':'pg'}">高峰负载 ${isFinite(R.util)?Math.round(R.util*100)+'%':'—'}</span><span class="${R.fresh<=R.req?'pg':'pr'}">新鲜度 ${isFinite(R.fresh)?dur(R.fresh):'∞'}</span><span class="${R.p95>lvl.p95Ms?'pr':R.fsU>0.7?'py':'pg'}">推理 p95 ${Math.round(R.p95)} ms</span>${R.hotEv?`<span class="${R.hotOver?'pr':'pg'}">最大客户 ${R.hotOver?'追不上':'跟得上'}</span>`:''}<span class="${R.cor.length?'pr':'pg'}">${R.cor.length?'特征会错':'去重 · 线上线下一致'}</span><span class="${R.cost>R.bud?'pr':''}">${money(R.cost)}/月</span>`;return}
    if(STREAM){$('bd-pill').innerHTML=`<span class="${R.util>1?'pr':R.util>0.8?'py':'pg'}">高峰负载 ${isFinite(R.util)?Math.round(R.util*100)+'%':'—'}</span><span class="${R.fresh<=lvl.freshMin?'pg':'pr'}">新鲜度 ${isFinite(R.fresh)?R.fresh.toFixed(1)+' 分钟':'∞'}</span><span class="${R.fileMB>=64||R.k.compact?'pg':'py'}">文件 ${R.ck?R.fileMB.toFixed(R.fileMB<10?1:0)+' MB':'—'}${R.k.compact?' → 合并':''}</span>${R.dd&&R.dd.sb!=='none'?`<span class="${R.dd.sb==='heap'&&(R.dd.ttl?R.dd.stGB:R.dd.dayGB)>R.dd.heapCap?'pr':'pg'}">状态 ${R.dd.ttl?size(R.dd.stGB*1000):'一直涨'}</span>`:''}${R.out?`<span class="${R.out.lostH?'pr':R.out.catchSec>lvl.outage.catchMin*60?'py':'pg'}">${R.out.lostH?'丢 '+R.out.lostH+' 小时':'追平 '+(isFinite(R.out.catchSec)?dur(R.out.catchSec):'追不上')}</span>`:''}<span class="${R.cor.length?'pr':'pg'}">${R.cor.length?'会丢/会错':'不丢不重'}</span><span class="${R.cost>R.bud?'pr':''}">${money(R.cost)}/月</span>`;return}
    $('bd-pill').innerHTML=`<span class="${R.dead||R.Hrun>R.sla?'pr':'pg'}">${R.dead?(R.oom?'OOM':'失败'):dur(R.Hrun)} / ${lvl.sla} 小时</span><span class="${R.cost>R.bud?'pr':'pg'}">${money(R.cost)} / ${money(R.bud)}</span><span class="${R.mem.need>R.mem.cap?'pr':R.mem.need>R.mem.cap*0.8?'py':'pg'}">内存 ${R.mem.beam?'不是瓶颈':R.mem.need>R.mem.cap?'爆了':Math.round(R.mem.need/R.mem.cap*100)+'%'}</span><span class="${R.cor.length?'pr':'pg'}">${R.cor.length?(R.cor[0].k==='serve'?'线上被拖垮':R.cor[0].k==='kshort'?'数据不全':R.cor[0].k==='mixed'?'半新半旧':R.cor[0].k==='leak'?'特征穿越（标签泄漏）':R.cor[0].k==='hist'?'历史丢了':'重跑会出错'):'重跑安全'}</span><span class="${R.dead||R.Hf>R.sla?'pr':'pg'}">挂一次 ${R.dead?'—':dur(R.Hf)}</span>${R.fsw?`<span class="${R.fsw.p95>150?'pr':'pg'}">回填时推理 p95 ${Math.round(R.fsw.p95)} ms</span>`:''}`}
  /* 左侧面板 */
  function pane(full){
    el.querySelectorAll('.bd-tabs button').forEach(b=>{b.classList.toggle('on',b.dataset.tab===tab);b.setAttribute('aria-selected',b.dataset.tab===tab)});
    if(!full&&tab==='comp'&&drag)return;
    $('bd-pane').innerHTML=tab==='data'?dataHtml():tab==='fault'?faultHtml():compHtml()}
  function dataHtml(){
    let h=Object.entries(lvl.ds).map(([id,d])=>`<div class="pp-ds"><b>${esc(d.label)}</b><br>${GL(d.about||'')}</div>`).join('');
    if(R.ok&&!STREAM){const t=R.t;const fileSec=t.fileCS/(R.cores*K.eff);const segs=[['等 Glacier 恢复',R.glc?R.glc.sec:0,'#94a3b8'],['启动',R.startup,'#8d97c7'],['列文件',R.pre-(R.glc?R.glc.sec:0),'#ff6b5a'],['开小文件',t.srcSec>t.evenSec?0:fileSec,'#f7e463'],['读+算',Math.max(t.evenSec,t.srcSec)-(t.srcSec>t.evenSec?0:t.shufSec+fileSec),'#5ee0a0'],['shuffle',t.srcSec>t.evenSec?0:t.shufSec,'#7dd3fc'],['热点拖尾',t.tail,'#f7b955'],['等写入',Math.max(0,t.sinkPar-t.computeSec),'#ff8fa3'],['分批调度',t.ovSec,'#c4a5ff'],['load job',t.sinkSeq-t.commitSec,'#8f9bff'],['提交文件',t.commitSec,'#e879f9'],['副本恢复',R.repl,'#fb923c']].filter(x=>x[1]>1);
      const tot=segs.reduce((a,x)=>a+x[1],0)||1;
      h+=`<h4>你的设计：读多少、算多少</h4><p>读 <b>${size(R.srcs.reduce((a,s)=>a+s.mb,0))}</b> · ${rowsT(R.rows)} · ${R.parts>1?R.parts+' 个分区':'整表'}${R.files?` · ${fmt(R.files)} 个文件`:''}${R.outFiles?`<br>写出 <b>${fmt(R.outFiles)} 个文件</b>，平均 ${size(R.fileMB)}`:''}<br>算力 <b>${fmt(R.t.CS/3600)} 核时</b> · ${R.cores} 核${R.nb>1?` · 分 ${R.nb} 批提交`:''}</p>
        <h4>时间花在哪（${R.dead?'跑不完':dur(R.H)}）</h4><div class="pp-stack">${segs.map(x=>`<i style="width:${x[1]/tot*100}%;background:${x[2]}" title="${x[0]} ${dur(x[1])}"></i>`).join('')}</div>
        <div class="pp-leg">${segs.map(x=>`<span><i style="background:${x[2]}"></i>${x[0]} ${dur(x[1])}</span>`).join('')}</div>
        <h4>内存</h4><p class="hint">${esc(R.mem.what)}</p>`;
      if(R.del){const D=R.del;h+=`<h4>删除这 5,000 人</h4><p>${D.dm==='cow'?`copy-on-write：约 ${fmt(D.files)} 个文件含这些人，读 + 重写 ${size(D.touched)}`:`merge-on-read：扫 ${size(D.readMB)} 找行号，写 delete 文件 ${size(D.writeMB)}${D.Cd?`；每 ${D.Cd} 天合并一次整表（摊到每周 ${fmt(D.compCS/3600)} 核时 ≈ ${money(D.cCost)}）`:''}`}<br>旧文件随快照多存 ${D.extraTB.toFixed(1)} TB ≈ <b>${money(D.stor)}/周</b><br>最晚多久真正从 S3 上消失：<b>${isFinite(D.worst)?D.worst+' 天':'永远不会'}</b>（法定 30 天）</p>`}
      if(R.glc){const G=R.glc;h+=`<h4>从 Glacier 恢复</h4><p>要恢复 <b>${Math.round(G.tb)} TB</b>（约 ${fmt(G.objs)} 个对象，按整个对象恢复，列裁剪省不了）<br>${G.tier==='bulk'?'Bulk：最长 48 小时，$2.5/TB + 每千次请求 $0.025':G.tier==='std'?'Standard：最长 12 小时，$20/TB + 每千次请求 $0.10':'还没选能用的恢复方式'}${G.rCost?` → 恢复费 <b>${money(G.rCost)}</b>`:''}${G.tmp?`<br>临时副本按 S3 标准存储收 ${G.days} 天：<b>${money(G.tmp)}</b>`:''}</p>`}
      if(R.scd){const Z=R.scd;h+=`<h4>历史怎么存</h4><p>${({scd1:'SCD1：只留当前值，旧值被覆盖，历史没了',snap:`每天一份全量快照：每天写 ${size(Z.full)}，一年平均约 ${Math.round(Z.full*(lvl.work.scd.keepDays+1)/2/1e6)} TB 在 S3 上 ≈ <b>${money(Z.stor)}/天</b>`,scd2:`SCD2：每天只 MERGE ${size(Z.chg)} 变化（关旧行 + 插新行），一年的历史约 ${size(Z.chg*lvl.work.scd.keepDays)} ≈ ${money(Z.stor)}/天`})[Z.h]}${Z.diff?`<br>全量导出以后要和当前表比对才知道谁变了：shuffle <b>${size(Z.diff)}</b>`:''}</p>`}
      if(R.mau){const M=R.mau;h+=`<h4>MAU 口径</h4><p>每天读 ${M.days} 天：${size(M.mb)} · ${rowsT(M.rows)}<br>真实 MAU 约 ${fmt(M.mau)}，平均 DAU ${fmt(M.dau)}，30 天 DAU 相加 ${fmt(M.sum)}</p>`}}
    if(lvl.calc)h+=calcHtml();
    if(R.ok&&!STREAM&&R.fsw)h+=`<h4>写回特征库</h4><p>在线库只要每个客户的最新值：<b>${fmt(R.fsw.rows)} 行</b>；30 天每天的历史值 ${fmt(R.fsw.off)} 行走 load job 进离线库。<br>写入 ${fmt(R.fsw.push)} 次/秒 + 线上读 ${fmt(R.fsw.serve)} 次/秒，${R.k.n} 个节点扛 ${fmt(R.fsw.cap)}：负载 <b>${Math.round(R.fsw.u*100)}%</b>，推理 p95 约 <b>${Math.round(R.fsw.p95)} ms</b></p>`;
    if(R.ok&&SERVE)h+=`<h4>一个请求的 p95 拆开看</h4><p>网关 + 网络 ${K.gw} ms<br>读客户特征 ${Math.round(R.cust)} ms${R.c.par?'，和候选并行':''}<br>读 ${lvl.cand} 个候选的特征 ${R.item<1?'<1':Math.round(R.item)} ms（${({seq:`逐个读：${lvl.cand} 次往返 × 平均 ${R.rm.toFixed(1)} ms`,multi:'一次批量读',cache:'进程内缓存'})[R.c.item]}）<br>模型 ${Math.round(R.model)} ms（打分 ${K.modelCPU} ms + 排队；pod 负载 ${fmt(R.qps)} × ${K.modelCPU} ms ÷ (${R.c.n} × ${K.podCores} 核) = ${Math.round(R.um*100)}%）<br>= <b>${isFinite(R.p95)?Math.round(R.p95)+' ms':'超时'}</b></p>
      <h4>在线库</h4><p>客户特征 ${fmt(R.custOps)} + 候选特征 ${fmt(R.itemOps)} + 特征管道写 ${fmt(R.wr)} = ${fmt(R.custOps+R.itemOps+R.wr)} 次/秒 ÷ ${fmt(R.fsCap)} = 负载 <b>${Math.round(R.u*100)}%</b> → 单次读 p95 ${R.u>=0.98?'超时':Math.round(R.r95)+' ms'}</p>`;
    else if(R.ok&&FEAT)h+=`<h4>你的设计</h4><p>进来：平均 ${fmt(R.avgEv)} 条/秒（${R.mbs.toFixed(1)} MB/s），10 点群发邮件高峰 <b>${fmt(R.peakEv)} 条/秒</b>（${R.peakMBs.toFixed(1)} MB/s）<br>处理能力：${R.par} 核 × ${fmt(K.beamEv)} 条/秒${R.src.key!=='customer'?` ÷ ${K.keyShuf}（多一次 shuffle）`:''} = ${fmt(R.beamCap)}${isFinite(R.apiCap)?`，CRM API 限流卡在 <b>${fmt(R.apiCap)}</b>`:''} → <b>${fmt(R.cap)} 条/秒</b><br>特征库：线上读 ${fmt(R.serve)} 次/秒 + 写 ${fmt(R.fsW)} 次/秒 ÷ ${fmt(R.fsCap)} = 负载 ${Math.round(R.fsU*100)}% → 读特征 p95 ${Math.round(R.p95-K.modelMs)} ms + 模型 ${K.modelMs} ms = <b>${Math.round(R.p95)} ms</b>${R.auto?`<br>自动扩缩容：最多 ${R.c.n} 台，全天平均约 <b>${R.avgW.toFixed(1)} 台</b>（固定开 ${R.c.n} 台要 ${money(R.c.n*R.m.price*730)}/月，现在 ${money(R.avgW*R.m.price*730)}/月）${isFinite(R.fresh)&&R.fresh>R.T+K.featProc+5?`；最差新鲜度 ${dur(R.fresh)}，出现在 ${String(Math.floor(R.worstAt/60)).padStart(2,'0')}:${String(R.worstAt%60).padStart(2,'0')}（扩容还没跟上）`:''}`:''}${R.hotEv?`<br>最大客户：高峰 ${fmt(R.hotEv)} 条/秒，单 key 上限 ${fmt(R.hotCap)} 条/秒${R.c.hotfan?`（拆成 ${K.fanout} 份）`:''} → <b>${R.hotOver?'追不上':'够'}</b>`:''}</p>`;
    else if(R.ok&&STREAM)h+=`<h4>你的设计</h4><p>进来：白天 ${fmt(R.base)} MB/s，高峰 <b>${fmt(R.peak)} MB/s</b>，全天平均 ${fmt(R.avg)} MB/s<br>消费能力：${R.par} 个并行 × ${fmt(R.cap/Math.max(1,R.par))} MB/s${R.dd&&R.dd.sb!=='none'?`（每条都要查一次${R.dd.sb==='rocks'?' RocksDB':'堆内'}状态）`:''} = <b>${fmt(R.cap)} MB/s</b>${R.cores>R.P?`（${R.cores} 核，但 Kafka 只有 ${R.P} 个分区）`:''}${R.lt?`<br>${R.lt.ev?`事件时间开窗：整点后先等 watermark ${R.lt.wm<1?'10 秒':R.lt.wm+' 分钟'}出第一版${R.lt.lm!=='drop'?`，窗口状态再留 ${lvl.late.allowMin/60} 小时接晚到的`:''}`:'处理时间开窗：到了就算进当前小时'}<br>被丢掉的订单 <b>${(R.lt.dropped*100).toFixed(R.lt.dropped&&R.lt.dropped<0.01?1:0)}%</b> · 整点后 <b>${isFinite(R.fresh)?R.fresh.toFixed(1)+' 分钟':'—'}</b> 出数`:`<br>每次提交 ${fmt(R.fpc)} 个文件 · 一小时 ${fmt(R.filesHour)} 个 · 平均 ${R.fileMB.toFixed(1)} MB`}</p>${R.dd&&R.dd.sb!=='none'?`<h4>去重状态</h4><p>每分钟约 ${fmt(R.dd.kMin)} 个新 event_id；TTL ${ttlName(R.dd.ttl)} → 状态里 ${R.dd.ttl?fmt(R.dd.keys)+' 个':'一直在涨'}${R.dd.sb==='rocks'?`，RocksDB 每个约 ${K.keyRocks} B ≈ <b>${size(R.dd.stGB*1000)}</b>（本地盘能用 ${Math.round(R.dd.diskCap)} GB）`:`，堆内每个约 ${K.keyHeap} B ≈ <b>${size((R.dd.ttl?R.dd.stGB:R.dd.dayGB)*1000)}</b>${R.dd.ttl?'':'/天'}（能给状态 ${R.dd.heapCap} GB）`}<br>挡住的重复 ${Math.round((1-R.dd.dupLeft/lvl.dedup.rate)*100)}%，漏过去的重复 <b>${(R.dd.dupLeft*100).toFixed(R.dd.dupLeft?2:0)}%</b>（要求 < ${(lvl.dedup.max*100).toFixed(2)}%）<br>每次 checkpoint 传 ${size(R.dd.ckGB*1000)}${R.dd.inc?'（增量）':'（全量）'}，要 ${dur(R.dd.ckSec)}</p>`:''}${R.out?`<h4>挂 ${lvl.outage.hours} 小时以后</h4><p>积压 <b>${size(R.out.backlog)}</b>（${fmt(R.base)} MB/s × ${lvl.outage.hours} 小时）· Kafka 保留 ${retName(R.out.ret)}${R.out.lostH?`，<b>丢 ${R.out.lostH} 小时</b>`:''}<br>恢复时 ${R.out.bn} 台 = ${R.out.bcores} 核，${R.P} 个分区 → ${R.out.bpar} 个并行 × ${K.streamCore} = ${fmt(R.out.bcap)} MB/s；减掉还在进来的 ${fmt(R.base)} MB/s → 追平 <b>${isFinite(R.out.catchSec)?dur(R.out.catchSec):'追不上'}</b>（要求 ${lvl.outage.catchMin} 分钟）<br>Kafka 盘 ${money(R.out.retCost)}/月${R.out.burstCost?` · 临时扩容 ${money(R.out.burstCost)}/次`:''}</p>`:''}`;
    return h}
  function calcHtml(){const C=lvl.calc;const d=calcSt.d,v=calcSt.v;const tb=d*C.dailyGB/1000;const sec=tb*1e6/v;
    return `<h4>回填计算器（估算）</h4><div class="bd-chips">${C.days.map(x=>`<button data-calc="d" data-cv="${x}" class="${x===d?'on':''}" aria-pressed="${x===d}">${x} 天</button>`).join('')}</div>
     <div class="bd-chips">${C.mbs.map(x=>`<button data-calc="v" data-cv="${x}" class="${x===v?'on':''}" aria-pressed="${x===v}">${x>=1000?x/1000+' GB/s':x+' MB/s'}</button>`).join('')}</div>
     <div class="bd-kpi"><div class="ok"><b>${tb>=1?(+tb.toPrecision(3))+' TB':Math.round(tb*1000)+' GB'}</b><span>要补的数据量（每天 ${C.dailyGB} GB × ${d}）</span></div><div class="ok"><b>${dur(sec)}</b><span>理论耗时（÷ 有效吞吐）</span></div></div>
     <p class="hint">实际还要加 shuffle、热点、worker 启动、写库限速和重试。</p>`}
  function faultHtml(){
    if(SERVE)return `<div class="bd-tg"><span>流量 ×1.5（大客户搞活动）<small>${fmt(lvl.serveQPS*1.5)} QPS</small></span><button data-chaos="1" class="bad${chaos?' on':''}" aria-pressed="${chaos}">${chaos?'开':'关'}</button></div>
      ${R.ok?`<div class="bd-kpi"><div class="${R.p95<=lvl.p95Ms?'ok':'bad'}"><b>${isFinite(R.p95)?Math.round(R.p95)+' ms':'超时'}</b><span>平时 p95</span></div><div class="${R.surge.p95<=lvl.p95Ms*1.5?'ok':'bad'}"><b>${isFinite(R.surge.p95)?Math.round(R.surge.p95)+' ms':'超时'}</b><span>×1.5 时 p95</span></div></div>`:''}<p class="hint">打开后「跑一遍」演示 ×1.5 流量下的那个请求。评级按平时流量算，×1.5 只是看余量。</p>`;
    if(FEAT)return `<div class="bd-tg"><span>10 点高峰挂一台 worker<small>Dataflow 换一台、从上次的状态接着处理，约 ${dur(120)} 不处理</small></span><button data-chaos="1" class="bad${chaos?' on':''}" aria-pressed="${chaos}">${chaos?'开':'关'}</button></div>
      ${R.ok?`<div class="bd-kpi"><div class="${R.catchup<600?'ok':'bad'}"><b>${isFinite(R.catchup)?dur(R.catchup):'追不上'}</b><span>挂了之后多久追上</span></div><div class="${R.c.dedup?'ok':'bad'}"><b>${R.c.dedup?'去重':'会重复计数'}</b><span>恢复时重放的那段</span></div></div>`:''}<p class="hint">「跑一天」时会在 10:05 群发高峰挂一台。</p>`;
    if(STREAM)return `<div class="bd-tg"><span>晚高峰挂一台 TaskManager<small>Flink 从上一个 checkpoint 恢复，约 ${R.ok?dur(R.recover):'—'} 不消费</small></span><button data-chaos="1" class="bad${chaos?' on':''}" aria-pressed="${chaos}">${chaos?'开':'关'}</button></div>
      ${R.ok?`<div class="bd-kpi"><div class="${R.catchup<900?'ok':'bad'}"><b>${isFinite(R.catchup)?dur(R.catchup):'追不上'}</b><span>挂了之后多久追上</span></div><div class="${R.ck?'ok':'bad'}"><b>${R.ck?'从 checkpoint':'不知道'}</b><span>从哪接着读</span></div></div>`:''}<p class="hint">「跑一天」时会在 20:30 高峰挂一台。</p>`;
    return `<div class="bd-tg"><span>跑到 60% 时挂一次<small>一台机器被收回 / 作业失败</small></span><button data-chaos="1" class="bad${chaos?' on':''}" aria-pressed="${chaos}">${chaos?'开':'关'}</button></div>
     ${R.ok&&!R.dead?`<div class="bd-kpi"><div class="${R.H<=R.sla?'ok':'bad'}"><b>${dur(R.H)}</b><span>一切顺利</span></div><div class="${R.Hf<=R.sla?'ok':'bad'}"><b>${dur(R.Hf)}</b><span>挂一次</span></div></div>
     <div class="bd-say">${R.resume?`Dataflow 批作业挂一台 worker 不会整个失败：失败的 bundle（一小块数据）自动重试，做完的不重做。写入按（customer_id, 特征, 日期）upsert，重试只是覆盖。`:R.nb>1?`分 ${R.nb} 批提交：挂了只重跑当前这一批${R.idem?'，覆盖写所以不会重复。':'——但写入是追加，重跑的那批会写出重复。'}`:`没分批：整个作业最后才提交，挂了前面算的全白费，从头再来${R.progressive&&!R.idem?'；而且流式写进去的那部分会写两遍。':'。'}`}${R.c.spot?' 你用的是 spot，按「一定会挂一次」算。':''}</div>`:''}<p class="hint">打开后「跑一遍」会演示挂掉的那一刻。评级始终按「挂一次也要赶上 SLA」算。</p>`}
  const seg=(key,opts,cur)=>`<div class="bd-chips">${opts.map(([v,t])=>`<button data-set="${key}" data-v="${esc(JSON.stringify(v))}" class="${cur===v?'on':''}" aria-pressed="${cur===v}">${esc(t)}</button>`).join('')}</div>`;
  const tog=(key,on,label,sub)=>`<div class="bd-tg"><span>${label}${sub?`<small>${sub}</small>`:''}</span><button data-tog="${key}" class="${on?'on':''}" aria-pressed="${!!on}">${on?'开':'关'}</button></div>`;
  function compHtml(){
    if(selEdge){const [a,b]=selEdge.split('>');const A=nodeById(a),Bn=nodeById(b);return `<p><b>${esc(PC[A.type].label)} → ${esc(PC[Bn.type].label)}</b></p><button class="bd-del" data-deledge="1">删掉这条线</button>`}
    const n=sel&&nodeById(sel);if(!n)return '<p class="hint">点画布上的组件改它的配置。数据源上可以开列裁剪、分区裁剪；Spark 上调台数、机型、UDF、join、分批；写入端选写法。</p>';
    const x=withDef(n);const s=PC[n.type];const d=lvl.ds[n.ds]||{};
    let h=`<p><b style="font-size:16px">${esc(s.label)}</b><br><span class="hint">${esc(s.desc)}</span></p>`;
    if(n.type==='pq'){h+=tog('col',x.col,'列裁剪：只读要的列',d.colFrac?`只要 ${d.cols||''}，约 ${Math.round(d.colFrac*100)}% 的字节`:'');
      if(d.glacier)h+=`<h4>先从 Glacier Deep Archive 恢复</h4>`+seg('rtier',[['none','不恢复，直接读'],['exp','Expedited（加急）'],['std','Standard：12 小时内，$20/TB'],['bulk','Bulk：48 小时内，$2.5/TB']],x.rtier)+`<h4>恢复出的副本留几天</h4>`+seg('rdays',[[1,'1 天'],[3,'3 天'],[7,'7 天'],[30,'30 天']],x.rdays)+`<p class="hint">恢复按整个对象：列裁剪省的是读和算，省不了恢复费。临时副本按 S3 标准存储收费（$23/TB·月），到期自动删。</p>`;
      if(d.bucket)h+=tog('bucket',x.bucket,`按 user_id 分桶存（${fmt(d.bucket)} 个桶，桶内排好序）`,d.bucketNote||'');
      if(d.files)h+=tog('compact',x.compact,'定时合并小文件（合到 256 MB）',`现在 ${fmt(d.files)} 个文件，平均 ${size(d.tb*1e6/d.files)}；每天新增约 ${size(d.dailyMB||0)} 要合并`);
      if(!(lvl.work||{}).mau&&!(lvl.work||{}).del&&(d.days||d.needDays))h+=tog('part',x.part,'分区裁剪：只读要的日期',d.needDays&&d.needDays<d.days?`这次只要 ${d.needDays} 天 / 共 ${d.days} 天`:d.days?`这次要全部 ${d.days} 天，裁不掉`:'')}
    if(n.type==='pg'){h+=`<h4>导出方式</h4>`+seg('inc',[[false,'全量导出'],[true,'按 updated_at 增量']],!!x.inc)+`<h4>从哪导</h4>`+seg('replica',[[false,'主库'],[true,'只读副本']],!!x.replica)}
    if(n.type==='cdc')h+=`<p class="hint">每天变化约 ${Math.round((d.changeFrac||0)*1000)/10}% 的行（新增 + 更新 + 删除），删除也会带一条墓碑事件。写入端要能按主键合并。</p>`;
    if(n.type==='kafka'&&lvl.mode==='batch'){const r=srcRead(lvl,x);h+=`<p class="hint">Kafka 只保留最近 ${d.retDays} 天（retention），更早的已经删了。这次要补 ${r.needDays} 天，能读到 ${r.avDays} 天 = ${size(r.mb)}；回放约 ${x.parts} 分区 × ${K.kafkaPart} MB/s。</p>`}
    else if(n.type==='kafka'){h+=`<h4>分区数</h4>`+seg('parts',[[32,'32'],[64,'64'],[128,'128'],[256,'256']],x.parts)+`<p class="hint">一个分区同时只能被一个消费者读：分区数就是并行度上限。</p>`;
      if(lvl.outage){const hTB=d.eps*d.kb/1000*CURVE.reduce((a,b)=>a+b,0)/24*3600/1e6;h+=`<h4>消息保留多久（retention）</h4>`+seg('ret',[[4,'4 小时'],[12,'12 小时'],[24,'24 小时'],[168,'7 天'],['tier','7 天（分层：本地 24 小时 + S3）']],x.ret)+`<p class="hint">每小时约 ${hTB.toFixed(2)} TB × 3 副本，broker 盘 $45/TB·月 → 每留 1 小时约 ${money(hTB*K.kRF*K.kTBm)}/月；分层存储把旧段放 S3（$23/TB·月、不用 3 副本）。</p>`}
      if(FEAT)h+=`<h4>消息 key（决定进哪个分区）</h4>`+seg('key',[['customer','customer_id'],['random','不设 key（轮询）']],x.key)+`<p class="hint">同一个 key 一定进同一个分区，分区内有序。</p>`}
    if(n.type==='beam'){const m=MACH[x.mach]||MACH.df4;
      h+=`<h4>机型</h4>`+seg('mach',Object.entries(MACH).filter(([k,v])=>v.df).map(([k,v])=>[k,`${v.label} $${v.price}/时`]),x.mach)+
        `<h4>worker 数（${x.n*m.vcpu} 核）</h4><div class="pp-num"><button data-n="-1" aria-label="少一台">−</button><b>${x.n}</b><button data-n="1" aria-label="多一台">+</button><button data-n="h">÷2</button><button data-n="x2">×2</button></div>`;
      if(FEAT){h+=`<h4>窗口：多久写一次特征</h4>`+seg('trig',TRIG,x.trig)+`<p class="hint">每个窗口结束时，把这段时间里有变化的客户特征写进在线库。窗口越长，同一客户的多次更新合成一次写；越短越新鲜。</p>`+
        tog('dedup',x.dedup,'按 event_id 去重','有状态 DoFn 记住最近 10 分钟的 event_id')+
        `<h4>补账号信息（enrichment）</h4>`+seg('enrich',[['api','每条调 CRM API'],['cache','本地缓存 + 未命中调 API'],['side','侧输入：每 5 分钟刷全量账号表']],x.enrich)+`<p class="hint">CRM API 限流 ${fmt(K.crmApi)} 次/秒。账号表 200 万行 × 1 KB ≈ 2 GB。</p>`;
        if(lvl.autoscale)h+=`<h4>台数怎么定</h4>`+seg('auto',[['off','固定台数'],['auto','自动扩缩容'],['sched','自动 + 9:50 提前扩容']],x.auto)+`<p class="hint">${x.auto==='off'?'上面的台数一直开着。':`上面的台数是最多开到几台；最少 ${K.minW} 台。自动扩容从看到积压到新 worker 干活约 ${dur(K.scaleLag)}。`}</p>`;
        const fd=Object.values(lvl.ds)[0]||{};if(fd.hotShare)h+=tog('hotfan',x.hotfan,`热点客户拆成 ${K.fanout} 个分片 key`,`最大客户占 ${Math.round(fd.hotShare*100)}%；同一个 key 只能串行处理约 ${fmt(K.keyEv)} 条/秒`)}
      else{if((lvl.work||{}).shuffle)h+=`<h4>按客户聚合怎么写</h4>`+seg('agg',[['gbk','GroupByKey 再遍历'],['combine','Combine.perKey（先局部聚合）']],x.agg)+`<p class="hint">7 天 / 30 天点击数、会议数这类计数、求和都能先局部合并。</p>`;
        const outs=S.edges.filter(e=>e[0]===n.id).map(e=>nodeById(e[1])).filter(Boolean);
        if(outs.some(q=>q.type==='fs'))h+=tog('throttle',x.throttle,'限制写入速度','写在线库 ≤ 节点容量 × 70% − 线上读')}}
    if(n.type==='req')h+=`<p class="hint">${fmt(lvl.serveQPS)} QPS，每个请求给 ${lvl.cand} 个候选打分。客户特征 90 秒内更新；候选（商品）特征一天变几次。</p>`;
    if(n.type==='inf'){h+=`<h4>推理 pod（每个 ${K.podCores} 核，$${K.podPrice}/时）</h4><div class="pp-num"><button data-n="-10" aria-label="少 10 个">−10</button><button data-n="-1" aria-label="少一个">−</button><b>${x.n}</b><button data-n="1" aria-label="多一个">+</button><button data-n="10" aria-label="多 10 个">+10</button></div>
      <h4>候选特征怎么读</h4>`+seg('item',[['seq',`逐个读（${lvl.cand} 次往返）`],['multi','一次批量读（multi-get）'],['cache','进程内缓存，每 5 分钟全量刷新']],x.item)+
      `<h4>客户特征</h4>`+seg('cust',[['none','每次都读在线库'],['ttl60','缓存 60 秒']],x.cust)+tog('par',x.par,'客户特征和候选特征并行读','两次读互不依赖')}
    if(n.type==='fs'){h+=`<h4>在线库节点</h4><div class="pp-num"><button data-n="-1" aria-label="少一个">−</button><b>${x.n}</b><button data-n="1" aria-label="多一个">+</button><button data-n="x2">×2</button></div><p class="hint">每节点约 ${fmt(K.fsNode)} 次读写/秒，$${K.fsPrice}/小时；线上推理一直在读 ${fmt(lvl.serveQPS||0)} 次/秒。${!FEAT&&lvl.fsBase?`平时 ${lvl.fsBase} 个节点，多加的只在回填期间计费，加完约 20 分钟才均衡。`:''}</p>`;
      if(SERVE){}else if(FEAT)h+=tog('offline',x.offline,'同时写离线库（训练用）','同一份逻辑算出来的值，线上推理和离线训练都用它');
      else h+=tog('ver',x.ver,'写到新版本表，再切读指针','features_v2 写完再切；出问题切回 v1')+(x.ver?tog('validate',x.validate,'切之前校验','行数、空值率、每个特征的分布 vs 旧版本，约 10 分钟'):'')}
    if(n.type==='py'){h+=`<h4>进程数</h4>`+seg('procs',[[1,'1 个'],[8,'8 个']],x.procs)+(lvl.work&&lvl.work.udf?`<h4>UDF</h4>`+seg('vec',[[false,`逐行（每核 ${fmt(lvl.work.udf.plain)} 行/秒）`],[true,`pandas 向量化（${fmt(lvl.work.udf.vec)} 行/秒）`]],!!x.vec):'')}
    if(n.type==='spark'||n.type==='flink'){const m=MACH[x.mach];
      h+=`<h4>机型</h4>`+seg('mach',Object.entries(MACH).map(([k,v])=>[k,`${v.label} $${v.price}/时`]),x.mach)+
        `<h4>台数（${x.n*m.vcpu} 核）</h4><div class="pp-num"><button data-n="-1" aria-label="少一台">−</button><b>${x.n}</b><button data-n="1" aria-label="多一台">+</button><button data-n="h">÷2</button><button data-n="x2">×2</button></div>`}
    if(n.type==='spark'){
      h+=tog('spot',x.spot,'spot 机器','便宜 70%，但随时可能被收回');
      if(lvl.work&&lvl.work.udf)h+=`<h4>UDF</h4>`+seg('vec',[[false,`逐行（每核 ${fmt(lvl.work.udf.plain)} 行/秒）`],[true,`pandas 向量化（${fmt(lvl.work.udf.vec)} 行/秒）`]],!!x.vec);
      const ins=S.edges.filter(e=>e[1]===n.id).map(e=>nodeById(e[0])).filter(Boolean);const hasDim=ins.some(q=>(lvl.ds[q.ds]||{}).dim);const hasHot=ins.some(q=>(lvl.ds[q.ds]||{}).hot);
      if(hasDim){h+=`<h4>join 方式</h4>`+seg('join',[['shuffle','shuffle（sort-merge）'],['broadcast','广播小表']],x.join);
        const asofIn=ins.some(q=>(lvl.ds[q.ds]||{}).pit==='asof');
        if(x.join==='shuffle'&&hasHot)h+=`<h4>倾斜处理</h4>`+seg('skew',[['none','不处理'],['salt','加盐 ×32'],['aqe','AQE 自动拆分'],...(asofIn?[['bucket','按（客户, 日期）分桶']]:[])],x.skew)+(asofIn?'<p class="hint">as-of join：每条样本找它之前最近的一条特征值。</p>':'')}
      const W=lvl.work||{};
      if(ins.some(q=>(lvl.ds[q.ds]||{}).files))h+=`<h4>driver 内存</h4>`+seg('drv',[[4,'4 GB'],[8,'8 GB'],[16,'16 GB'],[32,'32 GB']],x.drv)+`<p class="hint">driver 要先列出所有文件、把元数据装进内存，才能分 task。</p>`;
      if(W.group){h+=`<h4>聚合怎么写</h4>`+seg('agg',[['list','collect_list 全部事件'],['cap','只留最近 1,000 条'],['filter','先过滤机器人账号']],x.agg)+`<h4>倾斜处理</h4>`+seg('skew',[['none','不处理'],['salt','加盐 ×32'],['aqe','AQE 自动拆分']],x.skew)}
      if(W.mau)h+=`<h4>30 天去重用户数（MAU）怎么算</h4>`+seg('mau',[['set','size(collect_set(user_id))'],['distinct','每天重扫 30 天 COUNT(DISTINCT)'],['sum','把每天的 DAU 加起来'],['hll','每天存 HLL sketch，30 天合并']],x.mau)+`<p class="hint">产品接受 ±1% 误差。HLL（HyperLogLog）sketch 可以合并：两天的 sketch 求并集 = 两天合起来的去重人数。</p>`;
      if(W.win)h+=`<h4>窗口</h4>`+seg('win',[['global','Window.orderBy(ts)'],['part','partitionBy(user_id).orderBy(ts)']],x.win)+`<p class="hint">lag(ts) 求相邻事件间隔，超过 30 分钟就切一个新会话。</p>`;
      if(W.write)h+=`<h4>写之前</h4>`+seg('wmode',[['none','直接写'],['coalesce','coalesce(20)'],['rp','repartition(country)'],['rps','repartition(country, 盐)']],x.wmode)+`<p class="hint">shuffle 之后有 ${fmt(W.write.shufParts)} 个 task，按 ${W.write.fanout} 个国家 partitionBy 写出。</p>`;
      const days=Math.max(0,...ins.map(q=>(lvl.ds[q.ds]||{}).days||0));
      if(days>1)h+=`<h4>分批提交</h4>`+seg('batch',[[0,'不分批'],[1,'每批 1 天'],[7,'7 天'],[30,'30 天'],[90,'90 天']],x.batch)+`<p class="hint">一批跑完提交一批；挂了只重跑这一批。每批调度约 ${K.batchOv} 秒。</p>`;
      const outs=S.edges.filter(e=>e[0]===n.id).map(e=>nodeById(e[1])).filter(Boolean);
      if(outs.some(q=>q.type==='es'))h+=tog('throttle',x.throttle,'限制写入并发','推的速度不超过 ES 能吃的量');}
    if(n.type==='flink'){h+=`<h4>checkpoint 间隔</h4>`+seg('ckpt',CK,x.ckpt)+`<p class="hint">Iceberg sink 在 checkpoint 时提交：间隔 = 数据最晚多久可见，也 = 每个 writer 多久出一个文件。</p>`;
      if(lvl.late){h+=`<h4>按什么时间开一小时的窗</h4>`+seg('time',[['proc','处理时间（消息到 Flink 的时间）'],['event','事件时间（订单 created_at）']],x.time);
        if(x.time==='event')h+=`<h4>watermark：等多久就出这个小时的数</h4>`+seg('wm',[[0.17,'10 秒'],[1,'1 分钟'],[10,'10 分钟'],[120,'2 小时']],x.wm)+`<h4>比 watermark 还晚到的</h4>`+seg('late',[['drop','直接丢掉'],['update',`允许迟到 ${lvl.late.allowMin/60} 小时：再更新那一小时`],['side',`允许迟到 ${lvl.late.allowMin/60} 小时 + 更晚的进侧输出，凌晨批作业补`]],x.late)+`<p class="hint">晚到分布：${lvl.late.tailText}</p>`}
      else if(lvl.dedup){h+=`<h4>去重状态放哪</h4>`+seg('sb',[['none','不去重'],['heap','堆内存（HashMap）'],['rocks','RocksDB（本地 SSD）']],x.sb)+(x.sb!=='none'?`<h4>状态 TTL：event_id 记多久</h4>`+seg('ttl',[[10,'10 分钟'],[60,'1 小时'],[1440,'24 小时'],[0,'永不过期']],x.ttl)+(x.sb==='rocks'?tog('inc',x.inc,'增量 checkpoint','只传上次以来新写的 SST 文件，不传整个状态'):''):'')+`<p class="hint">重复最晚多久到：${esc(lvl.dedup.tailText)}</p>`}
      else if(lvl.outage)h+=`<h4>恢复时临时扩到几台</h4>`+seg('burst',[[0,'不扩'],[4,'4 台'],[5,'5 台'],[8,'8 台']],x.burst)+`<p class="hint">修好以后先开大集群追积压，追平再缩回 ${x.n} 台；多开的只按那段时间计费。</p>`;
      else h+=tog('shuf',x.shuf,'写前按（小时, 国家）hash 分发','每个分区只由一个 writer 写，文件少；但大国家会压在一个 writer 上')}
    if(n.type==='bq'){h+=`<h4>写入方式</h4>`+seg('mode',[['load','load job（免费）'],['stream','流式写入（$0.025/GB）']],x.mode);if(x.mode==='load')h+=tog('trunc',x.trunc,'按分区覆盖（WRITE_TRUNCATE）','重跑哪天就整天替换，不会重复')}
    if(n.type==='lake'&&(lvl.work||{}).del){h+=`<h4>怎么删这 5,000 个人</h4>`+seg('dmode',[['cow','copy-on-write：重写含这些人的文件'],['mor','merge-on-read：只写 delete 文件']],x.dmode)+(x.dmode==='mor'?`<h4>多久合并一次（真正去掉删除的行）</h4>`+seg('compactD',[[0,'不合并'],[30,'每月一次'],[14,'每两周一次']],x.compactD):'')+`<h4>旧快照</h4>`+seg('expire',[[0,'不跑 expire_snapshots'],[7,'expire_snapshots 保留 7 天']],x.expire)+`<p class="hint">Iceberg 每次写都生成新快照；旧快照引用的数据文件要等快照过期、再清理孤儿文件，才真正从 S3 上删掉。快照留 7 天是为了坏写入能回滚。</p>`}
    else if(n.type==='lake'&&(lvl.work||{}).scd){h+=`<h4>客户变了以后怎么存</h4>`+seg('hist',[['scd1','MERGE 覆盖当前值（SCD1）'],['snap','每天存一份全量快照'],['scd2','SCD2：关旧行 + 插新行']],x.hist)+`<p class="hint">SCD2 每行带 valid_from / valid_to / is_current：客户变一次，旧行的 valid_to 填上变化时间，再插一行新的。</p>`}
    else if(n.type==='lake'){h+=`<h4>写法</h4>`+seg('mode',Object.entries(LAKE).map(([k,v])=>[k,v]),x.mode);if(STREAM&&!lvl.late)h+=tog('compact',x.compact,'定时合并小文件','每小时把上一个小时合成 512 MB 的大文件')}
    if(n.type==='es'){h+=`<h4>数据节点</h4><div class="pp-num"><button data-n="-1" aria-label="少一个">−</button><b>${x.n}</b><button data-n="1" aria-label="多一个">+</button><button data-n="x2">×2</button></div><p class="hint">每个节点约 ${fmt(K.esNode)} 条/秒（1 副本、1 秒 refresh），$${K.esPrice}/小时。</p>`+
      tog('bulk',x.bulk,'导入期间副本 0、关 refresh',`写入约 ${K.esFast} 倍；导完改回 1 副本，要等副本复制完`)+tog('docid',x.docid,'用商品 ID 当文档 _id','重试只会覆盖，不会多出重复文档')}
    if(s.role!=='src'||(lvl.palette||[]).includes(n.type))h+=`<button class="bd-del" data-delnode="1">删掉这个组件</button>`;
    return h}
  /* 动画回放 */
  const CELLS=()=>!R.ok||STREAM?0:R.parts>1?R.parts:100;
  function runPanel(){
    const p=$('pp-run');if(!R.ok){p.innerHTML=`<h4>回放</h4><p class="hint">把管道接通以后，点「▶ 跑」看结果。</p>`;return}
    if(SERVE){p.innerHTML=`<h4>回放 · 一个 p95 请求的调用链（trace）${chaos?' · 流量 ×1.5':''}</h4><div class="pp-tl"><i id="pp-bar"></i><b id="pp-clock">0 ms</b></div>
      <canvas id="pp-c1" height="230" style="width:100%"></canvas><div class="pp-leg"><span><i style="background:#8d97c7"></i>网关</span><span><i style="background:#a3e635"></i>读客户特征</span><span><i style="background:#7dd3fc"></i>读候选特征</span><span><i style="background:#f7b955"></i>模型排队</span><span><i style="background:#c4a5ff"></i>模型打分</span><span><i style="background:#f7e463"></i>${lvl.p95Ms} ms 线</span></div>
      <div class="pp-ev" id="pp-ev">点「▶ 跑」看一个慢请求（p95）的时间都花在哪。</div>`}
    else if(FEAT){p.innerHTML=`<h4>回放 · 一天的 CRM 事件</h4><div class="pp-tl"><i id="pp-bar"></i><b id="pp-clock">00:00</b></div>
      <div class="pp-row"><div><canvas id="pp-c1" height="200"></canvas><div class="pp-leg"><span><i style="background:#7dd3fc"></i>进来的事件/秒</span><span><i style="background:#5ee0a0"></i>处理上限</span><span><i style="background:#e8452c"></i>积压</span></div></div>
      <div><canvas id="pp-c2" height="200"></canvas><div class="pp-leg"><span><i style="background:#a3e635"></i>特征新鲜度（秒）</span><span><i style="background:#c4a5ff"></i>推理 p95（ms）</span><span><i style="background:#f7e463"></i>要求线</span></div></div></div>
      <div class="pp-ev" id="pp-ev">点「▶ 跑」。</div>`}
    else if(STREAM){p.innerHTML=`<h4>回放 · 一天的流量</h4><div class="pp-tl"><i id="pp-bar"></i><b id="pp-clock">00:00</b></div>
      <div class="pp-row"><div><canvas id="pp-c1" height="200"></canvas><div class="pp-leg"><span><i style="background:#7dd3fc"></i>进来的流量</span><span><i style="background:#5ee0a0"></i>消费上限</span><span><i style="background:#e8452c"></i>积压（延迟）</span></div></div>
      <div><canvas id="pp-c2" height="200"></canvas><div class="pp-leg"><span><i style="background:#4fc1c6"></i>当前小时分区里的文件（宽度 = 大小）</span></div></div></div>
      <div class="pp-ev" id="pp-ev">点「▶ 跑」。</div>`}
    else{const nc=CELLS();p.innerHTML=`<h4>回放 · ${R.parts>1?`${nc} 个日期分区`:'整表（每格 1%）'} · ${R.cores} 个核</h4><div class="pp-tl"><i id="pp-bar"></i><em id="pp-sla"></em><b id="pp-clock">0 / SLA ${lvl.sla} 小时</b></div>
      <div class="pp-row"><div><canvas id="pp-c1" height="210"></canvas><div class="pp-leg"><span><i style="background:#2a3874"></i>还没跑</span><span><i style="background:#6b7bd6"></i>算完、还没提交</span><span><i style="background:#5ee0a0"></i>已提交（可查）</span><span><i style="background:#f7b955"></i>写了两遍</span></div></div>
      <div><canvas id="pp-c2" height="210"></canvas><div class="pp-leg"><span><i style="background:#5ee0a0"></i>忙</span><span><i style="background:#f7e463"></i>等写入端</span><span><i style="background:#ff9f5a"></i>热点 task</span><span><i style="background:#e8452c"></i>挂了 / OOM</span></div></div></div>
      <div class="pp-ev" id="pp-ev">点「▶ 跑」：${R.resume?(R.progressive?'边算边写进线上特征表':'全部写进新版本表，校验完一次切过去'):R.nb>1?`分 ${R.nb} 批，一批提交一批`:'整个作业跑完才一起提交'}。${chaos?'故障演练已打开：跑到 60% 会挂一次。':R.c.spot?'用的是 spot：回放里会被收回一次。':''}</div>`}
    const s=last&&last.sig===sig()?last:null;if(s)frame(s,s.T);else frame(mkPlan(),0)}
  const sig=()=>JSON.stringify([S.nodes,S.edges,chaos]);
  function mkPlan(){
    if(SERVE)return {serve:true,T:1,RR:chaos?R.surge:R,sig:sig()};
    if(FEAT){const step=60,N=1440;let lag=0;const pts=[];const failAt=chaos?10*3600+300:-1;const rec=R.recover;
      for(let i=0;i<=N;i++){const t=i*step;const h=t/3600;const inR=R.avgEv*CURVE_CRM[Math.floor(h)%24];const down=failAt>=0&&t>=failAt&&t<failAt+rec;const cap=R.util>1?R.cap:(R.capArr[i]??R.cap);const c=down?cap*(1-1/Math.max(1,R.c.n)):cap;
        lag=Math.max(0,lag+(inR-c)*step);const fr=isFinite(R.fresh)?R.T+K.featProc+lag/Math.max(cap,1e-9):(R.T+K.featProc+lag/Math.max(cap,1e-9));
        const w=Math.min(inR,c)*COLLAPSE[R.T];const u=(R.serve*(0.6+0.4*CURVE_CRM[Math.floor(h)%24]/5)+w)/R.fsCap;pts.push({t,inR,c,lag,fr,p95:p95At(u)})}
      return {stream:true,feat:true,T:86400,pts,sig:sig()}}
    if(STREAM){const step=60,N=1440;const cap=R.cap;let lag=0,lost=0,caught=-1;const pts=[];const failAt=chaos?20.5*3600:-1;const rec=R.recover;
      const O=lvl.outage&&R.out;const oS=10*3600,oE=O?oS+lvl.outage.hours*3600:0;const keep=O?R.base*R.out.keepH*3600:Infinity;
      for(let i=0;i<=N;i++){const t=i*step;const h=t/3600;const inR=O&&t>=oS&&t<oE+7200?R.base:R.base*curveAt(h);const down=failAt>=0&&t>=failAt&&t<failAt+rec;let c=down?0:cap;
        if(O){if(t>=oS&&t<oE)c=0;else if(t>=oE&&caught<0)c=R.out.bcap}
        lag=Math.max(0,lag+(inR-c)*step);if(lag>keep){lost+=lag-keep;lag=keep}
        if(O&&t>=oE&&caught<0&&lag===0)caught=t;
        const fr=(R.ck?(R.ck+30)/60:Infinity)+lag/Math.max(c||cap,1e-9)/60;pts.push({t,inR,c,lag,fr,lost})}
      return {stream:true,T:86400,pts,oS,oE,caught,sig:sig()}}
    const st=R.startup+R.pre,C=R.C,nb=R.nb,T0=st+C;let T,abortAt=null,fT=null,gap=0;
    if(R.dead){abortAt=R.oom&&R.oom.k==='driver'?R.startup+Math.min(R.pre,60):R.fail&&R.fail.k==='gexpire'?st+C*0.5:st+C*(R.oom?(R.oom.k==='py'?0.03:R.oom.k==='bcast'?0.08:0.55):R.fail.k==='disk'?0.65:0.12);T=abortAt+Math.max(60,C*0.04)}
    else if(R.resume&&chaos){fT=st+0.6*C;gap=K.dfRetry;T=fT+gap+0.4*C}
    else if(chaos||R.c.spot){fT=st+0.6*C;gap=nb>1?60:st;T=fT+gap+(1-(nb>1?R.commF:0))*C+R.repl}
    else T=T0+R.repl;
    return {T,abortAt,fT,gap,st,C,nb,sig:sig()}}
  function at(P,t){ // 回放第 t 秒的状态
    const {C,nb}=P;const st=P.st;const tailF=C>0?Math.min(0.5,R.t.tail/C):0;
    if(t<st)return {ph:'boot',p:0,cm:0,dup:0};
    if(P.abortAt!=null&&t>=P.abortAt){const p=(P.abortAt-st)/C;return {ph:'abort',p,cm:R.progressive?p:nb>1?Math.floor(p*nb)/nb:0,dup:0}}
    let p,dup=0,ph='run',re=false;
    if(P.fT==null||t<P.fT)p=(t-st)/C;
    else if(t<P.fT+P.gap){p=0.6;ph='fail'}
    else{const b=R.resume?0.6:nb>1?R.commF:0;p=b+(t-P.fT-P.gap)/C;re=!R.resume;
      if(R.progressive&&!R.idem){dup=Math.min(p,0.6)-b;if(dup<0)dup=0}}
    let lost=0;if(re&&!R.progressive){lost=0}
    p=Math.min(1,Math.max(0,p));
    if(p>=1&&R.repl>0&&t<P.T)ph='repl';else if(p>=1)ph='done';else if(ph==='run'&&p>1-tailF&&tailF>0.01&&nb<=1)ph='hot';
    let cm=R.progressive?p:nb>1?Math.floor(p*nb+1e-9)/nb:(p>=1?1:0);
    if(ph==='fail'){cm=R.progressive?0.6:nb>1?R.commF:0}
    let done=ph==='fail'?(R.resume?0.6:nb>1?R.commF:R.progressive?0.6:0):p; // 已算完的格子
    if(re&&nb<=1&&!R.progressive){done=p}
    return {ph,p:done,cm,dup:Math.max(0,dup),dupFrom:nb>1?R.commF:0,re}}
  function frame(P,t){
    const bar=$('pp-bar');if(!bar)return;
    if(P.serve)return frameServe(P,t);
    if(P.feat)return frameFeat(P,t);
    if(P.stream)return frameStream(P,t);
    const T=P.T,sla=R.sla;const span=Math.max(T,sla*1.08);const s=at(P,t);
    bar.style.width=Math.min(100,t/span*100)+'%';bar.className=t>sla||s.ph==='abort'?'bad':'';
    const em=$('pp-sla');if(em)em.style.left=(sla/span*100)+'%';
    const spent=(R.nodes*R.price+(R.k.type==='es'?R.k.n*K.esPrice:0))*Math.max(0,t-(R.glc?R.glc.sec:0))/3600+R.extraCost*Math.min(1,R.glc?t/Math.max(1,R.glc.sec):s.p);
    $('pp-clock').textContent=`${dur(t)} / SLA ${lvl.sla} 小时 · 已花 ${money(spent)}`;
    // 分区格子
    const c1=$('pp-c1');const nc=CELLS();const W=c1.clientWidth||600;const dpr=window.devicePixelRatio||1;c1.width=W*dpr;c1.height=210*dpr;const g=c1.getContext('2d');g.scale(dpr,dpr);
    const cols=Math.ceil(Math.sqrt(nc*W/200));const rows=Math.ceil(nc/cols);const cw=W/cols,chh=Math.min(200/rows,cw*1.6);
    for(let i=0;i<nc;i++){const f=(i+0.5)/nc;let col='#2a3874';
      if(f<=s.cm)col='#5ee0a0';else if(f<=s.p)col='#6b7bd6';
      if(s.dup>0&&f>s.dupFrom&&f<=s.dupFrom+s.dup)col='#f7b955';
      if(s.ph==='abort'&&f>s.cm&&f<=s.p+0.02)col='#e8452c';
      if(s.ph==='fail'&&f>s.cm&&f<=0.6)col='#e8452c';
      g.fillStyle=col;const x=(i%cols)*cw,y=Math.floor(i/cols)*chh;g.fillRect(x+0.6,y+0.6,Math.max(0.8,cw-1.2),Math.max(0.8,chh-1.2))}
    // 槽位
    const c2=$('pp-c2');const W2=c2.clientWidth||400;c2.width=W2*dpr;c2.height=210*dpr;const q=c2.getContext('2d');q.scale(dpr,dpr);
    const ns=Math.min(R.cores,192);const sc=Math.ceil(Math.sqrt(ns*W2/200));const sr=Math.ceil(ns/sc);const sw=W2/sc,sh=Math.min(200/sr,sw);
    const waitF=R.es&&R.t.sinkPar>R.t.computeSec?1-R.t.computeSec/R.t.sinkPar:0;
    for(let i=0;i<ns;i++){let col='#1e2a5c';
      if(s.ph==='run'){const fl=((i*7919+Math.floor(t/Math.max(1,P.C/40))*31)%11)/11;col=i/ns<waitF?'#f7e463':fl>0.12?'#5ee0a0':'#2f8f66'}
      else if(s.ph==='hot')col=i===0?'#ff9f5a':'#1e2a5c';
      else if(s.ph==='fail'||s.ph==='abort')col='#e8452c';
      else if(s.ph==='boot')col='#2a3874';
      q.fillStyle=col;q.fillRect((i%sc)*sw+1,Math.floor(i/sc)*sh+1,Math.max(1,sw-2),Math.max(1,sh-2))}
    if(R.cores>ns){q.fillStyle='#a9b2d9';q.font='12px sans-serif';q.fillText(`显示 ${ns} / ${R.cores} 核`,6,206)}
    // 文字
    const ev=$('pp-ev');ev.className='pp-ev';
    const doneP=Math.round(s.cm*nc);
    if(t===0&&!run){ev.textContent=`点「▶ 跑」：${R.resume?(R.progressive?'边算边写进线上特征表':'全部写进新版本表，校验完一次切过去'):R.nb>1?`分 ${R.nb} 批，一批提交一批`:'整个作业跑完才一起提交'}。${chaos?'故障演练已打开：跑到 60% 会挂一次。':''}`;return}
    if(s.ph==='boot'&&R.glc&&R.glc.sec&&t<R.glc.sec)ev.textContent=`等 Glacier ${R.glc.tier==='bulk'?'Bulk':'Standard'} 恢复 ${Math.round(R.glc.tb)} TB（${fmt(R.glc.objs)} 个对象，最长 ${R.glc.tier==='bulk'?48:12} 小时）：已经过了 ${dur(t)}。这段时间还没开机器，只付恢复费`;
    else if(s.ph==='boot')ev.textContent=R.c.type==='py'?'单机脚本开跑。':`申请 ${R.nodes} 台机器、拉起 executor（约 ${dur(R.startup)}）${R.pre-(R.glc?R.glc.sec:0)>30?`；driver 列出 ${fmt(R.files)} 个文件（约 ${dur(R.pre)}）`:''}`;
    else if(s.ph==='run')ev.textContent=`${R.nb>1?`第 ${Math.min(R.nb,Math.floor(s.p*R.nb)+1)}/${R.nb} 批 · `:''}已读 ${size(s.p*R.srcs.reduce((a,x)=>a+x.mb,0))} · 已提交 ${R.parts>1?doneP+'/'+nc+' 个分区':doneP+'%'}${s.re?' · 重跑中':''}${waitF>0.1?` · ${Math.round(waitF*100)}% 的核在等 ES`:''}`;
    else if(s.ph==='hot')ev.textContent=`别的 task 都跑完了，只剩 ${R.hotLabel||'最大分区'} 那一个 task（${size(R.hotMB)}），所有核陪它干等 ${dur(R.t.tail)}`;
    else if(s.ph==='fail'){ev.className='pp-ev bad';const who=R.c.spot&&!chaos?'spot 机器被收回了':'一台机器挂了';ev.textContent=R.resume?`${who}：Dataflow 把失败的 bundle 自动重试到别的 worker 上，已经做完的不用重做，约多 ${dur(K.dfRetry)}${R.idem?'（按客户 + 日期 upsert，重试不会重复）':''}`:R.nb>1?`${who}：已提交的 ${Math.round(R.commF*R.nb)} 批不动，只重跑当前这一批${R.idem?'（覆盖写，不会重复）':'（追加写：重跑的会写两遍）'}`:`${who}：没分批，前面 60% 白算了，从头再来${R.progressive&&!R.idem?'；已经流式写进去的那部分会再写一遍':''}`}
    else if(s.ph==='abort'){ev.className='pp-ev bad';ev.textContent=(R.oom||R.fail).t}
    else if(s.ph==='repl')ev.textContent='导入完成，把副本数改回 1、打开 refresh，等副本复制完才切别名';
    else{const ok=T<=sla&&!R.cor.length;ev.className='pp-ev '+(ok?'ok':'bad');ev.textContent=`跑完：${dur(T)}${T>sla?`，超过 SLA ${lvl.sla} 小时`:''} · 花了 ${money(spent)}${R.cor.length?' · '+R.cor[0].t:s.dup>0?' · 有一段写了两遍':''}`}}
  function frameServe(P,f){const Q=P.RR;const c=Q.c;const sp=[];const gw=K.gw;
    sp.push({r:0,a:0,l:gw,col:'#8d97c7',n:'网关'});
    sp.push({r:1,a:gw,l:Q.cust,col:'#a3e635',n:'客户特征'});
    const i0=c.par?gw:gw+Q.cust;
    if(c.item==='seq'){for(let i=0;i<Q.cand;i++)sp.push({r:2,a:i0+i*Q.rm,l:i===Q.cand-1?Q.r95:Q.rm*0.9,col:'#7dd3fc',n:'候选 '+(i+1)})}
    else sp.push({r:2,a:i0,l:Math.max(0.6,Q.item),col:'#7dd3fc',n:c.item==='multi'?'批量读 20 个':'进程内缓存'});
    const m0=gw+Q.fetch;sp.push({r:3,a:m0,l:Q.model-K.modelCPU,col:'#f7b955',n:'排队'});sp.push({r:4,a:m0+Q.model-K.modelCPU,l:K.modelCPU,col:'#c4a5ff',n:'打分'});
    const tot=isFinite(Q.p95)?Q.p95:1000;const now=f*tot;
    $('pp-bar').style.width=(f*100)+'%';$('pp-bar').className=now>lvl.p95Ms?'bad':'';$('pp-clock').textContent=`${Math.round(now)} ms / 目标 ${lvl.p95Ms} ms`;
    const dpr=window.devicePixelRatio||1;const c1=$('pp-c1');const W=c1.clientWidth||600,H=230;c1.width=W*dpr;c1.height=H*dpr;const g=c1.getContext('2d');g.scale(dpr,dpr);
    const L=92,xmax=Math.max(300,tot*1.05,lvl.p95Ms*1.25);const X=v=>L+v/xmax*(W-L-10);const rows=['网关','读客户特征','读候选特征','模型排队','模型打分'];
    g.font='12px sans-serif';for(let r=0;r<5;r++){g.fillStyle='#a9b2d9';g.fillText(rows[r],6,26+r*38+14);g.fillStyle='#16204a';g.fillRect(L,24+r*38,W-L-10,22)}
    for(let v=0;v<=xmax;v+=50){g.fillStyle='#8d97c7';g.fillText(v+'',X(v)-6,H-4);g.fillStyle='#1e2a5c';g.fillRect(X(v),20,1,H-36)}
    for(const x of sp){if(x.a>=now)continue;const w=Math.min(x.l,now-x.a);g.fillStyle=x.col;g.fillRect(X(x.a),26+x.r*38,Math.max(1.5,X(x.a+w)-X(x.a)),18)}
    g.fillStyle='#f7e463';g.fillRect(X(lvl.p95Ms),16,2,H-30);g.fillStyle='#ffffff';g.fillRect(X(now),16,1.5,H-30);
    const ev=$('pp-ev');ev.className='pp-ev';
    if(f===0&&!run){ev.textContent='点「▶ 跑」看一个慢请求（p95）的时间都花在哪。';return}
    if(f<1){ev.textContent=now<gw?'请求进网关…':now<m0?(c.item==='seq'?`在一个一个读候选特征（N+1）：每次往返约 ${Q.rm.toFixed(1)} ms`:'在读特征…'):'模型在排队 / 打分…';return}
    const ok=isFinite(Q.p95)&&Q.p95<=lvl.p95Ms;ev.className='pp-ev '+(ok?'ok':'bad');
    ev.textContent=`这个 p95 请求：网关 ${gw} + 读特征 ${Math.round(Q.fetch)} + 模型 ${Math.round(Q.model)}（排队 ${Math.round(Q.model-K.modelCPU)}）= ${isFinite(Q.p95)?Math.round(Q.p95)+' ms':'超时'}${ok?'，在目标内':'，超过 '+lvl.p95Ms+' ms'}`}
  function frameFeat(P,t){
    t=Math.max(0,Math.min(t,86399));const i=Math.min(P.pts.length-1,Math.floor(t/60));const cur=P.pts[i];
    $('pp-bar').style.width=(t/86400*100)+'%';$('pp-bar').className=cur.fr>R.req||cur.p95>lvl.p95Ms?'bad':'';
    const hh=Math.floor(t/3600),mm=Math.floor(t%3600/60);$('pp-clock').textContent=`${String(hh).padStart(2,'0')}:${String(mm).padStart(2,'0')} · 进来 ${fmt(cur.inR)} 条/秒 · 上限 ${fmt(cur.c)}`;
    const dpr=window.devicePixelRatio||1;const H=200;
    const c1=$('pp-c1');const W=c1.clientWidth||600;c1.width=W*dpr;c1.height=H*dpr;const g=c1.getContext('2d');g.scale(dpr,dpr);
    const ymax=Math.max(R.peakEv,Math.min(R.cap,R.peakEv*2))*1.15;const X=s=>s/86400*W,Y=v=>H-14-Math.min(v,ymax)/ymax*(H-24);
    const grid=(q,w)=>{q.strokeStyle='#1e2a5c';q.lineWidth=1;for(let h=0;h<=24;h+=6){const x=h*3600/86400*w;q.beginPath();q.moveTo(x,0);q.lineTo(x,H);q.stroke();q.fillStyle='#8d97c7';q.font='11px sans-serif';q.fillText(h+':00',x+3,H-2)}};
    grid(g,W);const maxLag=Math.max(1,...P.pts.map(p=>p.lag));
    g.fillStyle='#e8452c55';for(const p of P.pts){if(p.t>t)break;if(p.lag>0){const hgt=Math.min(1,p.lag/maxLag)*(H-24);g.fillRect(X(p.t),H-14-hgt,Math.max(1,W/1440),hgt)}}
    const line=(q,Xf,Yf,key,col,dash)=>{q.strokeStyle=col;q.lineWidth=2;q.setLineDash(dash||[]);q.beginPath();let first=true;for(const p of P.pts){if(p.t>t)break;const y=Yf(p[key]);first?q.moveTo(Xf(p.t),y):q.lineTo(Xf(p.t),y);first=false}q.stroke();q.setLineDash([])};
    line(g,X,Y,'c','#5ee0a0',[6,4]);line(g,X,Y,'inR','#7dd3fc');g.fillStyle='#f7e463';g.fillRect(X(t),0,2,H);
    const c2=$('pp-c2');const W2=c2.clientWidth||400;c2.width=W2*dpr;c2.height=H*dpr;const q=c2.getContext('2d');q.scale(dpr,dpr);grid(q,W2);
    const X2=s=>s/86400*W2;const top=Math.max(300,lvl.p95Ms*1.6);const Y2=v=>H-14-Math.min(v,top)/top*(H-24);
    q.strokeStyle='#f7e463';q.setLineDash([3,4]);q.lineWidth=1;for(const v of [R.req,lvl.p95Ms]){q.beginPath();q.moveTo(0,Y2(v));q.lineTo(W2,Y2(v));q.stroke()}q.setLineDash([]);
    q.fillStyle='#f7e463';q.font='11px sans-serif';q.fillText(R.req+' 秒',4,Y2(R.req)-3);q.fillText(lvl.p95Ms+' ms',W2-48,Y2(lvl.p95Ms)-3);
    line(q,X2,Y2,'fr','#a3e635');line(q,X2,Y2,'p95','#c4a5ff');
    const ev=$('pp-ev');ev.className='pp-ev';
    if(t===0&&!run){ev.textContent='点「▶ 跑」。';return}
    if(t>=86399){const wf=Math.max(...P.pts.map(p=>p.fr)),wp=Math.max(...P.pts.map(p=>p.p95));const ok=wf<=R.req&&wp<=lvl.p95Ms&&!R.cor.length;ev.className='pp-ev '+(ok?'ok':'bad');
      ev.textContent=`跑完：最差新鲜度 ${wf>86400?'追不上':dur(wf)}${chaos&&isFinite(R.fresh)&&wf>R.fresh+5?'（10:05 挂机那几分钟）':''} · 最差推理 p95 ${Math.round(wp)} ms${R.cor.length?' · '+R.cor[0].t.split('：')[0]:''}`;return}
    if(chaos&&t>=10*3600+300&&t<10*3600+300+R.recover){ev.className='pp-ev bad';ev.textContent=`10:05 群发高峰挂了一台 worker：Dataflow 换机器、从上次保存的状态接着处理，${dur(R.recover)} 内积压 ${fmt(R.peakEv*R.recover)} 条${R.c.dedup?'':'；恢复时重放的那段没去重，会重复计数'}`;return}
    ev.className='pp-ev'+(cur.fr>R.req||cur.p95>lvl.p95Ms?' bad':'');
    ev.textContent=`特征新鲜度 ${cur.fr>86400?'追不上':dur(cur.fr)}${cur.lag>0?` · 积压 ${fmt(cur.lag)} 条`:''} · 推理 p95 ${Math.round(cur.p95)} ms${hh===10?' · 10 点群发邮件，事件 ×5':''}${R.hotOver&&hh>=8?' · 最大客户的特征越来越旧（单 key 串行处理不过来）':''}${R.auto&&run?` · 现在 ${Math.max(1,Math.round(cur.c/R.perW))} 台`:''}`;if(R.hotOver&&hh>=8)ev.className='pp-ev bad'}
  function frameStream(P,t){
    t=Math.max(0,Math.min(t,86399));const i=Math.min(P.pts.length-1,Math.floor(t/60));const cur=P.pts[i];
    $('pp-bar').style.width=(t/86400*100)+'%';$('pp-bar').className=cur.lag>0&&cur.fr>lvl.freshMin?'bad':'';
    const hh=Math.floor(t/3600),mm=Math.floor(t%3600/60);$('pp-clock').textContent=`${String(hh).padStart(2,'0')}:${String(mm).padStart(2,'0')} · 进来 ${fmt(cur.inR)} MB/s · 上限 ${fmt(cur.c)} MB/s`;
    const dpr=window.devicePixelRatio||1;
    const c1=$('pp-c1');const W=c1.clientWidth||600,H=200;c1.width=W*dpr;c1.height=H*dpr;const g=c1.getContext('2d');g.scale(dpr,dpr);
    const ymax=Math.max(R.peak,R.cap,R.out?R.out.bcap:0)*1.2;const X=s=>s/86400*W,Y=v=>H-14-v/ymax*(H-24);
    g.strokeStyle='#1e2a5c';g.lineWidth=1;for(let h=0;h<=24;h+=6){g.beginPath();g.moveTo(X(h*3600),0);g.lineTo(X(h*3600),H);g.stroke();g.fillStyle='#8d97c7';g.font='11px sans-serif';g.fillText(h+':00',X(h*3600)+3,H-2)}
    const maxLag=Math.max(1,...P.pts.map(p=>p.lag));
    g.fillStyle='#e8452c55';for(const p of P.pts){if(p.t>t)break;if(p.lag>0){const hgt=Math.min(1,p.lag/maxLag)*(H-24);g.fillRect(X(p.t),H-14-hgt,Math.max(1,W/1440),hgt)}}
    const line=(key,col,dash)=>{g.strokeStyle=col;g.lineWidth=2;g.setLineDash(dash||[]);g.beginPath();let first=true;for(const p of P.pts){if(p.t>t)break;const y=Y(p[key]);first?g.moveTo(X(p.t),y):g.lineTo(X(p.t),y);first=false}g.stroke();g.setLineDash([])};
    line('c','#5ee0a0',[6,4]);line('inR','#7dd3fc');
    g.fillStyle='#f7e463';g.fillRect(X(t),0,2,H);
    // 文件
    const c2=$('pp-c2');const W2=c2.clientWidth||400;c2.width=W2*dpr;c2.height=H*dpr;const q=c2.getContext('2d');q.scale(dpr,dpr);
    const secInHour=t%3600;const commits=R.ck?Math.floor(secInHour/R.ck):0;let nf=commits*R.fpc;const avgMB=R.fileMB;
    const compacted=R.k.compact&&hh>0;
    q.fillStyle='#a9b2d9';q.font='12px sans-serif';
    q.fillText(`${hh}:00 这个小时分区：${fmt(nf)} 个文件，平均 ${avgMB.toFixed(1)} MB`,6,14);
    const show=Math.min(nf,600);let x=6,y=24;const scale=Math.min(1.4,Math.max(0.12,avgMB/40));const w=Math.max(2,8*scale);
    q.fillStyle=avgMB<64?'#f7b955':'#4fc1c6';
    for(let k=0;k<show;k++){q.fillRect(x,y,w,9);x+=w+2;if(x>W2-10){x=6;y+=12;if(y>H/2+10)break}}
    if(compacted){const prevMB=R.base*curveAt(hh-1)*3600;const big=Math.ceil(prevMB/512);q.fillStyle='#a9b2d9';q.fillText(`${hh-1}:00 分区已合并：${fmt(R.fpc*(R.ck?3600/R.ck:0))} 个 → ${fmt(big)} 个 512 MB`,6,H/2+40);
      q.fillStyle='#5ee0a0';let bx=6;for(let k=0;k<Math.min(big,40);k++){q.fillRect(bx,H/2+48,14,22);bx+=17;if(bx>W2-20)break}}
    const ev=$('pp-ev');ev.className='pp-ev';
    if(t===0&&!run){ev.textContent='点「▶ 跑」。';return}
    if(R.out){const O=lvl.outage;const lostNow=cur.lost;
      if(t>=86399){const ok=!R.out.lostH&&P.caught>0&&P.caught-P.oE<=O.catchMin*60&&!R.cor.length;ev.className='pp-ev '+(ok?'ok':'bad');ev.textContent=`跑完：10:00 挂了 ${O.hours} 小时，积压 ${size(R.out.backlog)}${lostNow>0?`，其中 ${size(lostNow)} 在恢复前就被 Kafka 删了（永远丢了）`:''}；${P.caught>0?`恢复后 ${dur(P.caught-P.oE)} 追平`:'到半夜还没追平'}（要求 ${O.catchMin} 分钟）`;return}
      if(t>=P.oS&&t<P.oE){ev.className='pp-ev bad';ev.textContent=`10:00 Flink 挂了（${O.hours} 小时才修好）：消息照样进 Kafka，积压 ${size(cur.lag)}${lostNow>0?` · Kafka 只留 ${R.out.keepH} 小时，最早的 ${size(lostNow)} 已经被删了`:''}`;return}
      if(t>=P.oE&&(P.caught<0||t<P.caught)){ev.className='pp-ev'+(t-P.oE>O.catchMin*60?' bad':'');ev.textContent=`${10+O.hours}:00 修好：${R.out.bn>R.c.n?`临时扩到 ${R.out.bn} 台、`:''}${R.out.bpar} 个并行${R.out.bpar<R.out.bcores?`（被 ${R.P} 个分区卡住）`:''} × ${K.streamCore} = ${fmt(R.out.bcap)} MB/s 追积压，还剩 ${size(cur.lag)}，已经追了 ${dur(t-P.oE)}`;return}}
    if(t>=86399){const worst=Math.max(...P.pts.map(p=>p.fr));const ok=worst<=lvl.freshMin&&!R.cor.length;ev.className='pp-ev '+(ok?'ok':'bad');ev.textContent=`跑完：最差新鲜度 ${isFinite(worst)?(worst>=90?dur(worst*60):worst.toFixed(1)+' 分钟'):'无限（从来不提交）'}${R.cor.length?' · '+R.cor[0].t:''} · 一天写了 ${fmt(R.filesHour*24)} 个文件${R.k.compact?'（每小时合并）':''}`;return}
    if(chaos&&t>=20.5*3600&&t<20.5*3600+R.recover){ev.className='pp-ev bad';ev.textContent=`20:30 一台 TaskManager 挂了：作业从上一个 checkpoint 恢复，${dur(R.recover)} 内不消费，积压 ${size(R.peak*R.recover)}`;return}
    ev.className='pp-ev'+(cur.fr>lvl.freshMin?' bad':'');
    ev.textContent=!R.ck?'checkpoint 关着：一直在读，但从来不提交，湖里查不到任何数据':`延迟 ${isFinite(cur.fr)?cur.fr.toFixed(1)+' 分钟':'∞'}${cur.lag>0?` · 积压 ${size(cur.lag)}`:''} · 每 ${ckName(R.ck)}提交一次，每次 ${fmt(R.fpc)} 个文件`}
  /* 点「▶ 跑」直接到终点：图是整段跑完的样子，下面一句话说好坏 */
  function startRun(){if(!R.ok){runPanel();$('pp-run').scrollIntoView({behavior:'smooth',block:'nearest'});return}
    const P=mkPlan();run=null;last=P;top();runPanel();frame(P,P.T);
    const ev=$('pp-ev');if(ev){const ok=ev.classList.contains('bad')?false:ev.classList.contains('ok')?true:'SAB'.includes(R.letter);
      ev.classList.add(ok?'ok':'bad');const b=document.createElement('b');b.textContent=(ok?'✓ 扛住了':'✗ 没扛住')+`（评级 ${R.letter}）　`;ev.prepend(b);ev.scrollIntoView({behavior:'smooth',block:'nearest'})}}
  function stopRun(){if(!run)return;const P=run.P;run=null;last=P;top();frame(P,P.T)}
  function anim(ts){
    if(!el.isConnected){cancelAnimationFrame(raf);return}
    const now=ts/1000;const dt=Math.min(0.05,now-(anim.last||now));anim.last=now;
    for(let i=0;i<parts.length;i++){const p=parts[i];p.t=(p.t+dt*p.v*(run?2.2:1))%1;const q=bez(p.g,p.t);const c=svg.querySelector('#ppp'+i);if(c){c.setAttribute('cx',q.x);c.setAttribute('cy',q.y)}}
    if(run){const f=Math.max(0,Math.min(1,(ts-run.t0)/run.dur));frame(run.P,f*run.P.T);if(f>=1){last=run.P;run=null;top();frame(last,last.T)}}
    raf=requestAnimationFrame(anim)}
  /* 评级面板 */
  function rate(quiet){const box=$('bd-rate');box.hidden=false;box.className='bd-rate L'+R.letter;
    const bars=SERVE?[['推理延迟',R.pt.lat,40],['特征新鲜',R.pt.cor,20],['余量',R.pt.room,20],['成本',R.pt.cost,20]]:FEAT?[['吞吐',R.pt.thr,30],['新鲜度',R.pt.fresh,20],['推理延迟',R.pt.serve,20],['特征正确',R.pt.cor,15],['成本',R.pt.cost,15]]:STREAM?[['吞吐',R.pt.thr,35],['新鲜度',R.pt.fresh,20],['文件',R.pt.files,15],['不丢不重',R.pt.eo,15],['成本',R.pt.cost,15]]:[['用时',R.pt.time,35],['成本',R.pt.cost,20],['结果对不对',R.pt.cor,25],['容错',R.pt.res,20]];
    box.innerHTML=`<div class="hd"><span class="L">${R.letter}</span><div><h3>${LNAME[R.letter]} · ${R.score}/100</h3><p class="hint" style="margin:4px 0 0">${!R.ok?'管道还没接通':SERVE?`推理 p95 ${isFinite(R.p95)?Math.round(R.p95)+' ms':'超时'}（目标 ${lvl.p95Ms}）· pod 负载 ${Math.round(R.um*100)}% · 在线库 ${Math.round(R.u*100)}% · 每月 ${money(R.cost)}`:FEAT?`高峰负载 ${isFinite(R.util)?Math.round(R.util*100)+'%':'∞'} · 新鲜度 ${isFinite(R.fresh)?dur(R.fresh):'∞'} · 推理 p95 ${Math.round(R.p95)} ms · 每月 ${money(R.cost)}`:STREAM?`高峰负载 ${Math.round(R.util*100)}% · 新鲜度 ${isFinite(R.fresh)?R.fresh.toFixed(1)+' 分钟':'∞'} · 每月 ${money(R.cost)}`:R.dead?'作业跑不完':`${dur(R.Hrun)}（挂一次 ${dur(R.Hf)}）· SLA ${lvl.sla} 小时 · ${money(R.cost)} / 预算 ${money(R.bud)}`}</p></div><button class="ghost" data-closerate="1" style="margin-left:auto">收起</button></div>
     <div class="pp-bars">${bars.map(([n,v,mx])=>`<div><span>${n}</span><s><i style="width:${v/mx*100}%;background:${v>=mx?'var(--ok)':v>0?'var(--warn)':'var(--red)'}"></i></s><span>${v}/${mx}</span></div>`).join('')}</div>
     <h4 style="margin:12px 0 4px">按优先级的问题和修法</h4>${R.issues.length?`<ol class="pp-iss">${R.issues.map(x=>{const sn=new Set();return `<li class="${x.sev}"><b>${GL(x.t,sn)}</b><span>→ ${GL(x.fix,sn)}</span></li>`}).join('')}</ol>`:'<p>没什么要修的了。打开「故障」演练再跑一遍，然后写理由交卷。</p>'}
     <p class="hint" style="margin-top:10px">卡住了可以点「看标准答案」，看完再自己搭一遍。</p>`;
    if(!quiet)box.scrollIntoView({behavior:'smooth',block:'nearest'})}
  /* 标准答案 */
  function ans(quiet){const box=$('pp-ans');box.hidden=false;const A=lvl.answer;const aSeen=new Set();const RA=evaluate(lvl,A,{noIssues:true});
    const row=(name,mineV,ansV,good)=>`<tr><td>${name}</td><td class="${good===false?'cr':good?'cg':''}">${mineV}</td><td>${ansV}</td></tr>`;
    let rows='';
    if(SERVE)rows=row('推理 p95',R.ok&&isFinite(R.p95)?Math.round(R.p95)+' ms':'—',Math.round(RA.p95)+' ms',R.ok&&R.p95<=lvl.p95Ms)+row('读特征',R.ok?Math.round(R.fetch)+' ms':'—',Math.round(RA.fetch)+' ms')+row('模型（含排队）',R.ok?Math.round(R.model)+' ms':'—',Math.round(RA.model)+' ms')+row('在线库负载',R.ok?Math.round(R.u*100)+'%':'—',Math.round(RA.u*100)+'%',R.ok&&R.u<=0.7)+row('特征新鲜度',R.ok?R.fresh+' 秒':'—',RA.fresh+' 秒',R.ok&&!R.cor.length)+row('每月成本',money(R.cost),money(RA.cost),R.cost<=lvl.budget)+row('评级',R.letter,RA.letter);
    else if(FEAT)rows=row('高峰负载',R.ok&&isFinite(R.util)?Math.round(R.util*100)+'%':'—',Math.round(RA.util*100)+'%',R.ok&&R.util<=0.8)+row('特征新鲜度',R.ok&&isFinite(R.fresh)?dur(R.fresh):'∞',dur(RA.fresh),R.ok&&R.fresh<=R.req)+row('推理 p95',R.ok?Math.round(R.p95)+' ms':'—',Math.round(RA.p95)+' ms',R.ok&&R.p95<=lvl.p95Ms)+row('去重 / 线上线下一致',R.ok?(R.cor.length?'有问题':'是'):'—','是',R.ok&&!R.cor.length)+row('每月成本',money(R.cost),money(RA.cost),R.cost<=lvl.budget)+row('评级',R.letter,RA.letter);
    else if(STREAM)rows=row('高峰负载',R.ok?Math.round(R.util*100)+'%':'—',Math.round(RA.util*100)+'%',R.ok&&R.util<=0.8)+row('新鲜度',R.ok&&isFinite(R.fresh)?R.fresh.toFixed(1)+' 分钟':'∞',RA.fresh.toFixed(1)+' 分钟',R.ok&&R.fresh<=lvl.freshMin)+row('每小时文件 / 平均大小',R.ok?`${fmt(R.filesHour)} / ${R.fileMB.toFixed(1)} MB${R.k.compact?' → 合并':''}`:'—',`${fmt(RA.filesHour)} / ${RA.fileMB.toFixed(1)} MB${RA.k.compact?' → 合并':''}`,R.ok&&(R.fileMB>=64||R.k.compact))+(RA.dd?row('漏过的重复',R.ok&&R.dd?(R.dd.dupLeft*100).toFixed(2)+'%':'—',(RA.dd.dupLeft*100).toFixed(2)+'%',R.ok&&R.dd&&R.dd.dupLeft<lvl.dedup.max)+row('去重状态',R.ok&&R.dd?(R.dd.sb==='none'?'没有':(R.dd.ttl?size(R.dd.stGB*1000):'一直涨')+(R.dd.sb==='rocks'?' · RocksDB':' · 堆内')):'—',size(RA.dd.stGB*1000)+' · RocksDB',R.ok&&!R.cor.length):'')+(RA.out?row('挂 '+lvl.outage.hours+' 小时后',R.ok&&R.out?(R.out.lostH?'丢 '+R.out.lostH+' 小时':(isFinite(R.out.catchSec)?dur(R.out.catchSec):'追不上')+' 追平'):'—',dur(RA.out.catchSec)+' 追平',R.ok&&R.out&&!R.out.lostH&&R.out.catchSec<=lvl.outage.catchMin*60):'')+row('每月成本',money(R.cost),money(RA.cost),R.cost<=lvl.budget)+row('评级',R.letter,RA.letter);
    else rows=row('用时',R.ok&&!R.dead?dur(R.Hrun):'跑不完',dur(RA.Hrun),R.ok&&!R.dead&&R.Hrun<=R.sla)+row('挂一次',R.ok&&!R.dead?dur(R.Hf):'—',dur(RA.Hf),R.ok&&!R.dead&&R.Hf<=R.sla)+row('成本',money(R.cost),money(RA.cost),R.cost<=R.bud)+(RA.mem.beam?'':row('内存',R.ok?(R.mem.need>R.mem.cap?'爆了':Math.round(R.mem.need/R.mem.cap*100)+'%'):'—',Math.round(RA.mem.need/RA.mem.cap*100)+'%',R.ok&&R.mem.need<=R.mem.cap))+(RA.fsw?row('回填时推理 p95',R.ok&&R.fsw?Math.round(R.fsw.p95)+' ms':'—',Math.round(RA.fsw.p95)+' ms',R.ok&&R.fsw&&R.fsw.p95<=150):'')+row('重跑会不会出错',R.ok?(R.cor.length?'会':'不会'):'—','不会',R.ok&&!R.cor.length)+row('评级',R.letter,RA.letter);
    box.innerHTML=`<div class="hd"><span class="L">${RA.letter}</span><div><h3>标准答案</h3><p class="hint" style="margin:4px 0 0">${esc(A.sum)}</p></div><button class="ghost" data-closeans="1" style="margin-left:auto">收起</button></div>
     <h4>一步步算</h4><ol>${A.steps.map(s=>`<li>${GL(s,aSeen)}</li>`).join('')}</ol>
     <h4>你的 vs 标准</h4><table class="pp-cmp"><tr><th></th><th>你的</th><th>标准</th></tr>${rows}</table>
     <h4>面试时一定要说到</h4><ul>${lvl.rubric.must.map(m=>`<li>${GL(m,aSeen)}</li>`).join('')}</ul>
     <h4>常见坑</h4><ul>${lvl.rubric.traps.map(m=>`<li>${GL(m,aSeen)}</li>`).join('')}</ul>
     ${A.en?`<h4>面试英文答法</h4>${A.en.map(x=>`<blockquote class="pp-en"><b>${esc(x.q)}</b><br>${esc(x.a)}</blockquote>`).join('')}`:''}
     ${lvl.labels?`<h4>哪些是估算、哪些是确认过的</h4><div class="pp-lab">${lvl.labels.map(x=>`<p><span class="${x.k==='est'?'tag-e':'tag-c'}">${x.k==='est'?'估算':'简历已确认'}</span> ${esc(x.t)}</p>`).join('')}</div>`:''}
     <div class="acts"><button class="go" data-loadans="1">摆到画布上，跑一遍</button>${mine?'<button class="ghost" data-restore="1">换回我的设计</button>':''}</div>`;
    if(!quiet)box.scrollIntoView({behavior:'smooth',block:'nearest'})}
  /* 交互 */
  const freeSpot=t=>{const role=PC[t].role;const x0=role==='src'?40:role==='cmp'?330:620;for(let y=80;y<560;y+=100)if(!S.nodes.some(n=>Math.abs(n.x-x0)<NW&&Math.abs(n.y-y)<NH+20))return {x:x0,y};return {x:x0+60,y:250}};
  function addNode(t,p){if(!allowed(t))return;const id=t+(++S.seq);const q=p||freeSpot(t);const n={id,type:t,x:Math.round(q.x),y:Math.round(q.y),...clone(PC[t].def)};
    if(PC[t].role==='src')n.ds=(lvl.srcDs||{})[t]||Object.keys(lvl.ds)[0];
    S.nodes.push(n);sel=id;selEdge=null;tab='comp';draw();commit();pane(true)}
  function addEdge(a,b){const A=nodeById(a),Bn=nodeById(b);if(!A||!Bn||a===b)return false;const ra=PC[A.type].role,rb=PC[Bn.type].role;
    const ok=(ra==='src'&&rb==='cmp')||(ra==='cmp'&&rb==='snk');if(!ok){flash(ra==='src'&&rb==='snk'?'数据源不能直接写到目标，中间要有计算（Spark / Python / Flink）':'只能这样连：数据源 → 计算 → 写入目标');return false}
    if(S.edges.some(x=>x[0]===a&&x[1]===b))return false;S.edges.push([a,b]);return true}
  let flashT=0;function flash(t){const r=$('bd-run');r.textContent=t;clearTimeout(flashT);flashT=setTimeout(()=>{r.textContent=''},2600)}
  const startPal=e=>{const b=e.target.closest('button[data-add]');if(!b)return;e.preventDefault();const t=b.dataset.add;drag={kind:'pal',t,sx:e.clientX,sy:e.clientY,moved:false};
    const s=PC[t];const gh=document.createElement('div');gh.textContent=s.label;gh.style.cssText=`position:fixed;left:${e.clientX}px;top:${e.clientY}px;pointer-events:none;z-index:99;background:#111a40;color:#eef1ff;border:2px solid ${s.c};border-radius:12px;padding:10px 14px;font-size:14px;transform:translate(-50%,-50%);opacity:.92`;document.body.appendChild(gh);drag.ghost=gh};
  $('bd-strip').addEventListener('pointerdown',startPal);
  const onMove=e=>{if(!drag||drag.kind!=='pal')return;if(Math.hypot(e.clientX-drag.sx,e.clientY-drag.sy)>6)drag.moved=true;drag.ghost.style.left=e.clientX+'px';drag.ghost.style.top=e.clientY+'px'};
  const onUp=e=>{if(!drag||drag.kind!=='pal')return;const d=drag;drag=null;d.ghost.remove();if(!el.isConnected){removeEventListener('pointermove',onMove);removeEventListener('pointerup',onUp);return}
    const r=svg.getBoundingClientRect();const inside=e.clientX>=r.left&&e.clientX<=r.right&&e.clientY>=r.top&&e.clientY<=r.bottom;
    if(!d.moved)addNode(d.t);else if(inside){const p=pt(e);addNode(d.t,{x:p.x-NW/2,y:p.y-NH/2})}};
  addEventListener('pointermove',onMove);addEventListener('pointerup',onUp);
  svg.addEventListener('pointerdown',e=>{
    const port=e.target.closest('[data-port]');const g=e.target.closest('[data-node]');const ed=e.target.closest('[data-edge]');
    if(connect&&g){e.preventDefault();const id=g.dataset.node;if(!cfrom){if(PC[nodeById(id).type].role==='snk')return;cfrom=id;draw()}else{if(addEdge(cfrom,id))commit();cfrom=null;draw()}return}
    if(port){e.preventDefault();svg.setPointerCapture(e.pointerId);drag={kind:'link',from:port.dataset.port};const p=pt(e);const tmp=document.createElementNS('http://www.w3.org/2000/svg','line');const A=nodeById(drag.from);tmp.setAttribute('x1',A.x+NW);tmp.setAttribute('y1',A.y+NH/2);tmp.setAttribute('x2',p.x);tmp.setAttribute('y2',p.y);tmp.setAttribute('class','bd-temp');svg.appendChild(tmp);drag.tmp=tmp;return}
    if(g){e.preventDefault();svg.setPointerCapture(e.pointerId);const n=nodeById(g.dataset.node);const p=pt(e);drag={kind:'move',id:n.id,ox:p.x-n.x,oy:p.y-n.y,moved:false,sx:p.x,sy:p.y};return}
    if(ed){selEdge=ed.dataset.edge;sel=null;tab='comp';draw();pane(true);return}
    if(e.pointerType==='mouse'){svg.setPointerCapture(e.pointerId);drag={kind:'pan',sx:e.clientX,sy:e.clientY,cx:view.cx,cy:view.cy,moved:false};return}
    sel=null;selEdge=null;draw()});
  svg.addEventListener('pointermove',e=>{if(!drag)return;
    if(drag.kind==='pan'){const r=svg.getBoundingClientRect();const k=(view.bw/view.z)/r.width;const dx=e.clientX-drag.sx,dy=e.clientY-drag.sy;if(Math.hypot(dx,dy)>4){drag.moved=true;svg.classList.add('panning')}if(!drag.moved)return;view.auto=false;view.cx=drag.cx-dx*k;view.cy=drag.cy-dy*k;setVB();return}
    const p=pt(e);if(drag.kind==='link'){drag.tmp.setAttribute('x2',p.x);drag.tmp.setAttribute('y2',p.y)}
    else if(drag.kind==='move'){if(Math.hypot(p.x-drag.sx,p.y-drag.sy)>4)drag.moved=true;if(!drag.moved)return;const n=nodeById(drag.id);n.x=Math.round(p.x-drag.ox);n.y=Math.round(p.y-drag.oy);draw()}});
  svg.addEventListener('pointerup',e=>{if(!drag)return;const d=drag;drag=null;svg.classList.remove('panning');
    if(d.kind==='pan'){if(!d.moved){sel=null;selEdge=null;draw();pane(true)}return}
    if(d.kind==='link'){d.tmp.remove();const p=pt(e);const tgt=S.nodes.find(n=>p.x>=n.x&&p.x<=n.x+NW&&p.y>=n.y&&p.y<=n.y+NH);if(tgt&&addEdge(d.from,tgt.id))commit();draw();return}
    if(d.kind==='move'){if(!d.moved){sel=d.id;selEdge=null;tab='comp'}draw();pane(true);if(d.moved)commit()}});
  svg.addEventListener('wheel',e=>{if(!e.ctrlKey&&!e.metaKey)return;e.preventDefault();zoom(e.deltaY<0?1.12:1/1.12,pt(e))},{passive:false});
  el.addEventListener('keydown',e=>{const tg=e.target.tagName;const typing=tg==='TEXTAREA'||tg==='INPUT';
    const g=e.target.closest&&e.target.closest('[data-node]');if(g&&(e.key==='Enter'||e.key===' ')){e.preventDefault();sel=g.dataset.node;selEdge=null;tab='comp';draw();pane(true)}
    if(e.key==='Escape'&&connect){connect=false;cfrom=null;draw()}
    if(typing)return;
    if(e.key==='f'||e.key==='F'){view.auto=true;view.init=false;setVB()}
    if((e.metaKey||e.ctrlKey)&&e.key.toLowerCase()==='z'){e.preventDefault();e.shiftKey?redo():undo();return}
    if(e.key==='Delete'||e.key==='Backspace'){if(selEdge)delEdge();else if(sel&&nodeById(sel))delNode()}});
  function undo(){if(hi<=0)return;hi--;S=JSON.parse(hist[hi]);sel=null;selEdge=null;draw();pane(true);persist()}
  function redo(){if(hi>=hist.length-1)return;hi++;S=JSON.parse(hist[hi]);sel=null;selEdge=null;draw();pane(true);persist()}
  function delEdge(){S.edges=S.edges.filter(x=>x[0]+'>'+x[1]!==selEdge);selEdge=null;draw();pane(true);commit()}
  function delNode(){const n=nodeById(sel);if(!n)return;if(PC[n.type].role==='src'&&!allowed(n.type))return;S.nodes=S.nodes.filter(q=>q.id!==sel);S.edges=S.edges.filter(x=>x[0]!==sel&&x[1]!==sel);sel=null;draw();pane(true);commit()}
  el.addEventListener('click',e=>{
    const t=e.target.closest('button');if(!t||!el.contains(t)||t.dataset.add)return;
    if(t.dataset.tab){tab=t.dataset.tab;return pane(true)}
    if(t.dataset.run){return run?stopRun():startRun()}
    if(t.dataset.undo)return undo();if(t.dataset.redo)return redo();
    if(t.dataset.zoom)return zoom(t.dataset.zoom==='in'?1.2:1/1.2);
    if(t.dataset.fit){view.auto=true;view.init=false;return setVB()}
    if(t.dataset.connect){connect=!connect;cfrom=null;return draw()}
    if(t.dataset.rate)return rate();
    if(t.dataset.closerate){$('bd-rate').hidden=true;return}
    if(t.dataset.ans)return ans();
    if(t.dataset.closeans){$('pp-ans').hidden=true;return}
    if(t.dataset.loadans){if(!mine)mine=clone(S);S=clone(lvl.answer);S.nodes=S.nodes.map(withDef);S.seq=200;sel=null;selEdge=null;view.auto=true;view.init=false;draw();commit();startRun();$('bd-cv').scrollIntoView({behavior:'smooth',block:'start'});return}
    if(t.dataset.restore){if(mine){S=mine;mine=null;sel=null;view.auto=true;view.init=false;draw();commit()}return}
    if(t.dataset.chaos){chaos=!chaos;last=null;pane(true);if(!run)runPanel();return}
    if(t.dataset.deledge)return delEdge();
    if(t.dataset.delnode)return delNode();
    const n=sel&&nodeById(sel);
    if(n&&t.dataset.set){n[t.dataset.set]=JSON.parse(t.dataset.v);draw();pane(true);return commit()}
    if(n&&t.dataset.tog){n[t.dataset.tog]=!withDef(n)[t.dataset.tog];draw();pane(true);return commit()}
    if(t.dataset.calc){calcSt[t.dataset.calc]=+t.dataset.cv;pane(true);return}
    if(n&&t.dataset.n){const v=t.dataset.n;const cur=withDef(n).n;const mx=n.type==='es'||n.type==='fs'?60:400;n.n=Math.max(1,Math.min(mx,v==='x2'?cur*2:v==='h'?Math.ceil(cur/2):cur+(+v)));draw();pane(true);return commit()}
    if(t.id==='bd-reset'){S=fresh();mine=null;sel=null;selEdge=null;view.auto=true;view.init=false;last=null;draw();pane(true);return commit()}
    if(t.id==='bd-submit')return submit();
  });
  function summary(){
    if(!R.ok)return '管道没接通：'+R.issues.map(x=>x.t).join('；');
    const desc=n=>{const x=withDef(n);const s=PC[n.type];
      if(n.type==='pq'&&(lvl.ds[n.ds]||{}).glacier)return `${(lvl.ds[n.ds]||{}).label}（${x.part?'只恢复要的 90 天':'恢复全部'}，${({none:'不恢复直接读',exp:'Expedited 恢复',std:'Standard 恢复',bulk:'Bulk 恢复'})[x.rtier]}，副本留 ${x.rdays} 天，${x.col?'列裁剪':'读全部列'}）`;
      if(n.type==='pq')return `${(lvl.ds[n.ds]||{}).label}（${x.col?'列裁剪':'读全部列'}、${(lvl.ds[n.ds]||{}).bucket?(x.bucket?'按 user_id 分桶':'不分桶')+'、':''}${x.part?'分区裁剪':'不裁分区'}${(lvl.ds[n.ds]||{}).files?(x.compact?'、定时合并小文件':'、小文件不处理'):''}）`;
      if(n.type==='pg')return `Postgres（${x.inc?'按 updated_at 增量':'全量'}，从${x.replica?'只读副本':'主库'}）`;
      if(n.type==='kafka')return lvl.mode==='batch'?`Kafka 回放（保留 ${(lvl.ds[n.ds]||{}).retDays} 天）`:`Kafka（${x.parts} 分区${lvl.outage?'，保留 '+retName(x.ret):''}${FEAT?'，key '+(x.key==='customer'?'customer_id':'随机'):''}）`;
      if(n.type==='req')return `推荐请求 ${fmt(lvl.serveQPS)} QPS`;
      if(n.type==='inf')return `推理服务 ${x.n} 个 pod，候选特征${({seq:'逐个读',multi:'批量读',cache:'进程内缓存'})[x.item]}，客户特征${x.cust==='ttl60'?'缓存 60 秒':'每次读'}${x.par?'，两种特征并行读':''}`;
      if(n.type==='fs'&&SERVE)return `在线特征库 ${x.n} 节点`;
      if(n.type==='beam')return FEAT?`Beam 流 ${lvl.autoscale?({off:'固定 ',auto:'自动扩缩容最多 ',sched:'自动扩缩容 + 9:50 提前扩容，最多 '})[x.auto]:''}${x.n}×${MACH[x.mach].label}${Object.values(lvl.ds)[0].hotShare?(x.hotfan?'，热点客户拆 16 个分片 key':'，热点客户不拆'):''}，窗口 ${trigName(x.trig)}，${x.dedup?'按 event_id 去重':'不去重'}，补账号信息：${({api:'每条调 API',cache:'本地缓存+API',side:'侧输入'})[x.enrich]}`:`Beam 批 ${x.n}×${MACH[x.mach].label}，${x.agg==='combine'?'Combine.perKey':'GroupByKey 再遍历'}${x.throttle?'，写库限速':''}`;
      if(n.type==='fs')return FEAT?`特征库 ${x.n} 节点（${x.offline?'在线+离线同时写':'只写在线'}）`:`特征库 ${x.n} 节点（${x.ver?'写新版本表再切'+(x.validate?'，切前校验':'，不校验'):'原地覆盖'}）`;
      if(n.type==='spark')return `${R.dim&&R.dim.d.pit?'特征拼法：'+({latest:'今天的最新快照',daily:'前一天的日快照',asof:'变更日志 point-in-time（as-of）'})[R.dim.d.pit]+'；':''}Spark ${x.n}×${MACH[x.mach].label}${x.spot?'（spot）':''}，UDF ${x.vec?'向量化':'逐行'}，join ${x.join}${x.skew!=='none'?'，倾斜 '+x.skew:''}，${x.batch?'每批 '+x.batch+' 天提交':'不分批'}${x.throttle?'，限制写入并发':''}${(lvl.work||{}).group?'，聚合 '+({list:'collect_list 全部',cap:'只留最近 1000 条',filter:'先过滤机器人'})[x.agg]:''}${(lvl.work||{}).win?'，窗口 '+(x.win==='part'?'partitionBy(user_id)':'只有 orderBy'):''}${(lvl.work||{}).mau?'，MAU '+({set:'collect_set',distinct:'重扫 30 天 COUNT(DISTINCT)',sum:'DAU 相加',hll:'HLL sketch 合并'})[x.mau]:''}${(lvl.work||{}).write?'，写之前 '+x.wmode:''}${R.files?'，driver '+x.drv+' GB':''}`;
      if(n.type==='py')return `单机 Python ${x.procs} 进程，UDF ${x.vec?'向量化':'逐行'}`;
      if(n.type==='flink'&&lvl.dedup)return `Flink ${x.n}×${MACH[x.mach].label}，checkpoint ${ckName(x.ckpt)}，去重：${({none:'不去重',heap:'堆内存',rocks:'RocksDB'})[x.sb]}${x.sb!=='none'?'，TTL '+ttlName(x.ttl)+(x.sb==='rocks'?(x.inc?'，增量 checkpoint':'，全量 checkpoint'):''):''}`;
      if(n.type==='flink'&&lvl.outage)return `Flink 平时 ${x.n} 台，checkpoint ${ckName(x.ckpt)}，恢复时临时扩到 ${Math.max(x.n,x.burst||0)} 台`;
      if(n.type==='flink')return `Flink ${x.n}×${MACH[x.mach].label}，checkpoint ${ckName(x.ckpt)}${lvl.late?(x.time==='event'?`，事件时间开窗，watermark ${x.wm<1?'10 秒':x.wm+' 分钟'}，晚到的${({drop:'丢掉',update:'允许迟到 2 小时更新',side:'允许迟到 2 小时 + 侧输出批作业补'})[x.late]}`:'，处理时间开窗'):x.shuf?'，写前 hash 分发':''}`;
      if(n.type==='bq')return `BigQuery（${x.mode==='load'?'load job'+(x.trunc?' + 按分区覆盖':' 追加'):'流式写入'}）`;
      if(n.type==='lake'&&(lvl.work||{}).del)return `Iceberg 删除（${x.dmode==='cow'?'copy-on-write':'merge-on-read'+(x.compactD?'，每 '+x.compactD+' 天合并':'，不合并')}，${x.expire?'expire_snapshots 留 7 天':'不清理旧快照'}）`;
      if(n.type==='lake'&&(lvl.work||{}).scd)return `Iceberg 客户维表（${({scd1:'MERGE 覆盖当前值',snap:'每天全量快照',scd2:'SCD2'})[x.hist]}）`;
      if(n.type==='lake')return `Iceberg（${LAKE[x.mode]}${x.compact?'，定时合并小文件':''}）`;
      if(n.type==='es')return `ES ${x.n} 节点（${x.bulk?'导入期间副本 0、关 refresh':'1 副本'}，${x.docid?'业务 ID 当 _id':'自动 _id'}）`;
      return s.label};
    const pipe=[...R.A.srcs.map(desc).join(' + '),' → ',desc(R.A.c),' → ',desc(R.A.snks[0])].join('');
    if(SERVE)return `链路：${pipe}。模拟：p95 ${isFinite(R.p95)?Math.round(R.p95)+' ms':'超时'} = 网关 ${K.gw} + 读特征 ${Math.round(R.fetch)}（客户 ${Math.round(R.cust)}，候选 ${Math.round(R.item)}）+ 模型 ${Math.round(R.model)}；pod 负载 ${Math.round(R.um*100)}%，在线库负载 ${Math.round(R.u*100)}%，×1.5 流量时 p95 ${isFinite(R.surge.p95)?Math.round(R.surge.p95)+' ms':'超时'}，每月 ${money(R.cost)}，${R.cor.length?'问题：'+R.cor.map(x=>x.t).join('；'):'特征新鲜度不变'}，评级 ${R.letter}（${R.score}/100）。`;
    if(FEAT)return `管道：${pipe}。模拟：高峰 ${fmt(R.peakEv)} 条/秒，处理上限 ${fmt(R.cap)} 条/秒（负载 ${isFinite(R.util)?Math.round(R.util*100)+'%':'无限'}），特征新鲜度 ${isFinite(R.fresh)?dur(R.fresh):'追不上'}，特征库负载 ${Math.round(R.fsU*100)}%、推理 p95 ${Math.round(R.p95)} ms，每月 ${money(R.cost)}，${R.cor.length?'错误：'+R.cor.map(x=>x.t).join('；'):'去重且线上线下一致'}，评级 ${R.letter}（${R.score}/100）。`;
    if(STREAM)return `管道：${pipe}。模拟：高峰负载 ${Math.round(R.util*100)}%，新鲜度 ${isFinite(R.fresh)?R.fresh.toFixed(1)+' 分钟':'无限'}，${R.dd?`去重状态 ${R.dd.ttl?size(R.dd.stGB*1000):'不设 TTL'}、漏过的重复 ${(R.dd.dupLeft*100).toFixed(2)}%、checkpoint ${dur(R.dd.ckSec)}，`:''}${R.out?`挂 ${lvl.outage.hours} 小时积压 ${size(R.out.backlog)}，${R.out.lostH?'丢了 '+R.out.lostH+' 小时数据':'恢复后 '+(isFinite(R.out.catchSec)?dur(R.out.catchSec):'追不上')+' 追平'}，`:''}每次提交 ${fmt(R.fpc)} 个文件、平均 ${R.fileMB.toFixed(1)} MB，每月 ${money(R.cost)}，${R.cor.length?'错误：'+R.cor.map(x=>x.t).join('；'):'不丢不重'}，评级 ${R.letter}（${R.score}/100）。`;
    return `管道：${pipe}。模拟：读 ${size(R.srcs.reduce((a,s)=>a+s.mb,0))}、${fmt(R.t.CS/3600)} 核时、${R.cores} 核，${R.dead?'作业失败：'+(R.oom||R.fail).t:`用时 ${dur(R.Hrun)}（挂一次 ${dur(R.Hf)}），SLA ${lvl.sla} 小时`}，成本 ${money(R.cost)}（预算 ${money(R.bud)}），内存：${R.mem.what}，${R.cor.length?'正确性问题：'+R.cor.map(x=>x.t).join('；'):'重跑安全'}，评级 ${R.letter}（${R.score}/100）。`}
  async function submit(){
    const why=$('bd-why').value.trim();const out=$('bd-out');const simOk=R.score>=70;
    if(why.length<20){out.innerHTML=`<p class="warn">先写下你怎么算的、为什么这么搭——只有图跑通不算过。</p>`;return}
    const btn=$('bd-submit');btn.disabled=true;btn.innerHTML='<span class="spin"></span> 面试官在看…';
    const prompt=`你是严格的数据工程 / 系统设计面试官。候选人在白板上自己搭了一条数据管道（组件、连线、配置都是他自己选的），并写了理由。判断理由是否站得住：必须用数字估算（数据量、核时、台数、时长、内存），说清每个选择解决了什么问题、挂了怎么办、重跑为什么不重复。图跑通了但说不出为什么，不能通过；理由与模拟结果矛盾也不能通过。数量级对（差 3 倍以内）就算对。

【场景】${lvl.title}：${lvl.brief}
【已知】${(lvl.facts||[]).join('；')}
【要求】${SERVE?`推理 p95 ≤ ${lvl.p95Ms} ms，特征新鲜度不能变差（≤ ${lvl.freshSec} 秒），预算每月 ${money(lvl.budget)}`:FEAT?`特征新鲜度 ≤ ${lvl.freshSec} 秒，推理 p95 ≤ ${lvl.p95Ms} ms，不重复计数、线上线下一致，预算每月 ${money(lvl.budget)}`:STREAM?`新鲜度 ≤ ${lvl.freshMin} 分钟，不丢不重，预算每月 ${money(lvl.budget)}`:`SLA ${lvl.sla} 小时（挂一次也要赶上），预算 ${money(lvl.budget)}，重跑不能出重复`}
【参考解法】${lvl.answer.sum} ${lvl.answer.steps.join(' ')}
【必须说到的理由】${lvl.rubric.must.map((m,i)=>`\n${i+1}. ${m}`).join('')}
【常见错误】${lvl.rubric.traps.join('；')}
【他搭的管道和模拟结果】${summary()}
【他写的理由】
"""${why.slice(0,3000)}"""

只输出 JSON：{"verdict":"pass|partial|fail","hit":["说到了的必须理由，短"],"missed":["漏掉的，短"],"wrong":["错误或与数字不符的地方，短"],"feedback":"面试官口吻的中文点评 2-3 句","nudge":"不是 pass 时的一句追问，不直接给答案；pass 时为空"}`;
    let g=null;try{g=hooks.grade?await hooks.grade(prompt):null}catch(e){g=null}
    btn.disabled=false;btn.textContent='再交一次';
    const TT={pass:'理由站住了',partial:'理由差一点',fail:'理由没站住'};
    if(!g){out.innerHTML=`<div class="verdict partial selfck"><h3>评级 ${R.letter} · 自己对照理由</h3><p class="hint">连不上 Claude，照实勾选你写到的理由。评级 B 以上且全部勾上才算过。</p>${lvl.rubric.must.map(m=>`<label><input type="checkbox" class="bdck"> <span>${esc(m)}</span></label>`).join('')}<div class="acts"><button class="go" id="bd-self">确认</button></div></div>`;
      el.querySelector('#bd-self').onclick=()=>{const all=[...el.querySelectorAll('.bdck')].every(c=>c.checked);hooks.done&&hooks.done({pass:all&&simOk,letter:R.letter,score:R.score})};return}
    const pass=g.verdict==='pass'&&simOk;
    out.innerHTML=`<div class="verdict ${pass?'pass':g.verdict==='fail'?'fail':'partial'}"><h3>评级 ${R.letter} · ${TT[g.verdict]||'—'}</h3>
      ${!simOk?`<p class="warn">模拟评级要到 B（70 分）以上才算过，现在是 ${R.score}。</p>`:''}
      <p>${esc(g.feedback||'')}</p><ul class="pts">${(g.hit||[]).map(x=>`<li class="h">${esc(x)}</li>`).join('')}${(g.missed||[]).map(x=>`<li class="m">${esc(x)}</li>`).join('')}${(g.wrong||[]).map(x=>`<li class="w">${esc(x)}</li>`).join('')}</ul>
      ${!pass&&g.nudge?`<div class="nudge"><b>面试官追问：</b>${esc(g.nudge)}</div>`:''}</div>`;
    hooks.done&&hooks.done({pass,letter:R.letter,score:R.score})}
  draw();pane(true);raf=requestAnimationFrame(anim);
}
window.Pipe={render,evaluate,prep,K,MACH,PC};
})();
