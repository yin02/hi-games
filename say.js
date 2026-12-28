/* 点了出声：小抄、估算步骤、术语表、安全线翻翻卡共用。任何带 data-say="英文原文" 的按钮点一下就放对应的 mp3，再点一下停。 */
(()=>{
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
/* 🔊：每句英文一个 mp3（Windows 上本地 IndexTTS2 克隆まい的声音，tools/tts.py 渲）。文件名 = cyrb53("en|原文") 36 进制，跟 tools/tts.py 一致；
   audio.json 列着已有的，没有音频的句子不出按钮（不用浏览器语音）。 */
function cyrb53(str,seed=0){let h1=0xdeadbeef^seed,h2=0x41c6ce57^seed;for(let i=0,ch;i<str.length;i++){ch=str.charCodeAt(i);h1=Math.imul(h1^ch,2654435761);h2=Math.imul(h2^ch,1597334677)}h1=Math.imul(h1^(h1>>>16),2246822507);h1^=Math.imul(h2^(h2>>>13),3266489909);h2=Math.imul(h2^(h2>>>16),2246822507);h2^=Math.imul(h1^(h1>>>13),3266489909);return 4294967296*(2097151&h2)+(h1>>>0)}
const nt=t=>String(t||'').replace(/\s+/g,' ').trim(),akey=t=>cyrb53('en|'+nt(t)).toString(36);
const SPK='<svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true"><path d="M4 9h4l5-4v14l-5-4H4zM16 8.5a5 5 0 0 1 0 7l-1.2-1.2a3.3 3.3 0 0 0 0-4.6zM18.6 6a8.6 8.6 0 0 1 0 12l-1.2-1.2a6.9 6.9 0 0 0 0-9.6z" fill="currentColor"/></svg>';
const btn=t=>AUD.has(akey(t))?`<button type="button" class="pm-say" data-say="${esc(nt(t))}" aria-label="朗读这句英文" title="点一下听">${SPK}</button>`:'';
const au=new Audio();let cur=null,PK=null,AUD=new Set(),ld=null;const PC={};
/* artifact 版：音频打成包（tools/art_audio.py），audio-packs.json = {key: 包名}；网站上没有这个文件，就一句一个 mp3 */
const AB=/\.railway\.app$/.test(location.hostname)?'https://yin02.github.io/hi-games/audio/':'audio/';
function src(k){if(!PK)return Promise.resolve(AB+k+'.mp3');const n=PK[k];
  PC[n]=PC[n]||fetch('audio-packs/'+n+'.json').then(r=>r.json());
  return PC[n].then(d=>{const b=atob(d[k]),u=new Uint8Array(b.length);for(let i=0;i<b.length;i++)u[i]=b.charCodeAt(i);return URL.createObjectURL(new Blob([u],{type:'audio/mpeg'}))})}
function stop(){au.pause();if(cur)cur.classList.remove('on');cur=null}
document.addEventListener('click',e=>{const b=e.target.closest('[data-say]');if(!b)return;e.preventDefault();e.stopPropagation();
  if(cur===b&&!au.paused){stop();return}stop();cur=b;b.classList.add('on');
  src(akey(b.dataset.say)).then(u=>{if(cur!==b)return;au.src=u;au.onended=au.onerror=()=>{if(cur===b)stop()};return au.play()}).catch(()=>stop())},true);
const J=u=>fetch(u,{cache:'no-cache'}).then(r=>r.ok?r.json():null).catch(()=>null);
function load(){if(!ld)ld=Promise.all([J('audio.json'),J('audio-packs.json')]).then(([a,pk])=>{PK=pk;AUD=new Set(pk?Object.keys(pk):a||[])});return ld}
/* 术语卡的「怎么读」整行做成按钮；没有音频就只显示文字，不放喇叭骗人 */
const line=(t,label,cls)=>t&&AUD.has(akey(t))?`<button type="button" class="${cls} say-line" data-say="${esc(nt(t))}" title="点一下听">${SPK}<span>${esc(label)}</span></button>`:`<div class="${cls}">${esc(label)}</div>`;
const s=document.createElement('style');s.textContent=`.say-line{font:inherit;background:none;border:0;padding:4px 0;text-align:left;cursor:pointer;display:flex;align-items:center;gap:7px;max-width:100%}
.say-line svg{flex:none;width:1.25em;height:1.25em}.say-line:hover span{text-decoration:underline;text-underline-offset:3px}.say-line.on svg{animation:say-on .7s ease-in-out infinite alternate}
@keyframes say-on{to{opacity:.35}}@media(pointer:coarse){.say-line{min-height:40px}}`;document.head.appendChild(s);
window.Say={load,btn,line};
})();
