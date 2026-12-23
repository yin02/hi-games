// 英文口述练 · 嵌入脚本（AI infra 沙盘 / 白板线 共用）。
// 需要先有 window.TALK_URL（talk-config.js，带密钥，不进公开仓库；没有就什么都不做）。
// AI infra：用 AISD 的模块接口加「用英文讲」分区和一个独立页面；白板线：首页加卡片、关卡页加按钮，点开是全屏浮层。
(() => {
const U = window.TALK_URL; if (!U) return;
const src = (from, hash) => U + '?embed=1&from=' + from + (hash || '');
const css = `.talk-wrap{margin:8px 0}.talk-if{width:100%;border:0;min-height:70vh;display:block;background:transparent}
.talk-bar{display:flex;flex-wrap:wrap;gap:6px 12px;align-items:center;font-size:13px;opacity:.8;margin:0 0 6px}
.talk-ov{position:fixed;inset:0;z-index:9999;background:rgba(2,6,23,.55);display:flex;align-items:stretch;justify-content:center}
.talk-ov .talk-box{background:#f8fafc;width:min(920px,100%);display:flex;flex-direction:column;margin:0;border-radius:0}
@media(min-width:700px){.talk-ov .talk-box{margin:24px;border-radius:14px;overflow:hidden}}
.talk-ov .talk-top{display:flex;justify-content:space-between;align-items:center;padding:8px 12px;background:#0f172a;color:#fff;font:600 14px system-ui,sans-serif}
.talk-ov .talk-top a,.talk-ov .talk-top button{color:#fff;background:none;border:1px solid rgba(255,255,255,.35);border-radius:999px;padding:3px 12px;font:inherit;cursor:pointer;text-decoration:none;margin-left:6px}
.talk-ov iframe{flex:1;border:0;width:100%}
.talk-btn{font:600 13px system-ui,sans-serif;padding:5px 12px;border-radius:999px;border:1px solid #60a5fa;background:#1d4ed8;color:#fff;cursor:pointer;margin-left:8px}
.talk-card{display:flex;gap:12px;align-items:center;cursor:pointer;border-radius:14px;padding:12px 14px;margin:12px 0;background:linear-gradient(90deg,#1d4ed8,#7c3aed);color:#fff;border:0;width:100%;text-align:left;font:inherit}
.talk-card b{font-size:16px;display:block}.talk-card span{font-size:13px;opacity:.9}`;
const st = document.createElement('style'); st.textContent = css; document.head.appendChild(st);
// iframe 报高度 → 撑开（只对页面里内嵌的那种，浮层是全屏的不用）
addEventListener('message', e => {
  if (!e.data || typeof e.data.talkH !== 'number') return;
  document.querySelectorAll('iframe.talk-if').forEach(f => { if (f.contentWindow === e.source) f.style.height = Math.max(400, e.data.talkH) + 'px'; });
});
const inline = (from, hash, note) => `<div class="talk-wrap"><p class="talk-bar"><span>${note || ''}</span><a href="${U}${hash || ''}" target="_blank" rel="noopener">在新页面打开 ↗</a></p>
  <iframe class="talk-if" src="${src(from, hash)}" allow="microphone; autoplay" loading="lazy" title="英文口述练"></iframe></div>`;
function overlay(from, hash, title) {
  const ov = document.createElement('div'); ov.className = 'talk-ov';
  ov.innerHTML = `<div class="talk-box"><div class="talk-top"><span>🎙 ${title || '英文口述练'}</span><span><a href="${U}${hash || ''}" target="_blank" rel="noopener">新页面 ↗</a><button>✕ 关闭</button></span></div>
    <iframe src="${src(from, hash)}" allow="microphone; autoplay" title="英文口述练"></iframe></div>`;
  const close = () => { ov.remove(); document.removeEventListener('keydown', esc); };
  const esc = e => { if (e.key === 'Escape') close(); };
  ov.querySelector('button').onclick = close; ov.onclick = e => { if (e.target === ov) close(); };
  document.addEventListener('keydown', esc); document.body.appendChild(ov);
}
window.TalkEmbed = {overlay, inline};

// ---------- AI infra 沙盘 ----------
if (window.AISD && window.AISD.tab) {
  const A = window.AISD;
  A.tab('talk', {label: '用英文讲', order: 4, render(root, q) {
    root.innerHTML = inline('aisd', '#i/a-' + q.id + '/standup', '把这题当成「我们在做的系统」：站会 30 秒、2 分钟讲完、站会更新、被追问、自己先讲。每句有示范音、能跟读录音、自动打分。');
  }});
  A.page('talk', {title: '英文口述练', order: 4,
    home: {desc: '用英文把项目讲明白：你的简历项目、电梯稿 topic、这 17 题、白板线关卡，一共 117 个。站会 30 秒 / 讲完整个项目 / 站会更新 / 被追问；示范音跟读、录音、听写打分。', badge: () => '117 个项目'},
    render(root) { root.innerHTML = inline('aisd', '#', ''); }});
}

// ---------- 白板线 ----------
if (document.getElementById('v-home') && document.getElementById('v-build')) {
  const home = document.getElementById('v-home'), vb = document.getElementById('v-build');
  const addCard = () => {
    if (home.querySelector('.talk-card')) return;
    const anchor = document.getElementById('lines'); if (!anchor) return;
    const b = document.createElement('button'); b.className = 'talk-card';
    b.innerHTML = '<span style="font-size:26px">🎙</span><div><b>英文口述练：把项目用英文讲明白</b><span>简历项目、电梯稿 topic、这里的数据管道和搭建关卡，一共 117 个。站会 30 秒 / 讲完整个项目 / 被追问，示范音跟读 + 录音打分。</span></div>';
    b.onclick = () => overlay('hg', '#', '英文口述练');
    anchor.parentNode.insertBefore(b, anchor);
  };
  const addBtn = () => {
    const bar = vb.querySelector('.wrap'); if (!bar || bar.querySelector('.talk-btn')) return;
    // 关卡页顶上的标签是「数据场景 5/23」或「搭建 3/10」，关卡 id 就是 p05 / b03（白板线主脚本在块作用域里，拿不到它的变量）
    const m = (bar.querySelector('.pill') || {}).textContent; const mm = /(数据场景|搭建)\s*(\d+)\//.exec(m || ''); if (!mm) return;
    const id = (mm[1] === '搭建' ? 'b' : 'p') + String(mm[2]).padStart(2, '0');
    const b = document.createElement('button'); b.className = 'talk-btn'; b.textContent = '🎙 用英文讲这个项目';
    b.onclick = () => overlay('hg', '#i/h-' + id + '/standup', '用英文讲这个项目');
    bar.appendChild(b);
  };
  new MutationObserver(addCard).observe(home, {childList: true, subtree: true});
  new MutationObserver(addBtn).observe(vb, {childList: true});
  addCard(); addBtn();
}
})();
