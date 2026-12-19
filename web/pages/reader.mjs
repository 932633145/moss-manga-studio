// 阅读模式：按章节顺序滚动预览；滚到哪页自动播放哪页配音；每章可导出视频。
import { html, useEffect, useState, api, go } from '../lib.mjs';

export default function ReaderPage({ projectId }) {
  const [project, setProject] = useState(null);
  const [pages, setPages] = useState([]);
  const [error, setError] = useState('');
  const [muted, setMuted] = useState(false);
  const [exporting, setExporting] = useState('');
  const [showToc, setShowToc] = useState(false);
  const [nowPlaying, setNowPlaying] = useState(null);
  const [playing, setPlaying] = useState(false);

  useEffect(() => {
    let alive = true;
    const load = () => {
      Promise.all([api(`/api/projects/${projectId}`), api(`/api/projects/${projectId}/pages`)])
        .then(([proj, data]) => {
          if (!alive) return;
          setProject(proj);
          setPages((prev) => {
            const next = data.pages || [];
            const same = prev.length === next.length && prev.every((p, i) => p.id === next[i]?.id && p.cover === next[i]?.cover && p.title === next[i]?.title && p.chapter === next[i]?.chapter && p.audio === next[i]?.audio);
            return same ? prev : next;
          });
        }).catch((err) => alive && setError(err.message));
    };
    load();
    const timer = setInterval(load, 5000);
    return () => { alive = false; clearInterval(timer); };
  }, [projectId]);

  // 滚到哪页播哪页配音
  useEffect(() => {
    if (muted) { document.querySelectorAll('.reader-audio').forEach((a) => a.pause()); return; }
    const obs = new IntersectionObserver((entries) => {
      for (const e of entries) {
        const audio = e.target.querySelector('.reader-audio');
        if (!audio) continue;
        if (e.isIntersecting && e.intersectionRatio >= 0.6) {
          document.querySelectorAll('.reader-audio').forEach((a) => { if (a !== audio) a.pause(); });
          setNowPlaying(e.target.dataset.title || ''); setPlaying(true); audio.play().catch(() => setPlaying(false)); audio.onended = () => setPlaying(false);
        } else if (!e.isIntersecting) { audio.pause(); }
      }
    }, { threshold: [0, 0.6, 1] });
    document.querySelectorAll('.reader-page[data-audio]').forEach((el) => obs.observe(el));
    return () => obs.disconnect();
  }, [pages, muted]);

  const exportChapter = async (group) => {
    setExporting(group.id || 'all');
    try {
      const r = await api(`/api/projects/${projectId}/export-video`, { method: 'POST', body: { chapter: group.id } });
      if (r.url) window.open(r.url, '_blank');
    } catch (err) { setError(err.message); }
    setExporting('');
  };

  if (error) return html`<div class="reader"><p class="hint">${error}</p></div>`;
  if (!project) return html`<div class="reader"><p class="hint">加载中…</p></div>`;

  const chapters = Array.isArray(project.chapters) ? project.chapters : [];
  const groups = [];
  for (const ch of chapters) {
    const byId = new Map(pages.map((p) => [p.id, p]));
    const inChapter = (ch.pages || []).map((id) => byId.get(id)).filter(Boolean);
    for (const p of pages) if (p.chapter === ch.id && !inChapter.includes(p)) inChapter.push(p);
    if (inChapter.length) groups.push({ id: ch.id, title: ch.title, pages: inChapter });
  }
  const rest = pages.filter((p) => !p.chapter || !chapters.some((c) => c.id === p.chapter));
  if (rest.length) groups.push({ id: '', title: chapters.length ? '未分章' : '', pages: rest });

  return html`<div class="reader">
    <div class="reader-head">
      <b>${project.name}</b>
      <span class="hint">${pages.length} 页 · 阅读模式</span>
      <div class="spacer"></div>
      <button class="btn ghost" onClick=${() => setMuted(!muted)}>${muted ? '开启配音' : '静音'}</button>
      <button class="btn ghost" onClick=${() => go(`/p/${projectId}`)}>返回编辑</button>
    </div>
    ${groups.map((group) => html`<section class="reader-chapter" key=${group.id || 'none'}>
      ${group.title ? html`<h2 class="reader-chapter-title" id=${'ch-' + group.id}>${group.title}
        <button class="btn ghost" disabled=${exporting === group.id} onClick=${() => exportChapter(group)}>${exporting === group.id ? '导出中…' : '导出本章视频'}</button></h2>` : null}
      ${group.pages.map((p) => html`<figure class="reader-page" key=${p.id} data-audio=${p.audio ? '1' : ''} data-title=${p.title || ''}>
        ${p.cover ? html`<img src=${p.cover} alt=${p.title || ''} loading="lazy" />` : html`<div class="reader-empty">这一页还没有图</div>`}
        ${p.audio ? html`<button class="reader-voice-btn" title="播放配音" onClick=${(e) => { const a = e.currentTarget.parentElement.querySelector('.reader-audio'); document.querySelectorAll('.reader-audio').forEach((x) => { if (x !== a) x.pause(); }); if (a.paused) a.play().catch(() => {}); else a.pause(); }}>🔊</button><audio class="reader-audio" preload="none" src=${p.audio}></audio>` : null}
        ${p.title ? html`<figcaption>${p.title}</figcaption>` : null}
      </figure>`)}
    </section>`)}
    <p class="hint reader-end">— 完 —</p>
    <div class="reader-bottombar">
      <button class="reader-toc-btn" onClick=${() => setShowToc(!showToc)}>☰ 章节目录</button>
      <div class="reader-now">${nowPlaying ? (playing ? '♪ ' : '❚❚ ') + nowPlaying : '滚动到某页自动播放配音'}</div>
      <button class="reader-play-btn" onClick=${() => { const a = [...document.querySelectorAll('.reader-audio')].find((x) => !x.paused) || document.querySelector('.reader-page[data-audio] .reader-audio'); if (!a) return; if (a.paused) { a.play().catch(() => {}); setPlaying(true); } else { a.pause(); setPlaying(false); } }}>${playing ? '❚❚' : '▶'}</button>
    </div>
    ${showToc ? html`<div class="reader-toc" onClick=${() => setShowToc(false)}>
      <div class="reader-toc-panel" onClick=${(e) => e.stopPropagation()}>
        <b>章节目录</b>
        ${groups.map((g) => html`<button class="reader-toc-item" key=${g.id} onClick=${() => { setShowToc(false); document.getElementById('ch-' + g.id)?.scrollIntoView({ behavior: 'smooth' }); }}>${g.title || '未分章'}<span>${g.pages.length} 页</span></button>`)}
      </div>
    </div>` : null}
  </div>`;
}
