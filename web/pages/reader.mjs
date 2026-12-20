// 阅读模式：按章节顺序滚动预览。
// 懒加载：只加载当前页附近一个窗口的图片/音频（占位框保持高度，滚动不跳），
// 滚到哪就提前把窗口滑到哪；上次看到哪页记在 localStorage，下次打开直接恢复到那一页。
// 滚到哪页自动播放哪页配音；每章可导出视频；新页出现自动刷新。
import { html, useEffect, useRef, useState, api, go } from '../lib.mjs';

const AHEAD = 14; // 当前页往后预加载几页
const BEHIND = 6; // 当前页往前保留几页
const posKey = (projectId) => `manga-reader-pos:${projectId}`;

function readSaved(projectId) {
  try { return JSON.parse(localStorage.getItem(posKey(projectId)) || 'null'); } catch { return null; }
}

export default function ReaderPage({ projectId }) {
  const [project, setProject] = useState(null);
  const [pages, setPages] = useState([]);
  const [error, setError] = useState('');
  const [muted, setMuted] = useState(false);
  const [exporting, setExporting] = useState('');
  const [showToc, setShowToc] = useState(false);
  const [nowPlaying, setNowPlaying] = useState(null);
  const [playing, setPlaying] = useState(false);
  const [range, setRange] = useState(null); // [start, end) 已加载窗口（按扁平页序）
  const [currentTitle, setCurrentTitle] = useState('');
  const [resumed, setResumed] = useState(false);
  const resumedRef = useRef(false);
  const rangeRef = useRef(null);
  const currentRef = useRef(null); // {id, title, chapter, index}
  rangeRef.current = range;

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

  // 章节分组 + 扁平页序（窗口按扁平序算）
  const chapters = project && Array.isArray(project.chapters) ? project.chapters : [];
  const groups = [];
  if (project) {
    const byId = new Map(pages.map((p) => [p.id, p]));
    for (const ch of chapters) {
      const inChapter = (ch.pages || []).map((id) => byId.get(id)).filter(Boolean);
      for (const p of pages) if (p.chapter === ch.id && !inChapter.includes(p)) inChapter.push(p);
      if (inChapter.length) groups.push({ id: ch.id, title: ch.title, pages: inChapter });
    }
    const rest = pages.filter((p) => !p.chapter || !chapters.some((c) => c.id === p.chapter));
    if (rest.length) groups.push({ id: '', title: chapters.length ? '未分章' : '', pages: rest });
  }
  const flat = groups.flatMap((g) => g.pages);
  const flatIndex = new Map(flat.map((p, i) => [p.id, i]));

  const windowFor = (idx) => [Math.max(0, idx - BEHIND), Math.min(flat.length, idx + AHEAD)];
  const ensureWindow = (idx) => {
    const cur = rangeRef.current;
    // 窗口已覆盖当前页前后足够多就不动，避免频繁重渲染
    if (cur && idx - 2 >= cur[0] && idx + 8 <= cur[1]) return;
    const next = windowFor(idx);
    if (!cur || next[0] !== cur[0] || next[1] !== cur[1]) setRange(next);
  };

  // 首次拿到页表：按上次位置定窗口，并滚回那一页
  useEffect(() => {
    if (!flat.length || resumedRef.current) return;
    const saved = readSaved(projectId);
    let idx = saved?.pageId ? flatIndex.get(saved.pageId) : undefined;
    if (idx === undefined) idx = Math.min(Math.max(saved?.index || 0, 0), flat.length - 1);
    setRange([Math.max(0, idx - 3), Math.min(flat.length, idx + AHEAD)]);
    if (flat[idx]) { currentRef.current = { id: flat[idx].id, title: flat[idx].title || '', chapter: flat[idx].chapter || '', index: idx }; setCurrentTitle(flat[idx].title || ''); }
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (idx > 0) document.querySelector(`.reader-page[data-page-id="${flat[idx].id}"]`)?.scrollIntoView({ block: 'start' });
      resumedRef.current = true; setResumed(true);
    }));
  }, [flat.length]);

  // 懒加载 + 记录位置：占位页进入预加载范围就把窗口滑过去；屏幕中部那页记为上次位置
  useEffect(() => {
    if (!flat.length) return;
    let saveTimer = 0;
    const save = () => {
      const cur = currentRef.current;
      if (!cur) return;
      try { localStorage.setItem(posKey(projectId), JSON.stringify({ pageId: cur.id, chapter: cur.chapter, index: cur.index, at: Date.now() })); } catch {}
    };
    const loadObs = new IntersectionObserver((entries) => {
      if (!resumedRef.current) return;
      for (const e of entries) if (e.isIntersecting) ensureWindow(Number(e.target.dataset.idx));
    }, { root: document.querySelector('.reader'), rootMargin: '1600px 0px', threshold: 0 });
    const posObs = new IntersectionObserver((entries) => {
      if (!resumedRef.current) return;
      for (const e of entries) {
        if (!e.isIntersecting) continue;
        const idx = Number(e.target.dataset.idx);
        const p = flat[idx];
        if (!p) continue;
        currentRef.current = { id: p.id, title: p.title || '', chapter: p.chapter || '', index: idx };
        setCurrentTitle(p.title || '');
        clearTimeout(saveTimer);
        saveTimer = setTimeout(save, 400);
      }
    }, { root: document.querySelector('.reader'), rootMargin: '-35% 0px -55% 0px', threshold: 0 });
    document.querySelectorAll('.reader-page').forEach((el) => { loadObs.observe(el); posObs.observe(el); });
    const onHide = () => { if (document.visibilityState === 'hidden') save(); };
    document.addEventListener('visibilitychange', onHide);
    return () => { loadObs.disconnect(); posObs.disconnect(); document.removeEventListener('visibilitychange', onHide); clearTimeout(saveTimer); save(); };
  }, [flat.length, projectId]);

  // 滚到哪页播哪页配音（只有窗口内的页有 audio 元素）
  useEffect(() => {
    if (muted) { document.querySelectorAll('.reader-audio').forEach((a) => a.pause()); return; }
    if (!resumedRef.current) return;
    const obs = new IntersectionObserver((entries) => {
      for (const e of entries) {
        const audio = e.target.querySelector('.reader-audio');
        if (!audio) continue;
        if (e.isIntersecting && e.intersectionRatio >= 0.6) {
          document.querySelectorAll('.reader-audio').forEach((a) => { if (a !== audio) a.pause(); });
          setNowPlaying(e.target.dataset.title || ''); setPlaying(true); audio.play().catch(() => setPlaying(false)); audio.onended = () => setPlaying(false);
        } else if (!e.isIntersecting) { audio.pause(); }
      }
    }, { root: document.querySelector('.reader'), threshold: [0, 0.6, 1] });
    document.querySelectorAll('.reader-page[data-audio]').forEach((el) => obs.observe(el));
    return () => obs.disconnect();
  }, [pages, muted, range, resumed]);

  const exportChapter = async (group) => {
    setExporting(group.id || 'all');
    try {
      const r = await api(`/api/projects/${projectId}/export-video`, { method: 'POST', body: { chapter: group.id } });
      if (r.url) window.open(r.url, '_blank');
    } catch (err) { setError(err.message); }
    setExporting('');
  };

  const jumpToChapter = (group) => {
    setShowToc(false);
    const first = group.pages[0];
    if (!first) return;
    const idx = flatIndex.get(first.id) ?? 0;
    setRange(windowFor(idx));
    currentRef.current = { id: first.id, title: first.title || '', chapter: first.chapter || '', index: idx };
    setCurrentTitle(first.title || '');
    try { localStorage.setItem(posKey(projectId), JSON.stringify({ pageId: first.id, chapter: first.chapter || '', index: idx, at: Date.now() })); } catch {}
    requestAnimationFrame(() => requestAnimationFrame(() => {
      document.getElementById('ch-' + group.id)?.scrollIntoView({ block: 'start' });
    }));
  };

  if (error) return html`<div class="reader"><p class="hint">${error}</p></div>`;
  if (!project) return html`<div class="reader"><p class="hint">加载中…</p></div>`;

  const [cw, chh] = Array.isArray(project.canvas) && project.canvas.length === 2 ? project.canvas : [768, 1280];
  const ratio = `${cw} / ${chh}`;
  const inWindow = (idx) => range && idx >= range[0] && idx < range[1];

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
      ${group.pages.map((p) => {
        const idx = flatIndex.get(p.id);
        const loaded = inWindow(idx);
        return html`<figure class="reader-page" key=${p.id} data-page-id=${p.id} data-idx=${idx} data-audio=${loaded && p.audio ? '1' : ''} data-title=${p.title || ''}>
        ${loaded
          ? (p.cover ? html`<img src=${p.cover} alt=${p.title || ''} decoding="async" style=${`aspect-ratio:${ratio}`} />` : html`<div class="reader-empty" style=${`aspect-ratio:${ratio}`}>这一页还没有图</div>`)
          : html`<div class="reader-placeholder" style=${`aspect-ratio:${ratio}`}></div>`}
        ${loaded && p.audio ? html`<button class="reader-voice-btn" title="播放配音" onClick=${(e) => { const a = e.currentTarget.parentElement.querySelector('.reader-audio'); document.querySelectorAll('.reader-audio').forEach((x) => { if (x !== a) x.pause(); }); if (a.paused) a.play().catch(() => {}); else a.pause(); }}>🔊</button><audio class="reader-audio" preload="none" src=${p.audio}></audio>` : null}
        ${p.title ? html`<figcaption>${p.title}</figcaption>` : null}
      </figure>`;
      })}
    </section>`)}
    <p class="hint reader-end">— 完 —</p>
    <div class="reader-bottombar">
      <button class="reader-toc-btn" onClick=${() => setShowToc(!showToc)}>☰ 章节目录</button>
      <div class="reader-now">${nowPlaying && playing ? '♪ ' + nowPlaying : (currentTitle || '滚动到某页自动播放配音')}</div>
      <button class="reader-play-btn" onClick=${() => { const a = [...document.querySelectorAll('.reader-audio')].find((x) => !x.paused) || document.querySelector('.reader-page[data-audio] .reader-audio'); if (!a) return; if (a.paused) { a.play().catch(() => {}); setPlaying(true); } else { a.pause(); setPlaying(false); } }}>${playing ? '❚❚' : '▶'}</button>
    </div>
    ${showToc ? html`<div class="reader-toc" onClick=${() => setShowToc(false)}>
      <div class="reader-toc-panel" onClick=${(e) => e.stopPropagation()}>
        <b>章节目录</b>
        ${groups.map((g) => html`<button class="reader-toc-item" key=${g.id} onClick=${() => jumpToChapter(g)}>${g.title || '未分章'}<span>${g.pages.length} 页</span></button>`)}
      </div>
    </div>` : null}
  </div>`;
}
