// 章节：project.chapters = [{ id:'ch01', title:'第1章 重出江湖', pages:['p01','p02'] }]
// 每页一张图，页的 chapter 字段指向章节 id；章节 pages 决定章内顺序。
export function normalizeChapters(list) {
  if (!Array.isArray(list)) return [];
  const seen = new Set(); const out = [];
  for (const raw of list) {
    const id = String(raw?.id || '').trim().toLowerCase().replace(/[^a-z0-9_-]+/g, '');
    if (!id || seen.has(id)) continue;
    seen.add(id);
    out.push({ id, title: String(raw?.title || id), pages: Array.isArray(raw?.pages) ? raw.pages.map(String) : [] });
  }
  return out;
}
export function chapterOf(project, chapterId) {
  return normalizeChapters(project?.chapters).find((c) => c.id === chapterId) || null;
}
