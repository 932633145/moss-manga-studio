#!/usr/bin/env node
// 预览服务器：给人和 Agent 看/改漫画存档用。
//   node server.mjs                 → http://127.0.0.1:5123
//   MOSS_ARCHIVE=/path node server.mjs
//
// 不做 Agent、不做对话：改内容由用户点，或由外部 Agent 走 CLI。

import { createServer } from 'node:http';
import { createHash } from 'node:crypto';
import { createReadStream, existsSync, readFileSync, watch } from 'node:fs';
import { copyFile, mkdir, readdir, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { extname, join, resolve, sep } from 'node:path';
import { EventEmitter } from 'node:events';

import { resolveConfigDir, resolveArchiveDir, ensureConfig, readConfig, writeConfig } from './scripts/lib/config.mjs';
import { ensureArchive, readState } from './scripts/lib/archive.mjs';
import {
  listProjects,
  getProject,
  createProject,
  saveProject,
  removeProject,
  listPages,
  getPage,
  savePage,
  createPage,
  removePage,
  saveImage,
  getVersions,
  currentOf,
  setCurrentVersion,
  changes,
  ack,
} from './scripts/lib/archive.mjs';
import { listWorkflows, readWorkflow, saveWorkflow, checkWorkflow } from './scripts/lib/workflow.mjs';
import { renderPage } from './scripts/lib/render.mjs';
import { editPage, sourceVersion } from './scripts/lib/edit.mjs';
import { createTasks } from './scripts/lib/tasks.mjs';
import { compilePage } from './core/compile.mjs';
import { normalizeCharacters } from './core/characters.mjs';
import { createPanelItem } from './core/manga-doc.mjs';
import { ComfyClient } from './scripts/lib/comfy.mjs';

const PORT = Number(process.env.PORT || 5123);
const HOST = process.env.HOST || '127.0.0.1';
const CONFIG_DIR = resolveConfigDir();
const CONFIG = await readConfig(CONFIG_DIR);
const ARCHIVE = resolveArchiveDir(CONFIG, process.env.MOSS_ARCHIVE);
const WEB = resolve(import.meta.dirname, 'web');
const CORE = resolve(import.meta.dirname, 'core');
// 版本号只在 package.json 里写一次，/api/health 跟着它走
const VERSION = (() => {
  try {
    return JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8')).version || '0.0.0';
  } catch {
    return '0.0.0';
  }
})();

const bus = new EventEmitter();
bus.setMaxListeners(32);
// 生成任务表 + 队列：网页点生成、Agent 用 CLI 出图，最后都记到这里
const tasks = createTasks({ emit: (type, task) => bus.emit(type, task) });

// ---------------------------------------------------------------- 存档监听
// CLI / Agent 直接改存档（写页面 JSON、出图）不会经过服务器，这里盯着目录，
// 变了就通过 SSE 推给网页，省得手动刷新。
//
// 判断「要不要刷新」靠 rev / 版本号比较，不靠时间窗：
// 时间窗会漏事件（网页刚存完、Agent 紧接着改，那次改动就永久丢了）。

const WATCH_DEBOUNCE = 300;
let pendingChanges = new Map();
let watchTimer = null;

/** 只关心页面、版本、图片、项目文件；日志/pid/日志滚动一律忽略 */
function classifyPath(rel) {
  const parts = String(rel).split(/[\\/]/).filter(Boolean);
  if (parts[0] !== 'projects' || parts.length < 3) return null;
  const project = parts[1];
  const rest = parts[2];
  if (rest === 'pages' && parts[3]) return { project, page: parts[3].replace(/\.json$/i, ''), kind: 'page' };
  if (rest === 'versions.json') return { project, kind: 'versions' };
  if (rest === 'versions' && parts[3]) return { project, kind: 'versions' };
  if (rest === 'images' && parts[3]) return { project, kind: 'image' };
  if (rest === 'project.json') return { project, kind: 'project' };
  return null;
}

/** 每个项目已经见过的版本号：用来认出「谁出了新版图」 */
const knownVersions = new Map();

async function rememberVersions(slug) {
  const store = await getVersions(ARCHIVE, slug).catch(() => ({ items: [] }));
  const ids = (store.items || []).map((v) => v.id);
  knownVersions.set(slug, new Set(ids));
  return store;
}

async function seedVersions() {
  const projects = await listProjects(ARCHIVE).catch(() => []);
  for (const project of projects) await rememberVersions(project.slug);
}

/**
 * 新出现的版本 = 外面出的图（CLI / Agent）。
 * 网页自己点生成的那条已经有任务了，用 byVersion / recentlyTouched 排掉，避免一条结果两条任务。
 */
async function attributeVersions(slug) {
  const store = await getVersions(ARCHIVE, slug).catch(() => ({ items: [] }));
  const seen = knownVersions.get(slug) || new Set();
  const all = store.items || [];
  const fresh = all.filter((v) => !seen.has(v.id));
  knownVersions.set(slug, new Set(all.map((v) => v.id)));

  for (const version of fresh) {
    if (tasks.byVersion(version.id)) continue;
    if (tasks.recentlyTouched(slug, version.page)) continue;
    const page = await getPage(ARCHIVE, slug, version.page).catch(() => null);
    tasks.add({
      project: slug,
      page: version.page,
      index: version.pageIndex ?? page?.index,
      title: page?.title || '',
      kind: version.kind || 'render',
      source: 'agent',
      status: 'done',
      versionId: version.id,
      image: version.image,
      seed: version.seed,
      at: version.at || new Date().toISOString(),
      finishedAt: version.at || new Date().toISOString(),
    });
  }
}
async function flushChanges() {
  watchTimer = null;
  const items = [...pendingChanges.values()];
  pendingChanges = new Map();
  if (!items.length) return;

  // 页面事件带上 rev：客户端拿它和手上的 page.rev 比，比自己新才刷新
  for (const item of items) {
    if (item.kind !== 'page') continue;
    const page = await getPage(ARCHIVE, item.project, item.page).catch(() => null);
    if (!page) continue;
    item.rev = page.rev;
    item.index = page.index;
    item.title = page.title;
    item.mtime = await pageMtime(item.project, item.page);
  }

  const state = await readState(ARCHIVE).catch(() => ({}));
  bus.emit('archive', { at: new Date().toISOString(), rev: state.rev ?? 0, items });

  for (const slug of new Set(items.filter((one) => one.kind === 'versions').map((one) => one.project))) {
    await attributeVersions(slug);
  }
}

// 监听器本身可能中途失效（Windows 递归监听缓冲区溢出会抛 error 然后静默停摆），
// 所以：挂 error → 记日志 → 隔一会儿重建 → 重建成功让客户端整体重拉一次。
// MOSS_NO_WATCH=1 可以彻底关掉监听（排查用；关掉后网页只能靠任务事件 + 轮询）。
const NO_WATCH = process.env.MOSS_NO_WATCH === '1';
let watcher = null;
let watchRetry = null;

function startArchiveWatch() {
  if (NO_WATCH) {
    console.error('[watch] 已按 MOSS_NO_WATCH=1 关闭文件监听');
    return false;
  }
  try {
    watcher = watch(ARCHIVE, { recursive: true }, (_event, filename) => {
      const hit = classifyPath(filename);
      if (!hit) return;
      pendingChanges.set(`${hit.project}|${hit.page || ''}|${hit.kind}`, hit);
      if (watchTimer) clearTimeout(watchTimer);
      watchTimer = setTimeout(flushChanges, WATCH_DEBOUNCE);
    });
    watcher.on('error', (err) => {
      console.error(`[watch] 监听出错，准备重建：${err.message}`);
      try {
        watcher?.close();
      } catch {
        /* 已经废了 */
      }
      watcher = null;
      if (watchRetry) return;
      watchRetry = setTimeout(() => {
        watchRetry = null;
        if (startArchiveWatch()) bus.emit('resync', { reason: 'watch-restarted', at: new Date().toISOString() });
      }, 3000);
    });
    return true;
  } catch (err) {
    console.error(`[watch] 监听存档失败（外部改动不会自动刷新）：${err.message}`);
    return false;
  }
}

// ---------------------------------------------------------------- 小工具

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.webp': 'image/webp',
  '.svg': 'image/svg+xml',
  '.woff2': 'font/woff2',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav',
  '.mp4': 'video/mp4',
};

function json(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(body);
}

const fail = (res, status, message) => json(res, status, { error: message });

async function body(req, limit = 8 * 1024 * 1024) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > limit) throw Object.assign(new Error('请求体过大'), { status: 413 });
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  if (!raw.trim()) return {};
  try {
    return JSON.parse(raw);
  } catch (err) {
    throw Object.assign(new Error(`JSON 解析失败：${err.message}`), { status: 400 });
  }
}

/** data:image/png;base64,… → { buffer, ext }；不是图片就返回 null */
function decodeDataUrl(raw) {
  const text = String(raw || '').trim();
  const hit = text.match(/^data:image\/(png|jpeg|jpg|webp);base64,([\s\S]+)$/i);
  if (!hit) return null;
  const buffer = Buffer.from(hit[2], 'base64');
  if (!buffer.length) return null;
  const kind = hit[1].toLowerCase();
  return { buffer, ext: kind === 'jpeg' || kind === 'jpg' ? 'jpg' : kind };
}

async function sendFile(res, file, type) {
  try {
    const info = await stat(file);
    res.writeHead(200, {
      'content-type': type || MIME[extname(file).toLowerCase()] || 'application/octet-stream',
      'content-length': info.size,
      'cache-control': 'no-cache',
    });
    createReadStream(file).pipe(res);
  } catch {
    fail(res, 404, '文件不存在');
  }
}

function sse(res) {
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache, no-transform',
    connection: 'keep-alive',
  });
  res.write(':ok\n\n');
  return {
    send(event, data) {
      res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    },
    close() {
      res.end();
    },
  };
}

const safe = (name) => String(name).replace(/[^a-zA-Z0-9._-]/g, '');

/**
 * 存档指纹：只读 stat（不读内容），文件一变指纹就变。
 * 客户端每几秒比对一次，万一 fs.watch 漏事件也能自己发现该刷新了。
 */
async function statLine(file) {
  try {
    const info = await stat(file);
    return `${info.size}:${Math.round(info.mtimeMs)}`;
  } catch {
    return '-';
  }
}

/** 页面文件的修改时间：直接改 JSON（不经过 savePage）时 rev 不变，得靠它认出来 */
async function pageMtime(slug, pageId) {
  try {
    const info = await stat(join(ARCHIVE, 'projects', slug, 'pages', `${pageId}.json`));
    return Math.round(info.mtimeMs);
  } catch {
    return 0;
  }
}

async function revisionStamp(slug) {
  const slugs = slug ? [slug] : (await listProjects(ARCHIVE).catch(() => [])).map((p) => p.slug);
  const parts = [];
  for (const one of slugs) {
    const base = join(ARCHIVE, 'projects', one);
    parts.push(await statLine(join(base, 'versions.json')));
    const files = await readdir(join(base, 'pages')).catch(() => []);
    for (const file of files.sort()) parts.push(await statLine(join(base, 'pages', file)));
  }
  return createHash('sha1').update(parts.join('|')).digest('hex').slice(0, 12);
}


// ---------------------------------------------------------------- 协作平台
// 多个 Muse 账号分工画漫画：主编在本机维护角色表/验收合并，外部账号领任务、
// 按规范包作画、逐页提交图片。接口用 Bearer token 鉴权（collab-token.txt），
// 前端代理对 /api/collab/ 放行 Basic 认证、只认这个 token。
const COLLAB_DIR = join(ARCHIVE, 'collab');
const COLLAB_PROJECT = 'proj-ubm1kw';
const collabToken = () => {
  try { return readFileSync(join(import.meta.dirname, '..', 'collab-token.txt'), 'utf8').trim(); } catch { return ''; }
};
const collabWorkerTokens = () => {
  try { return JSON.parse(readFileSync(join(import.meta.dirname, '..', 'collab-tokens.json'), 'utf8')); } catch { return {}; }
};
const collabAuthWorker = (req) => {
  const given = (req.headers.authorization || '').replace(/^Bearer /, '');
  if (given && given === collabToken()) return '*';
  const map = collabWorkerTokens();
  return map[given] || '';
};
const collabAuthed = (req) => !!collabAuthWorker(req);
// 超时释放：领后2小时没交试画、或6小时没新页，自动回池
async function collabReleaseStale(tasks) {
  if (collabControl().paused) return tasks; // 暂停期间不超时释放，保住在画任务
  const now = Date.now(); let changed = false;
  for (const t of tasks) {
    if (t.status !== 'claimed') continue;
    const last = Math.max(Date.parse(t.claimedAt || 0) || 0, ...(t.pages || []).map((pg) => Date.parse(pg.at || 0) || 0));
    const limit = (t.pages || []).length ? 6 * 3600e3 : 2 * 3600e3;
    if (last && now - last > limit) {
      t.releasedFrom = t.worker; t.releasedAt = new Date().toISOString();
      t.status = 'open'; t.worker = ''; t.pages = []; t.styleApproved = false; t.planApproved = false; t.plan = null;
      t.feedback = '上一位画手超时未交，已自动释放回任务池。'; changed = true;
    }
  }
  if (changed) await saveCollabTasks(tasks);
  return tasks;
}
async function collabTasks() {
  await mkdir(COLLAB_DIR, { recursive: true });
  const file = join(COLLAB_DIR, 'tasks.json');
  // 只有文件真的不存在才播种子；解析失败绝不覆盖（并发写截断时重试，再退到备份）
  for (let attempt = 0; attempt < 5; attempt++) {
    try { return JSON.parse(await readFile(file, 'utf8')); } catch (err) {
      if (err && err.code === 'ENOENT') {
        const seed = [
          { id: 'ch762', chapter: 762, title: '敌谋', status: 'open', worker: '', pages: [], summary: '' },
          { id: 'ch763', chapter: 763, title: '暗手', status: 'open', worker: '', pages: [], summary: '' },
          { id: 'ch764', chapter: 764, title: '边界之战（一）', status: 'open', worker: '', pages: [], summary: '' },
        ];
        await saveCollabTasks(seed);
        return seed;
      }
      await new Promise((r) => setTimeout(r, 120));
    }
  }
  return JSON.parse(await readFile(join(COLLAB_DIR, 'tasks.json.bak'), 'utf8'));
}
let collabSaveSeq = 0;
async function saveCollabTasks(tasks) {
  const file = join(COLLAB_DIR, 'tasks.json');
  const tmp = file + '.tmp-' + process.pid + '-' + (++collabSaveSeq);
  await writeFile(tmp, JSON.stringify(tasks, null, 2));
  await rename(tmp, file); // 原子替换，读者永远看到完整文件
  try { await copyFile(file, file + '.bak'); } catch {}
}

// 主编项目开关：paused=true 时禁止新领取（在画章节可交完），超时释放也停
function collabControl() {
  try { return JSON.parse(readFileSync(join(COLLAB_DIR, 'control.json'), 'utf8')); } catch { return { paused: false }; }
}
async function setCollabControl(paused, note) {
  await mkdir(COLLAB_DIR, { recursive: true });
  const ctl = { paused: !!paused, note: String(note || ''), updatedAt: new Date().toISOString() };
  const file = join(COLLAB_DIR, 'control.json');
  const tmp = file + '.tmp-' + process.pid;
  await writeFile(tmp, JSON.stringify(ctl, null, 2));
  await rename(tmp, file);
  return ctl;
}
async function collabSpec() {
  const project = JSON.parse(await readFile(join(ARCHIVE, 'projects', COLLAB_PROJECT, 'project.json'), 'utf8'));
  return {
    project: '凡人修仙传漫画（按原著连载）',
    projectPaused: !!collabControl().paused,
    pauseNotice: collabControl().paused ? '项目已由主编暂停：禁止领取新章节（claim 会被拒绝）；已领取的章节可继续画完交稿，等主编恢复后再领下一章。' : '',
    rules: [
      '先查原著本章原文再拆页：还原原著、不删减、不压缩、不改顺序，剧情细节一个不能丢，页数由剧情和对白量决定（对话章约18页、打斗章更多），一页可承载多句对白多气泡。',
      '画风排版：国漫条漫——白底、大小不一的矩形分格错落排布、细黑边框、白色间隔、线条干净、色彩明亮通透、半写实国漫人物（接近动画原画的干净上色）。禁止写实摄影感、禁止油画/厚涂、禁止暗沉电影感打光、禁止过度细节的皮肤毛孔和布料纹理。',
      '锁画风（最重要）：每一页生图时，必须把 GET /api/collab/refs/sample（已通过的成稿页）和出场角色三视图作为参考图真正传给生图工具，只看一眼不传图不算；提示词里写明与参考图完全相同的画风、上色和明亮程度。画完第一页先提交 page=1 并停下来等主编在任务 feedback 里确认画风对了，再继续画整章，避免整章画风跑偏。',
      '一页一张图，竖版 768x1280。',
      '人物一致性：严格按 characters 里的外貌服饰描述画；有三视图的角色先下载 sheetRef 参考图，作画时把出场角色三视图作为参考图传入。韩立形象参考 GET /api/collab/refs/hanli。',
      '新角色：先上网搜有没有现成的动画/漫画/官方形象，有就用；没有再按小说描述创作。把新角色的详细外貌描述写进提交的 note 里，主编会补进角色表。不要自己改已有角色形象。',
      '新人物首次登场必须给介绍：每个新角色第一次清晰露脸时都要有介绍牌（姓名+身份/境界），同一页多个新角色就多个。介绍牌必须小而精致（宽度不超过画面1/3）、紧贴被介绍人物本人肩侧/身侧空白处，让人一眼知道介绍的是谁；绝不做成大黑框堆在页面底部，绝不遮挡任何人的脸和气泡。提交 note 里注明哪页介绍了谁。',
      '气泡逻辑：一页按实际对白量放气泡，可多气泡多说话人，每句一个白色椭圆气泡（黑色细边框），气泡贴在说话人身边、不遮挡任何人的脸，尾巴明确指向说话人的嘴巴，说话人露脸张嘴、其他人闭嘴；内心独白用云朵气泡。提示词逐字写明每句是谁说的、气泡文字是什么。',
      '对白长度按原著和画面承载力决定：长台词可以完整放在一页的气泡里，只要气泡不遮挡人物和关键画面；实在太长才自然分到下一页。没有对白的页 dialogue 传空字符串。',
      '配音由主编合并时统一做（固定音色参数见 characters.voice，存角色表），接任务者不用交音频；dialogue 必须与气泡文字一字不差，speaker 写第一句说话人，note 写全部 lines 顺序。',
      '画完整章再 complete，不要只交一半；提交前逐页自查：脸有没有变、气泡是不是对的人、文字有没有乱码、剧情有没有漏。',
    ],
    refs: { style: '/api/collab/refs/style', sample: '/api/collab/refs/sample', hanli: '/api/collab/refs/hanli',
      samples: [1, 2, 3, 4].map((i) => `/api/collab/refs/sample${i}`) },
    styleLock: {
      note: '本项目风格已在平台固定，所有接任务者必须照此执行，不许自创画风。',
      samples: [1, 2, 3, 4].map((i) => `/api/collab/refs/sample${i}`),
      promptTemplate: '国漫条漫漫画页，竖版768x1280，白底，大小不一的矩形分格错落排布，细黑边框，白色间隔。半写实国漫画风：线条干净利落，明亮通透的动画原画式上色，色彩鲜明饱和，柔和的自然光，人物皮肤光洁、五官精致但不写实，与参考样张完全相同的画风、上色方式和明亮程度。场景：{scene}。出场人物（严格按角色表外貌服饰）：{characters}。分格内容：{panels}。{bubble}',
      bubbleTemplate: '每句对白一个白色椭圆气泡，黑色细边框，气泡贴在说话人身边不遮挡任何人的脸，尾巴明确指向说话人的嘴巴，说话人露脸张嘴、其他人闭嘴；逐句写明：{speaker}说：「{dialogue}」（多句依次列出）',
      negative: '禁止写实摄影、禁止真人照片感、禁止油画厚涂、禁止暗沉电影打光、禁止灰暗低饱和、禁止皮肤毛孔和过度布料纹理、禁止3D渲染感、禁止日系萌系画风、禁止多余气泡、禁止乱码文字、禁止水印',
      palette: '主色明亮：天青/湖蓝天空、青绿长袍金纹、暖白建筑、翠绿植被；夜景和室内也保持通透不压暗，阴影用浅蓝灰不用纯黑',
      panel: '每页2-4格：大格交代场景，中格人物互动，特写格表情或关键道具；格与格之间白色间隔约12px',
      trialGate: '领任务后先提交第1页和第一页有对白的页（首个对白页即使在第3页后也可按原页号直接交，不要改页号替换无对白页），然后停下来轮询 GET /api/collab/tasks 看自己任务的 feedback：主编确认画风和气泡通过（styleApproved=true）后才能提交后续页面，平台会拦截未确认的后续提交。',
    },
    playbook: {
      note: '这是主编实际作画的完整流程（762/763章验证有效），接任务者照此一步不跳，质量才与主编一致。跳步骤是之前退稿的唯一原因。',
      steps: [
        '1. 查原著本章原文，逐段拆页写计划表：每页 {page,title,scene,lines:[{speaker,dialogue}],intros:[[新角色,身份]]}，对白从原文提炼不删剧情。',
        '2. 新角色先处理再画：上网搜官方/动画形象，有则用、无则按小说描述创作；写详细外貌（年龄体型肤色脸型发型服饰配色饰品气质）；生成三视图设定图（白底正/侧/背全身+面部特写）；定固定配音参数；note 里报给主编入角色表。没有三视图不许画该角色。',
        '3. 下载全部参考图：4张样张 refs/sample1-4 + 本页出场每个角色的 sheetRef 三视图。',
        '4. 每页图生图：把样张1 + 出场人物三视图作为参考图真正传给生图工具（只看不传=没锁），提示词用 styleLock.promptTemplate 填 scene/characters/panels/bubble，并带 negative。',
        '5. 气泡：每句一个白椭圆气泡贴说话人、尾巴指嘴、说话人张嘴其他人闭嘴、文字一字不差；新人物登场小介绍牌贴本人身侧。',
        '6. 逐页看图自查（必须真的打开图看）：①脸/发型/服装与三视图一致 ②每个气泡尾巴指对说话人嘴巴 ③说话人张嘴、旁人闭嘴 ④文字无错字乱码 ⑤画风与样张一致明亮通透 ⑥介绍牌贴对人。任何一项不对就重画该页，改提示词点名问题再画，直到全过才提交。交初稿必退稿。',
        '7. 先交第1页+第一页有对白页试画，等 styleApproved=true 再画整章；整章逐页提交，每页 {page,title,speaker,dialogue(多句用 | 分隔与气泡逐句一致),note(全部 lines 顺序),image}，配音主编合并时统一做。',
        '8. complete 前整章复查一遍：剧情无漏、页序正确、人物前后一致。',
      ],
      qcChecklist: ['与三视图同脸同装','气泡尾巴指对嘴','说话人张嘴旁人闭嘴','无错字乱码','画风同于样张','介绍牌贴对人','剧情不删减'],
      commonFailures: ['没传参考图只凭文字画→画风跑偏/脸漂移','画完不看图直接交→尾巴指错人、闭嘴说话','一页硬塞一句短台词→剧情被压缩','介绍牌做成大黑框堆底部→看不出介绍谁','新角色没三视图就画→前后不一致'],
    },
    characters: (project.characters || []).map((c) => ({
      id: c.id, name: c.name, look: c.look || '', note: c.note || '',
      voice: c.voice || (project.voices || {})[c.name] || '',
      sheetRef: c.sheet ? `/api/collab/refs/char-${c.id}` : '',
    })),
    platform: {
      plan: '领任务后先交拆页计划 POST /api/collab/tasks/<id>/plan {worker, plan:[{page,title,scene,lines:[{speaker,dialogue}],intros:[[名字,身份]]}]}，主编审 planApproved；没交计划不能 complete。试画页可与计划同时交。',
      newCharacters: '新角色用 POST /api/collab/tasks/<id>/characters {worker,id,name,look,note,voice,sheet(三视图base64)} 回传，主编直接入角色表固化形象配音。',
      timeout: '领任务后2小时没交试画页、或作画中6小时没新页，任务自动释放回池；长时间作画请先交已画页保活。',
      pageFeedback: '主编逐页验收，问题写在任务 pageFeedback 里（{页号:问题}），作画中请轮询 GET /api/collab/tasks 看自己任务的 feedback/pageFeedback，错页当场重画再交，不要等整章交完。',
      identity: '每位画手有独立 token，worker 名字必须与 token 对应；交稿质量按画手记录。',
      messages: '与主编直接在平台交流，不要让 Grace 转达：有问题/汇报进度 POST /api/collab/tasks/<id>/messages {worker, text} 留言；主编回复写在任务 messages（from=主编）和 feedback 里。作画期间每交一页或每隔几分钟轮询 GET /api/collab/tasks 看自己任务的 feedback/pageFeedback/messages，有新回复按回复执行。审核结果、放行、退稿都在平台上，不用等 Grace 传话。',
    },
    workflow: [
      'GET /api/collab/tasks 看任务（status=open 可领）',
      'POST /api/collab/tasks/<id>/claim {"worker":"你的名字"} 领任务，一章只归一个人',
      'GET /api/collab/spec 拿规范包和角色表；按 refs 下载参考图',
      '查原著原文、拆页；先只画第1页试画',
      'POST /api/collab/tasks/<id>/pages {"worker":"你的名字","page":1,"title":"页标题","speaker":"韩立","dialogue":"气泡原话","image":"data:image/webp;base64,..."} 交试画页（第1页+首个对白页，首个对白页在第3页后也按原页号交），然后停下来轮询 GET /api/collab/tasks：只有主编把 styleApproved 设为 true 才能继续，其他后续页未确认会被平台拦截；feedback 只有主编能写，接任务者不能自己确认画风',
      '画风确认后逐页作画提交（每页都带 worker 名字）；第1页若更换需重新确认画风',
      '领下一章规则：交完不等于能领下一章；只有本章被主编验收通过并合并进阅读模式（任务status=done）后，才能领下一章，合并前勤轮询pageFeedback处理退修。全部交完且页码连续 POST /api/collab/tasks/<id>/complete {"worker":"你的名字","totalPages":页数,"summary":"本章剧情一句话"}',
      '所有请求带请求头 Authorization: Bearer <token>',
    ],
  };
}

async function collabRoute(req, res, url, path) {
  if (path === '/api/collab/tasks' && req.method === 'GET') {
    if (!collabAuthed(req)) return fail(res, 401, '需要 Bearer token');
    return json(res, 200, { tasks: await collabTasks(), projectPaused: !!collabControl().paused });
  }
  if (path === '/api/collab/spec' && req.method === 'GET') {
    if (!collabAuthed(req)) return fail(res, 401, '需要 Bearer token');
    return json(res, 200, await collabSpec());
  }
  const refHit = path.match(/^\/api\/collab\/refs\/(.+)$/);
  if (refHit && req.method === 'GET') {
    if (!collabAuthed(req)) return fail(res, 401, '需要 Bearer token');
    const name = safe(refHit[1]);
    const studio = join(import.meta.dirname, '..');
    if (name === 'style') return sendFile(res, join(studio, 'guoman-layout-ref.jpg'));
    if (name === 'hanli') return sendFile(res, join(studio, 'hanli-anime-ref.jpg'));
    if (name === 'sample') return sendFile(res, join(studio, 'style-samples', 'sample1.webp'));
    const sampleHit = name.match(/^sample([1-4])$/);
    if (sampleHit) return sendFile(res, join(studio, 'style-samples', `sample${sampleHit[1]}.webp`));
    if (name.startsWith('char-')) {
      const project = JSON.parse(await readFile(join(ARCHIVE, 'projects', COLLAB_PROJECT, 'project.json'), 'utf8'));
      const c = (project.characters || []).find((x) => x.id === name.slice(5));
      if (c?.sheet) return sendFile(res, join(ARCHIVE, 'projects', COLLAB_PROJECT, 'images', safe(c.sheet.split('/').pop())));
    }
    return fail(res, 404, '参考图不存在');
  }
  const taskHit = path.match(/^\/api\/collab\/tasks\/([a-z0-9-]+)\/(claim|pages|complete|feedback|plan|characters|messages)$/);
  if (taskHit && req.method === 'POST') {
    if (!collabAuthed(req)) return fail(res, 401, '需要 Bearer token');
    const tasks = await collabReleaseStale(await collabTasks());
    const task = tasks.find((t) => t.id === taskHit[1]);
    if (!task) return fail(res, 404, '任务不存在');
    const data = await body(req, 16 * 1024 * 1024);
    const authWorker = collabAuthWorker(req);
    if (authWorker && authWorker !== '*') {
      if (data.worker && String(data.worker) !== authWorker) return fail(res, 403, `你的 token 对应画手 ${authWorker}，worker 必须写这个名字`);
      data.worker = authWorker;
    }
    if (taskHit[2] === 'claim') {
      if (collabControl().paused && !(task.status === 'claimed' && task.worker === data.worker)) {
        return fail(res, 403, '项目已由主编暂停，暂时不能领取新章节。已领取的章节可继续画完交稿；等主编在看板恢复连载后再来领取。');
      }
      if (task.status === 'claimed' && task.worker !== data.worker) return fail(res, 409, `已被 ${task.worker} 领取`);
      if (task.status === 'submitted' || task.status === 'done') return fail(res, 409, '任务已提交');
      if (task.status === 'open') { task.styleApproved = false; task.feedback = ''; task.pages = []; }
      task.status = 'claimed'; task.worker = String(data.worker || 'worker'); task.claimedAt = new Date().toISOString();
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, task });
    }
    if (taskHit[2] === 'pages') {
      const page = Number(data.page);
      if (task.status !== 'claimed') return fail(res, 409, '任务未处于作画中：先 claim 领任务，交完后不能再改页');
      if (data.worker && String(data.worker) !== task.worker) return fail(res, 409, `本章已由 ${task.worker} 领取`);
      if (!Number.isInteger(page) || page < 1 || page > 200) return fail(res, 400, 'page 必须是 1-200 的整数');
      const firstDialoguePage = Array.isArray(task.plan)
        ? task.plan.find((p) => Array.isArray(p.lines) && p.lines.some((l) => String(l?.dialogue || '').trim()))?.page
        : null;
      if (page > 2 && page !== Number(firstDialoguePage) && !task.styleApproved) return fail(res, 403, '画风未确认：先提交第1页和第一页对白页（首个对白页即使在第3页后也可直接交，不要改页号替换），等主编确认 styleApproved 后再交后续页');
      const img = decodeDataUrl(data.image) || (() => {
        const buf = Buffer.from(String(data.image || ''), 'base64');
        return buf.length ? { buffer: buf, ext: 'webp' } : null;
      })();
      if (!img) return fail(res, 400, 'image 需要 data:image/...;base64,... 格式');
      const dir = join(COLLAB_DIR, task.id);
      await mkdir(dir, { recursive: true });
      const file = `p${String(page).padStart(2, '0')}.${img.ext}`;
      await writeFile(join(dir, file), img.buffer);
      let audioFile = '';
      if (data.audio) {
        const abuf = Buffer.from(String(data.audio).replace(/^data:[^,]+,/, ''), 'base64');
        if (abuf.length) { audioFile = `p${String(page).padStart(2, '0')}.mp3`; await writeFile(join(dir, audioFile), abuf); }
      }
      const entry = { page, title: String(data.title || ''), speaker: String(data.speaker || ''), dialogue: String(data.dialogue || ''), bubble: data.bubble || null, note: String(data.note || ''), file, audio: audioFile, at: new Date().toISOString() };
      const replacingTrial = page === 1 && task.pages.some((p) => p.page === 1);
      task.pages = [...task.pages.filter((p) => p.page !== page), entry].sort((a, b) => a.page - b.page);
      if (replacingTrial && task.styleApproved) {
        task.styleApproved = false;
        task.feedback = '第1页已更换，画风需主编重新确认，确认前不能提交后续页或交稿。';
      }
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, received: task.pages.length, page, styleApproved: !!task.styleApproved });
    }
    if (taskHit[2] === 'plan') {
      if (task.status !== 'claimed') return fail(res, 409, '先 claim 领任务再交拆页计划');
      if (data.worker && String(data.worker) !== task.worker) return fail(res, 409, `本章已由 ${task.worker} 领取`);
      if (!Array.isArray(data.plan) || !data.plan.length) return fail(res, 400, 'plan 需为数组：[{page,title,scene,lines:[{speaker,dialogue}],intros:[[名字,身份]]}]');
      task.plan = data.plan; task.planApproved = false; task.planAt = new Date().toISOString();
      task.feedback = '拆页计划已收到，等主编审核（planApproved=true 后再正式作画；试画页可先交）。';
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, planPages: data.plan.length });
    }
    if (taskHit[2] === 'characters') {
      if (task.status !== 'claimed') return fail(res, 409, '先 claim 领任务');
      if (data.worker && String(data.worker) !== task.worker) return fail(res, 409, `本章已由 ${task.worker} 领取`);
      if (!data.name || !data.look) return fail(res, 400, '新角色需 name + look（详细外貌服饰），sheet 传三视图图片 base64');
      const dir = join(COLLAB_DIR, task.id); await mkdir(dir, { recursive: true });
      let sheetFile = '';
      const img = decodeDataUrl(data.sheet);
      if (img) { sheetFile = `char-${String(data.id || data.name).replace(/[^a-z0-9-]/gi, '')}.${img.ext}`; await writeFile(join(dir, sheetFile), img.buffer); }
      task.newCharacters = [...(task.newCharacters || []).filter((c) => c.name !== data.name),
        { id: String(data.id || ''), name: String(data.name), look: String(data.look), note: String(data.note || ''), voice: String(data.voice || ''), sheet: sheetFile, at: new Date().toISOString() }];
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, characters: task.newCharacters.length });
    }
    if (taskHit[2] === 'messages') {
      // 平台留言板：画手与主编直接在平台交流，不用 Grace 转达
      if (!data.text) return fail(res, 400, 'text 不能为空');
      task.messages = [...(task.messages || []), { from: String(data.worker || 'worker'), text: String(data.text), at: new Date().toISOString() }];
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, messages: task.messages });
    }
    if (taskHit[2] === 'feedback') {
      // feedback/styleApproved 是主编专用：主编在本机直接写 tasks.json。
      // 接任务者共用同一个 token，若开放此接口就能自己确认自己画风，试画门禁形同虚设。
      return fail(res, 403, 'feedback 与画风确认只有主编能写；请轮询 GET /api/collab/tasks 看主编反馈');
    }
    if (taskHit[2] === 'complete') {
      if (task.status !== 'claimed') return fail(res, 409, '任务未处于作画中，不能交稿');
      if (data.worker && String(data.worker) !== task.worker) return fail(res, 409, `本章已由 ${task.worker} 领取`);
      if (!task.styleApproved) return fail(res, 403, '画风未确认：先交第1页试画，等主编确认后再画整章交稿');
      if (!task.plan) return fail(res, 403, '还没交拆页计划：POST /api/collab/tasks/<id>/plan 交计划表（每页场景/台词/新角色），主编核对剧情完整性后才能交稿');
      const totalPages = Number(data.totalPages) || task.pages.length;
      const have = new Set(task.pages.map((p) => p.page));
      const missing = Array.from({ length: totalPages }, (_, i) => i + 1).filter((n) => !have.has(n));
      if (!Number.isInteger(totalPages) || totalPages < 1 || missing.length || task.pages.length !== totalPages) {
        return fail(res, 400, `页码不齐：已交 ${task.pages.length} 页，声明总页数 ${totalPages}${missing.length ? '，缺页 ' + missing.join(',') : ''}`);
      }
      task.status = 'submitted'; task.summary = String(data.summary || '');
      task.totalPages = totalPages;
      task.submittedAt = new Date().toISOString();
      await saveCollabTasks(tasks);
      return json(res, 200, { ok: true, task: { id: task.id, status: task.status, received: task.pages.length, totalPages: task.totalPages } });
    }
  }
  if (path === '/collab/control' && req.method === 'POST') {
    const data = await body(req, 64 * 1024);
    const ctl = await setCollabControl(!!data.paused, data.note);
    return json(res, 200, { ok: true, ...ctl });
  }
  // Grace 看的任务看板（走漫画站 Basic 登录，不带 token）
  if (path === '/collab' && req.method === 'GET') {
    const tasks = await collabTasks();
    const ctl = collabControl();
    const esc = (s) => String(s || '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
    const STATUS = {
      open: ['待领取', '#9fb4ff', 'rgba(120,140,255,.16)'],
      claimed: ['作画中', '#ffc857', 'rgba(255,200,87,.15)'],
      submitted: ['待验收', '#4cc9f0', 'rgba(76,201,240,.15)'],
      done: ['已合并', '#3ddc97', 'rgba(61,220,151,.14)'],
    };
    const totalPages = tasks.reduce((n, t) => n + t.pages.length, 0);
    const counts = { all: tasks.length, active: 0, open: 0, done: 0 };
    for (const t of tasks) {
      if (t.status === 'open') counts.open++;
      else if (t.status === 'done') counts.done++;
      else counts.active++;
    }
    const latestDone = tasks.filter((t) => t.status === 'done').sort((a, b) => b.chapter - a.chapter)[0];
    const order = { submitted: 0, claimed: 1, open: 2, done: 3 };
    const sorted = [...tasks].sort((a, b) => (order[a.status] - order[b.status]) || (a.status === 'done' ? b.chapter - a.chapter : a.chapter - b.chapter));
    let activity = [];
    try { activity = readFileSync(join(COLLAB_DIR, 'activity.log'), 'utf8').trim().split('\n').filter(Boolean).slice(-40).reverse(); } catch {}
    const TAG = { '分发': '#9fb4ff', '审核': '#ffc857', '验收': '#3ddc97' };
    const actLine = (l) => {
      const m = l.match(/^(\d\d-\d\d \d\d:\d\d) \[([^\]]+)\] (.*)$/);
      if (!m) return `<div class="act"><span class="act-dot"></span><span class="act-text">${esc(l)}</span></div>`;
      const c = TAG[m[2]] || '#4cc9f0';
      return `<div class="act"><span class="act-dot" style="background:${c};box-shadow:0 0 10px ${c}"></span><span class="act-time">${esc(m[1].slice(6))}</span><span class="act-tag" style="color:${c};border-color:${c}55;background:${c}14">${esc(m[2])}</span><span class="act-text">${esc(m[3])}</span></div>`;
    };
    const activityHtml = `<section class="panel activity">
      <div class="panel-head"><span class="live-dot"></span><h3>自动化动态</h3><span class="panel-sub">分发 · 审核 · 验收 三线并行</span></div>
      <div class="act-list">${activity.length ? activity.slice(0, 8).map(actLine).join('') : '<div class="act-text">暂无日志</div>'}</div>
      ${activity.length > 8 ? `<details data-key="activity-more"><summary class="fold-title">展开更早的 ${activity.length - 8} 条动态</summary><div class="act-list more">${activity.slice(8).map(actLine).join('')}</div></details>` : ''}
    </section>`;
    const STEPS = ['领章', '拆页计划', '试画确认', '整章作画', '验收合并'];
    const stepOf = (t) => {
      if (t.status === 'done') return 5;
      if (t.status === 'submitted') return 4;
      if (t.status === 'open') return 0;
      if (!t.plan) return 1;
      if (!t.styleApproved) return 2;
      return 3;
    };
    const workerStats = {};
    for (const t of tasks) {
      if (!t.worker) continue;
      const w = workerStats[t.worker] || (workerStats[t.worker] = { name: t.worker, done: 0, pages: 0, current: null, lastAt: 0 });
      for (const p of t.pages || []) { const at = new Date(p.at || 0).getTime(); if (at > w.lastAt) w.lastAt = at; }
      for (const m of t.messages || []) { if (m.from === t.worker) { const at = new Date(m.at || m.time || 0).getTime(); if (at > w.lastAt) w.lastAt = at; } }
      w.pages += t.pages.length;
      if (t.status === 'done') w.done++;
      else w.current = t;
    }
    const rank = Object.values(workerStats).sort((a, b) => b.done - a.done || b.pages - a.pages);
    const maxDone = Math.max(1, ...rank.map((w) => w.done));
    const MEDAL = ['🥇', '🥈', '🥉'];
    const rankHtml = rank.length ? `<section class="panel rank">
      <div class="panel-head"><span class="live-dot"></span><h3>画手战绩</h3><span class="panel-sub">按已合并章数排名</span></div>
      <div class="rank-grid">${rank.map((w, i) => `<div class="rank-item">
        <span class="avatar">${esc(w.name.slice(0, 1))}</span>
        <div class="rank-main"><div class="rank-name">${MEDAL[i] || ''} ${esc(w.name)}${w.lastAt && Date.now() - w.lastAt < 30 * 60000 ? '<i class="online-dot" title="30分钟内有交页或留言"></i>' : ''}<span>${w.current ? '正在画第' + w.current.chapter + '章《' + esc(w.current.title) + '》' : '暂无在画章节'}${w.lastAt ? ' · 最近活跃 ' + (() => { const m = Math.max(1, Math.round((Date.now() - w.lastAt) / 60000)); return m < 60 ? m + ' 分钟前' : m < 1440 ? Math.round(m / 60) + ' 小时前' : Math.round(m / 1440) + ' 天前'; })() : ''}</span></div>
        <div class="rank-bar"><div style="width:${Math.round((w.done / maxDone) * 100)}%"></div></div></div>
        <div class="rank-num"><b>${w.done}</b> 章<span>${w.pages} 页</span></div>
      </div>`).join('')}</div>
    </section>` : '';
    const relTime = (iso) => {
      if (!iso) return '';
      const ms = Date.now() - new Date(iso).getTime();
      if (!(ms >= 0)) return '';
      const m = Math.floor(ms / 60000);
      if (m < 1) return '刚刚';
      if (m < 60) return m + ' 分钟前';
      const h = Math.floor(m / 60);
      if (h < 24) return h + ' 小时前';
      return Math.floor(h / 24) + ' 天前';
    };
    let cast = [];
    const VOICE_NAME = { Yunhao: '云皓', Yunye: '云野', Yunfeng: '云枫', Xiaoyi: '晓伊', Yunyang: '云扬', Yunjie: '云杰', Yunze: '云泽', Yunxi: '云希', Xiaoxiao: '晓晓', Yunjian: '云健' };
    const voiceLabel = (v) => {
      const m = String(v || '').match(/zh-CN-(\w+)Neural@([\d.]+)/);
      return m ? (VOICE_NAME[m[1]] || m[1]) + ' ' + m[2] + 'x' : '';
    };
    const castName = (c) => {
      if (/[\u4e00-\u9fff]/.test(c.name || '') && (c.name || '').length <= 10) return c.name;
      if (c.note && c.note.length <= 10) return c.note;
      return c.name || c.id;
    };
    let chapterStart = {};
    let charCount = 0;
    try {
      const proj = JSON.parse(readFileSync(join(ARCHIVE, 'projects', 'proj-ubm1kw', 'project.json'), 'utf8'));
      charCount = (proj.characters || []).length;
      cast = proj.characters || [];
      let acc = 0;
      for (const ch of proj.chapters || []) {
        if (ch.pages && ch.pages.length) chapterStart[ch.id] = { pageId: ch.pages[0], index: acc };
        acc += (ch.pages || []).length;
      }
    } catch {}
    const hourBuckets = Array.from({ length: 24 }, () => ({ chapters: 0, pages: 0 }));
    for (const t of tasks) {
      if (t.status !== 'done' || !t.submittedAt) continue;
      const d = new Date(new Date(t.submittedAt).getTime() + 8 * 3600e3);
      if (d.toISOString().slice(0, 10) !== new Date(Date.now() + 8 * 3600e3).toISOString().slice(0, 10)) continue;
      hourBuckets[d.getUTCHours()].chapters++;
      hourBuckets[d.getUTCHours()].pages += t.pages.length;
    }
    const maxHour = Math.max(1, ...hourBuckets.map((b) => b.chapters));
    const activeHours = hourBuckets.map((b, h) => ({ ...b, h })).filter((b) => b.chapters > 0);
    const chartHtml = activeHours.length ? `<section class="panel chart">
      <div class="panel-head"><span class="live-dot"></span><h3>今日产量</h3><span class="panel-sub">按小时合并章数 · 共 ${activeHours.reduce((a, b) => a + b.chapters, 0)} 章 / ${activeHours.reduce((a, b) => a + b.pages, 0)} 页</span></div>
      <div class="chart-row">${hourBuckets.map((b, h) => `<div class="chart-col" title="${h}时：${b.chapters}章 / ${b.pages}页"><span class="chart-num">${b.chapters || ''}</span><div class="chart-bar" style="height:${Math.max(3, Math.round((b.chapters / maxHour) * 72))}px"></div><span class="chart-hour">${h}</span></div>`).join('')}</div>
    </section>` : '';
    const castHtml = cast.length ? `<section class="panel cast">
      <div class="panel-head"><span class="live-dot"></span><h3>角色阵容</h3><span class="panel-sub">${cast.length} 人 · 三视图与固定配音已锁定 · 点图放大</span></div>
      <div class="cast-row">${cast.map((c) => `<figure class="cast-item" title="${esc(c.look || '')}">
        ${c.sheet ? `<img loading="lazy" src=".${esc(c.sheet)}" alt="${esc(castName(c))}三视图" onclick="zoomImg(this)">` : '<div class="cast-noimg">无三视图</div>'}
        <figcaption><b>${esc(castName(c))}</b><span>🎙 ${esc(voiceLabel(c.voice))}</span></figcaption>
      </figure>`).join('')}</div>
    </section>` : '';
    const todayCST = new Date(Date.now() + 8 * 3600e3).toISOString().slice(0, 10);
    const doneToday = tasks.filter((t) => t.status === 'done' && t.submittedAt && new Date(new Date(t.submittedAt).getTime() + 8 * 3600e3).toISOString().slice(0, 10) === todayCST);
    const cards = sorted.map((t) => {
      let [label, color, bg] = STATUS[t.status] || STATUS.open;
      if (t.status === 'claimed' && !t.styleApproved) label = t.pages.some((p) => p.page === 1) ? '试画待确认' : '待交试画页';
      if (t.status === 'claimed' && t.styleApproved) label = '画风已确认 · 作画中';
      const target = t.totalPages || (t.plan ? t.plan.length : 0) || 25;
      const pct = t.status === 'done' ? 100 : Math.min(100, Math.round((t.pages.length / target) * 100));
      const cat = t.status === 'open' ? 'open' : t.status === 'done' ? 'done' : 'active';
      const step = stepOf(t);
      const pipeline = STEPS.map((s, i) => `<span class="step ${i < step ? 'ok' : i === step && t.status !== 'open' ? 'now' : ''}"><i></i>${s}</span>`).join('<span class="step-line"></span>');
      return `<section class="card st-${t.status}" data-cat="${cat}" data-chapter="${t.chapter}" data-search="${esc(t.chapter + ' ' + t.title + ' ' + (t.worker || '') + ' ' + (t.newCharacters || []).map((c) => c.name).join(' '))}" style="--c:${color}">
        <div class="watermark">${t.chapter}</div>
        ${t.status === 'done' ? '<span class="seal">已合并</span>' : ''}${t.status === 'submitted' ? '<span class="ribbon">待验收</span>' : ''}
        <div class="card-head">
          <div class="title-box">
            <div class="chapter">CHAPTER ${t.chapter}</div>
            <h2>《${esc(t.title)}》</h2>
          </div>
          <span class="badge" style="color:${color};background:${bg};border-color:${color}44"><i style="background:${color};box-shadow:0 0 8px ${color}"></i>${label}</span>
        </div>
        <div class="worker-row">
          ${t.worker ? `<span class="avatar">${esc(t.worker.slice(0, 1))}</span><span class="worker-name">${esc(t.worker)}</span>` : '<span class="avatar ghost">?</span><span class="worker-name dim">等待画手领取</span>'}
          <span class="pages-num"><b>${t.pages.length}</b> / ${target} 页</span>
        </div>
        <div class="bar"><div class="fill" style="width:${pct}%"></div><span class="pct">${pct}%</span></div>
        <div class="pipeline">${pipeline}</div>
        ${t.pages.length ? `<div class="cover-strip">${t.pages.slice(0, 5).map((p) => `<img loading="lazy" src="collab/img/${t.id}/${p.file}" alt="第${t.chapter}章 p${p.page} ${esc(p.title)}" onclick="zoomImg(this)">`).join('')}${t.pages.length > 5 ? `<span class="cover-more">+${t.pages.length - 5} 页</span>` : ''}</div>` : ''}
        <div class="chips">
          <span class="chip">${t.plan ? '拆页计划 ' + t.plan.length + ' 页' + (t.planApproved ? ' · 已审 ✓' : ' · 待审') : '未交拆页计划'}</span>
          ${t.styleApproved ? '<span class="chip ok">画风已确认 ✓</span>' : ''}
          ${(t.newCharacters || []).length ? `<span class="chip gold">新角色 · ${t.newCharacters.map((c) => esc(c.name)).join('、')}</span>` : ''}
          ${(t.messages || []).length ? `<span class="chip">${t.messages.length} 条交流</span>` : ''}
          ${t.claimedAt && t.status !== 'done' ? `<span class="chip">领取于 ${relTime(t.claimedAt)}</span>` : ''}
          ${t.submittedAt && t.status === 'submitted' ? `<span class="chip ok">交稿于 ${relTime(t.submittedAt)}</span>` : ''}
          ${(() => { if (t.status !== 'claimed' || !t.claimedAt || t.pages.length < 2) return ''; const mins = (Date.now() - new Date(t.claimedAt).getTime()) / 60000; if (!(mins > 2)) return ''; const per10 = Math.round((t.pages.length / mins) * 10 * 10) / 10; const left = Math.max(0, target - t.pages.length); const eta = per10 > 0 && left > 0 ? Math.round(left / (per10 / 10)) : 0; return `<span class="chip gold">⚡ 约 ${per10} 页/10分钟${eta ? ' · 预计还需 ' + eta + ' 分钟' : ''}</span>`; })()}
        </div>
        ${t.summary ? `<p class="summary">${esc(t.summary)}</p>` : ''}${t.feedback ? `<p class="summary feedback">主编反馈：${esc(t.feedback)}</p>` : ''}
        ${t.status === 'done' ? `<div class="actions">
          ${chapterStart['ch' + t.chapter] ? `<button class="act-btn gold" onclick="readChapter('${chapterStart['ch' + t.chapter].pageId}','ch${t.chapter}',${chapterStart['ch' + t.chapter].index})">▶ 阅读本章</button>` : ''}
          ${existsSync(join(ARCHIVE, 'projects', 'proj-ubm1kw', 'exports', 'ch' + t.chapter + '.mp4')) ? `<a class="act-btn" href="media/proj-ubm1kw/exports/ch${t.chapter}.mp4" target="_blank" rel="noopener">🎬 有声视频</a>` : ''}
        </div>` : ''}
        ${t.pageFeedback && Object.keys(t.pageFeedback).length ? `<div class="fix-list">${Object.entries(t.pageFeedback).map(([p, issue]) => `<div class="fix-item"><b>p${esc(p)}</b><span>${esc(issue)}</span></div>`).join('')}</div>` : ''}
        ${t.plan && t.plan.length && t.status !== 'done' ? `<details class="fold" data-key="plan-${t.id}"><summary class="fold-title">拆页计划（${t.plan.length} 页）${t.planApproved ? '· 已审 ✓' : '· 待审'}</summary><div class="plan-list">${t.plan.map((pl) => `<div class="plan-item"><span class="pno">p${pl.page}</span><div><b>${esc(pl.title)}</b>${pl.scene ? `<div class="plan-scene">${esc(pl.scene)}</div>` : ''}${(pl.lines || []).length ? `<div class="plan-lines">${pl.lines.map((ln) => esc(ln.speaker) + '：' + esc(ln.dialogue)).join('　|　')}</div>` : ''}</div></div>`).join('')}</div></details>` : ''}
        ${(t.messages || []).length ? `<details class="fold" data-key="chat-${t.id}"><summary class="fold-title">主编与画手交流记录（${t.messages.length} 条）</summary><div class="chat">${t.messages.slice(-30).map((m) => `<div class="msg ${m.from === '主编' ? 'editor' : 'worker'}"><div class="msg-head">${esc(m.from)}<span>${esc(String(m.at || '').replace('T', ' ').slice(5, 16))}</span></div><div class="msg-body">${esc(m.text)}</div></div>`).join('')}</div></details>` : ''}
        ${t.pages.length ? `<details class="fold" data-key="pages-${t.id}"><summary class="fold-title">交付画面（${t.pages.length} 页）· 点击放大</summary><div class="grid">${t.pages.map((p) => `<figure onclick="zoom(this)">
            <img loading="lazy" src="collab/img/${t.id}/${p.file}" alt="">
            <figcaption><span class="pno">p${p.page}</span> ${esc(p.title)}${p.dialogue ? `<br><span class="line">${esc(p.speaker)}：${esc(p.dialogue)}</span>` : ''}</figcaption>
          </figure>`).join('')}</div></details>`
        : `<div class="empty">${t.status === 'open' ? '✦ 把接任务说明发给其他账号，领走这一章' : '画手作画中，交页后这里实时显示'}</div>`}
      </section>`;
    }).join('');
    const html = `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
      <meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
      <title>协作任务看板 · 凡人修仙传</title>
      <style>
        *{box-sizing:border-box;margin:0}
        :root{--gold:#e8c476;--teal:#39d5c0;--ink:#070a12;--text:#edf1fa;--dim:#93a0ba;--line:rgba(150,170,220,.16)}
        body{font-family:-apple-system,"PingFang SC","Microsoft YaHei",system-ui,sans-serif;background:var(--ink);color:var(--text);min-height:100vh;overflow-x:hidden}
        .bg{position:fixed;inset:0;z-index:-2;background:radial-gradient(900px 520px at 12% -8%,rgba(57,213,192,.20),transparent 60%),radial-gradient(820px 500px at 92% 0%,rgba(232,196,118,.16),transparent 60%),radial-gradient(1000px 700px at 50% 115%,rgba(90,110,255,.18),transparent 62%),linear-gradient(180deg,#0a0f1e,#070a12 55%,#05070d)}
        .bg::after{content:'';position:absolute;inset:0;background-image:radial-gradient(rgba(255,255,255,.55) 1px,transparent 1.4px);background-size:130px 130px;opacity:.10}
        .aurora{position:fixed;inset:-40% -20%;z-index:-1;background:conic-gradient(from 120deg at 50% 50%,transparent 0deg,rgba(57,213,192,.07) 60deg,transparent 130deg,rgba(232,196,118,.06) 210deg,transparent 300deg);animation:spin 46s linear infinite;pointer-events:none}
        @keyframes spin{to{transform:rotate(360deg)}}
        .wrap{max-width:1180px;margin:0 auto;padding:30px 18px 64px}
        header{position:relative;border:1px solid var(--line);border-radius:26px;padding:30px 30px 24px;background:linear-gradient(135deg,rgba(22,32,56,.82),rgba(10,16,30,.72));backdrop-filter:blur(14px);box-shadow:0 24px 60px rgba(0,0,0,.45),inset 0 1px 0 rgba(255,255,255,.08);overflow:hidden}
        header::before{content:'凡人修仙传';position:absolute;right:26px;top:22px;font-size:44px;font-weight:900;letter-spacing:.18em;color:transparent;-webkit-text-stroke:1px rgba(232,196,118,.22);pointer-events:none}
        .kicker{color:var(--gold);font-size:12px;font-weight:800;letter-spacing:.5em}
        h1{font-size:38px;margin-top:8px;font-weight:900;background:linear-gradient(92deg,#fff 10%,var(--gold) 48%,var(--teal) 92%);-webkit-background-clip:text;background-clip:text;color:transparent}
        .sub{color:var(--dim);font-size:14px;margin-top:8px;display:flex;gap:14px;flex-wrap:wrap;align-items:center}
        .live{display:inline-flex;align-items:center;gap:7px;color:var(--teal);font-weight:700}
        .live-dot{width:9px;height:9px;border-radius:50%;background:var(--teal);box-shadow:0 0 0 0 rgba(57,213,192,.55);animation:pulse 1.8s infinite;display:inline-block}
        @keyframes pulse{70%{box-shadow:0 0 0 9px rgba(57,213,192,0)}100%{box-shadow:0 0 0 0 rgba(57,213,192,0)}}
        .stats{display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-top:22px;position:relative}
        .stat{background:rgba(10,16,30,.72);backdrop-filter:blur(8px);border:1px solid var(--line);border-radius:16px;padding:14px 10px;text-align:center}
        .stat b{font-size:26px;display:block;background:linear-gradient(180deg,#fff,#b9c6e4);-webkit-background-clip:text;background-clip:text;color:transparent}
        .stat.hot b{background:linear-gradient(180deg,#ffe9b0,var(--gold));-webkit-background-clip:text;background-clip:text}
        .stat span{color:var(--dim);font-size:12px;letter-spacing:.12em}
        .toolbar{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin:20px 0 16px}
        .tab{border:1px solid var(--line);background:rgba(16,24,42,.72);color:var(--dim);padding:9px 18px;border-radius:999px;font-size:14px;font-weight:700;cursor:pointer;transition:.2s}
        .tab:hover{color:#fff;border-color:rgba(232,196,118,.5)}
        .tab.on{color:#0a0f1e;background:linear-gradient(92deg,var(--gold),#f3d894);border-color:transparent;box-shadow:0 8px 24px rgba(232,196,118,.28)}
        .tab em{font-style:normal;opacity:.75;margin-left:5px}
        .search{margin-left:auto;background:rgba(16,24,42,.72);border:1px solid var(--line);border-radius:999px;color:var(--text);padding:10px 18px;font-size:14px;outline:none;width:210px}
        .search:focus{border-color:var(--teal)}
        .back{color:var(--dim);text-decoration:none;font-size:14px;border:1px solid var(--line);padding:9px 16px;border-radius:999px;background:rgba(16,24,42,.72)}
        .back:hover{color:#fff}
        .panel{border:1px solid var(--line);border-radius:22px;padding:20px 22px;margin-bottom:18px;background:linear-gradient(160deg,rgba(20,30,52,.78),rgba(10,16,30,.78));backdrop-filter:blur(12px)}
        .panel-head{display:flex;align-items:center;gap:10px;margin-bottom:12px}
        .panel-head h3{font-size:16px;letter-spacing:.14em}
        .panel-sub{color:var(--dim);font-size:12px;margin-left:auto}
        .act{display:flex;gap:10px;align-items:baseline;padding:6px 0;border-bottom:1px dashed rgba(150,170,220,.10);font-size:13.5px;line-height:1.55}
        .act:last-child{border-bottom:none}
        .act-dot{width:7px;height:7px;border-radius:50%;flex:none;position:relative;top:-1px}
        .act-time{color:var(--dim);font-variant-numeric:tabular-nums;flex:none}
        .act-tag{flex:none;font-size:11px;font-weight:800;border:1px solid;border-radius:6px;padding:1px 7px}
        .act-text{color:#c9d3ea;word-break:break-word}
        .cards{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:18px;align-items:start}
        .card{position:relative;overflow:hidden;border:1px solid var(--line);border-radius:22px;padding:22px;background:linear-gradient(160deg,rgba(22,32,56,.80),rgba(9,14,26,.86));backdrop-filter:blur(12px);box-shadow:0 18px 44px rgba(0,0,0,.38);transition:transform .25s,border-color .25s}
        .card:hover{transform:translateY(-3px);border-color:rgba(232,196,118,.42)}
        .card::before{content:'';position:absolute;left:0;right:0;top:0;height:3px;background:linear-gradient(90deg,transparent,var(--c),transparent)}
        .card.st-claimed,.card.st-submitted{box-shadow:0 18px 44px rgba(0,0,0,.38),0 0 34px -8px var(--c)}
        .watermark{position:absolute;right:10px;top:6px;font-size:86px;font-weight:900;color:rgba(255,255,255,.045);pointer-events:none;line-height:1}
        .card-head{display:flex;justify-content:space-between;align-items:flex-start;gap:12px;position:relative}
        .chapter{color:var(--gold);font-size:11px;font-weight:800;letter-spacing:.34em}
        h2{font-size:25px;margin-top:5px;font-weight:900}
        .badge{display:inline-flex;align-items:center;gap:7px;padding:6px 13px;border-radius:999px;font-size:12.5px;font-weight:800;white-space:nowrap;border:1px solid}
        .badge i{width:8px;height:8px;border-radius:50%}
        .worker-row{display:flex;align-items:center;gap:10px;margin:16px 0 12px}
        .avatar{flex:0 0 auto;width:34px;height:34px;border-radius:50%;display:inline-flex;align-items:center;justify-content:center;font-weight:900;color:#0a0f1e;background:linear-gradient(135deg,var(--gold),var(--teal));box-shadow:0 6px 18px rgba(57,213,192,.30)}
        .avatar.ghost{background:rgba(255,255,255,.08);color:var(--dim);box-shadow:none;border:1px dashed var(--line)}
        .worker-name{font-weight:800}
        .worker-name.dim{color:var(--dim);font-weight:600}
        .pages-num{margin-left:auto;color:var(--dim);font-size:13px}
        .pages-num b{color:#fff;font-size:17px}
        .bar{position:relative;height:10px;background:rgba(255,255,255,.07);border-radius:999px;overflow:hidden}
        .fill{height:100%;border-radius:999px;background:linear-gradient(90deg,var(--teal),var(--gold));background-size:200% 100%;animation:flow 2.6s linear infinite;transition:width .6s}
        @keyframes flow{to{background-position:-200% 0}}
        .pct{position:absolute;right:8px;top:50%;transform:translateY(-50%);font-size:9px;font-weight:900;color:#c9d3ea;text-shadow:0 1px 3px rgba(0,0,0,.8)}
        .pipeline{display:flex;align-items:center;gap:6px;margin:16px 0 4px;flex-wrap:wrap}
        .step{display:inline-flex;align-items:center;gap:5px;font-size:11.5px;color:#5f6c88;font-weight:700}
        .step i{width:8px;height:8px;border-radius:50%;background:rgba(255,255,255,.14);display:inline-block}
        .step.ok{color:var(--teal)} .step.ok i{background:var(--teal);box-shadow:0 0 8px var(--teal)}
        .step.now{color:var(--gold)} .step.now i{background:var(--gold);box-shadow:0 0 10px var(--gold);animation:pulse 1.8s infinite}
        .step-line{flex:1;min-width:8px;height:1px;background:linear-gradient(90deg,rgba(150,170,220,.05),rgba(150,170,220,.35),rgba(150,170,220,.05))}
        .chips{display:flex;gap:8px;flex-wrap:wrap;margin-top:13px}
        .chip{font-size:12px;color:#c9d3ea;border:1px solid var(--line);background:rgba(255,255,255,.04);padding:4px 11px;border-radius:999px}
        .chip.ok{color:var(--teal);border-color:rgba(57,213,192,.4)}
        .chip.gold{color:var(--gold);border-color:rgba(232,196,118,.45)}
        .summary{color:#c9d3ea;font-size:13.5px;line-height:1.7;margin-top:13px}
        .summary.feedback{color:#ffc857;background:rgba(255,200,87,.08);border:1px solid rgba(255,200,87,.25);border-radius:12px;padding:10px 13px}
        .fold{margin-top:14px}
        .fold-title{display:block;color:#c9d3ea;font-size:13px;font-weight:700;letter-spacing:.08em;cursor:pointer;list-style:none;padding:11px 15px;background:rgba(255,255,255,.035);border:1px solid var(--line);border-radius:14px;transition:.2s}
        .fold-title::-webkit-details-marker{display:none}
        .fold-title::before{content:'▸ ';color:var(--gold)}
        .fold-title:hover{border-color:rgba(232,196,118,.45);color:#fff}
        details[open]>.fold-title::before{content:'▾ '}
        .chat{margin-top:10px;background:rgba(5,8,15,.55);border:1px solid var(--line);border-radius:14px;padding:14px;max-height:420px;overflow:auto}
        .msg{max-width:88%;padding:9px 13px;border-radius:15px;margin:8px 0;font-size:13.5px;line-height:1.65;white-space:pre-wrap;word-break:break-word}
        .msg.editor{background:rgba(76,201,240,.13);border:1px solid rgba(76,201,240,.22);margin-right:auto;border-bottom-left-radius:4px}
        .msg.worker{background:rgba(61,220,151,.12);border:1px solid rgba(61,220,151,.22);margin-left:auto;border-bottom-right-radius:4px}
        .msg-head{font-size:11.5px;color:var(--dim);margin-bottom:3px;font-weight:700}
        .msg-head span{margin-left:8px;opacity:.7;font-weight:400}
        .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(118px,1fr));gap:11px;margin-top:12px}
        figure{background:rgba(5,8,15,.6);border:1px solid var(--line);border-radius:14px;overflow:hidden;cursor:zoom-in;transition:.2s}
        figure:hover{transform:translateY(-2px);border-color:rgba(232,196,118,.5)}
        figure img{width:100%;aspect-ratio:3/5;object-fit:cover;display:block}
        figcaption{font-size:11.5px;color:#c9d3ea;line-height:1.55;padding:7px 9px}
        .pno{color:var(--gold);font-weight:900}
        .line{color:var(--dim)}
        .empty{border:1.5px dashed rgba(150,170,220,.30);border-radius:14px;color:var(--dim);text-align:center;padding:26px 16px;margin-top:15px;font-size:13.5px;background:rgba(255,255,255,.02)}
        .none{display:none;text-align:center;color:var(--dim);padding:50px 0;font-size:15px}
        #zoom{position:fixed;inset:0;background:rgba(2,4,9,.94);display:none;align-items:center;justify-content:center;z-index:50;cursor:zoom-out;padding:18px;backdrop-filter:blur(6px)}
        .zoom-fig{display:flex;flex-direction:column;align-items:center;gap:12px;max-height:100%}
        #zoom img{max-width:min(560px,88vw);max-height:calc(100vh - 110px);border-radius:14px;box-shadow:0 30px 80px rgba(0,0,0,.7)}
        #zoom-cap{color:#dbe4f7;font-size:14px;text-align:center;max-width:88vw}
        #zoom-count{position:absolute;top:18px;right:22px;color:var(--gold);font-weight:800;font-size:14px}
        .zoom-nav{position:absolute;top:50%;transform:translateY(-50%);width:48px;height:48px;border-radius:50%;border:1px solid rgba(232,196,118,.55);background:rgba(10,16,30,.82);color:var(--gold);font-size:28px;cursor:pointer;z-index:2}
        .zoom-nav:hover{background:rgba(232,196,118,.22)}
        .zoom-nav.prev{left:14px}.zoom-nav.next{right:14px}
        .online-dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:#3ddc84;box-shadow:0 0 9px #3ddc84;margin-left:7px;vertical-align:middle}
        footer{color:#5f6c88;font-size:12px;text-align:center;margin-top:26px;letter-spacing:.1em}
        .rank-grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px}
        .rank-item{display:flex;align-items:center;gap:13px;min-width:0;background:rgba(255,255,255,.035);border:1px solid var(--line);border-radius:16px;padding:13px 15px}
        .rank-main{flex:1;min-width:0}
        .rank-name{font-weight:900;font-size:15px}
        .rank-name span{display:block;color:var(--dim);font-size:12px;font-weight:600;margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
        .rank-bar{height:6px;background:rgba(255,255,255,.07);border-radius:999px;margin-top:9px;overflow:hidden}
        .rank-bar div{height:100%;border-radius:999px;background:linear-gradient(90deg,var(--teal),var(--gold))}
        .rank-num{flex:0 0 auto;text-align:right;color:var(--dim);font-size:12px}
        .rank-num b{color:var(--gold);font-size:21px}
        .rank-num span{display:block;margin-top:1px}
        .cover-strip{display:flex;gap:8px;margin-top:15px;align-items:stretch}
        .cover-strip img{flex:1 1 0;min-width:0;width:19%;aspect-ratio:3/4.4;object-fit:cover;border-radius:11px;border:1px solid var(--line);cursor:zoom-in;transition:.2s}
        .cover-strip img:hover{transform:translateY(-3px) scale(1.03);border-color:rgba(232,196,118,.6)}
        .cover-more{display:flex;align-items:center;color:var(--dim);font-size:12px;font-weight:800;padding:0 4px}
        .fix-list{margin-top:13px;display:grid;gap:7px}
        .fix-item{display:flex;gap:10px;font-size:12.5px;line-height:1.55;color:#ffd9d9;background:rgba(230,57,70,.09);border:1px solid rgba(230,57,70,.28);border-radius:11px;padding:8px 12px}
        .fix-item b{color:#ff8fa3;flex:none}
        .plan-list{margin-top:10px;background:rgba(5,8,15,.55);border:1px solid var(--line);border-radius:14px;padding:8px 14px;max-height:420px;overflow:auto}
        .plan-item{display:flex;gap:11px;padding:9px 0;border-bottom:1px dashed rgba(150,170,220,.10);font-size:13px;line-height:1.6}
        .plan-item:last-child{border-bottom:none}
        .plan-scene{color:#c9d3ea}
        .plan-lines{color:var(--dim);font-size:12.5px;margin-top:2px}
        .refresh-tip{color:#5f6c88;font-size:12px;margin-left:auto;font-variant-numeric:tabular-nums}
        .search{margin-left:0}
        .card.st-done .pipeline,.card.st-done .summary.feedback{display:none}
        header{background-image:linear-gradient(100deg,rgba(8,12,24,.97) 34%,rgba(8,12,24,.82) 66%,rgba(8,12,24,.62)),var(--hero);background-size:cover;background-position:center 18%}
        header::after{content:'';position:absolute;inset:0;background:linear-gradient(115deg,transparent 30%,rgba(255,255,255,.09) 48%,transparent 62%);background-size:250% 100%;animation:sweep 7s ease-in-out infinite;pointer-events:none}
        @keyframes sweep{0%{background-position:120% 0}55%,100%{background-position:-120% 0}}
        h1,h2{font-family:"Songti SC","STSong","Noto Serif SC","SimSun",serif}
        .toolbar{position:sticky;top:10px;z-index:30;background:rgba(8,12,24,.78);backdrop-filter:blur(16px);border:1px solid var(--line);border-radius:20px;padding:11px 13px;box-shadow:0 16px 40px rgba(0,0,0,.42)}
        .search{flex:1;min-width:150px}
        .seal{position:absolute;right:16px;bottom:14px;width:52px;height:52px;border:2px solid rgba(232,196,118,.75);border-radius:9px;color:var(--gold);font-family:"Songti SC","STSong",serif;font-weight:900;font-size:13px;display:flex;align-items:center;justify-content:center;transform:rotate(-9deg);opacity:.85;letter-spacing:.08em;background:rgba(232,196,118,.06);pointer-events:none}
        .ribbon{position:absolute;left:-34px;top:18px;transform:rotate(-38deg);background:linear-gradient(90deg,#0ea5c6,#4cc9f0);color:#04222e;font-size:12px;font-weight:900;letter-spacing:.3em;padding:5px 42px;box-shadow:0 8px 22px rgba(76,201,240,.45);animation:ribbonPulse 1.6s ease-in-out infinite;z-index:2}
        @keyframes ribbonPulse{50%{filter:brightness(1.25)}}
        .card.st-open{border-style:dashed}
        .card.st-claimed{border-color:rgba(255,200,87,.38)}
        .rank-item:first-child{border-color:rgba(232,196,118,.55);background:linear-gradient(135deg,rgba(232,196,118,.14),rgba(255,255,255,.03));box-shadow:0 10px 30px rgba(232,196,118,.14)}
        .js-reveal .card,.js-reveal .panel{opacity:0;transform:translateY(18px);transition:opacity .55s ease,transform .55s ease,border-color .25s}
        .js-reveal .card.in,.js-reveal .panel.in{opacity:1;transform:none}
        .js-reveal .card.in:hover{transform:translateY(-3px)}
        ::-webkit-scrollbar{width:10px;height:10px}
        ::-webkit-scrollbar-track{background:#070a12}
        ::-webkit-scrollbar-thumb{background:linear-gradient(180deg,rgba(57,213,192,.55),rgba(232,196,118,.55));border-radius:99px;border:2px solid #070a12}
        ::selection{background:rgba(232,196,118,.35)}
        footer::before{content:'✦ ';color:var(--gold)}footer::after{content:' ✦';color:var(--gold)}
        @media(max-width:560px){.seal{width:44px;height:44px;font-size:11px;right:10px;bottom:10px}.toolbar{top:6px}}
        .serial-progress{display:flex;align-items:center;gap:13px;margin-top:17px;position:relative;color:var(--dim);font-size:12.5px;flex-wrap:wrap}
        .serial-bar{flex:1;min-width:110px;height:8px;background:rgba(10,16,30,.72);border:1px solid var(--line);border-radius:999px;overflow:hidden}
        .serial-bar div{height:100%;border-radius:999px;background:linear-gradient(90deg,var(--teal),var(--gold));box-shadow:0 0 14px rgba(232,196,118,.55)}
        .actions{display:flex;gap:10px;margin-top:15px;flex-wrap:wrap}
        .act-btn{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);background:rgba(255,255,255,.05);color:var(--text);padding:9px 17px;border-radius:999px;font-size:13.5px;font-weight:800;cursor:pointer;text-decoration:none;transition:.2s}
        .act-btn:hover{transform:translateY(-2px);border-color:rgba(57,213,192,.6)}
        .act-btn.gold{background:linear-gradient(92deg,var(--gold),#f3d894);color:#0a0f1e;border-color:transparent;box-shadow:0 8px 24px rgba(232,196,118,.30)}
        #to-top{position:fixed;right:18px;bottom:22px;width:46px;height:46px;border-radius:50%;border:1px solid rgba(232,196,118,.55);background:rgba(10,16,30,.86);color:var(--gold);font-size:19px;font-weight:900;cursor:pointer;opacity:0;pointer-events:none;transition:.25s;z-index:40;backdrop-filter:blur(10px)}
        #to-top.show{opacity:1;pointer-events:auto}
        #to-top:hover{transform:translateY(-3px)}
        .cast-row{display:flex;gap:13px;overflow-x:auto;padding:4px 2px 12px;scroll-snap-type:x proximity}
        .cast-row::-webkit-scrollbar{height:7px}
        .cast-item{flex:0 0 118px;scroll-snap-align:start;background:rgba(5,8,15,.55);border:1px solid var(--line);border-radius:15px;overflow:hidden;cursor:zoom-in;transition:.22s}
        .cast-item:hover{transform:translateY(-4px);border-color:rgba(232,196,118,.6);box-shadow:0 14px 30px rgba(0,0,0,.45)}
        .cast-item img{width:100%;aspect-ratio:4/5;object-fit:cover;object-position:top;display:block}
        .cast-noimg{aspect-ratio:4/5;display:flex;align-items:center;justify-content:center;color:var(--dim);font-size:12px}
        .cast-item figcaption{padding:8px 10px 10px;text-align:center}
        .cast-item figcaption b{display:block;font-size:13.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
        .cast-item figcaption span{color:var(--dim);font-size:11.5px}
        .chart-row{display:flex;align-items:flex-end;gap:4px;height:118px;padding:6px 2px 0}
        .chart-col{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:flex-end;gap:4px;height:100%}
        .chart-bar{width:100%;max-width:30px;border-radius:6px 6px 2px 2px;background:linear-gradient(180deg,var(--gold),rgba(57,213,192,.75));box-shadow:0 6px 16px rgba(232,196,118,.25);transition:height .5s}
        .chart-num{color:var(--gold);font-size:12px;font-weight:900;min-height:15px}
        .chart-hour{color:var(--dim);font-size:10.5px}
        img{max-width:100%}
        .msg-body,.plan-scene,.plan-lines,.summary,.act-text{overflow-wrap:anywhere}
        .pause-btn{margin-left:auto;border:1px solid rgba(255,200,87,.55);background:rgba(255,200,87,.12);color:#ffc857;padding:9px 18px;border-radius:999px;font-size:13.5px;font-weight:900;cursor:pointer;transition:.2s;min-height:40px}
        .pause-btn:hover{transform:translateY(-1px);background:rgba(255,200,87,.22)}
        .pause-btn.resume{background:linear-gradient(92deg,var(--gold),#f3d894);color:#0a0f1e;border-color:transparent;box-shadow:0 8px 24px rgba(232,196,118,.35)}
        .pause-btn:disabled{opacity:.6;cursor:wait}
        .live.paused{color:#ffc857}
        .live.paused .live-dot{background:#ffc857;box-shadow:none;animation:none}
        .paused-banner{margin-top:15px;border:1px solid rgba(255,200,87,.45);background:rgba(255,200,87,.10);color:#ffd98a;border-radius:14px;padding:12px 16px;font-size:13.5px;line-height:1.65;position:relative}
        @media(max-width:640px){.pause-btn{margin-left:0;width:100%}}
        @media(max-width:860px){.rank-grid{grid-template-columns:minmax(0,1fr)}.cards{grid-template-columns:minmax(0,1fr)}}
        @media(max-width:640px){
          .wrap{padding:14px 10px calc(48px + env(safe-area-inset-bottom))}
          header{padding:20px 16px;border-radius:20px}
          h1{font-size:27px}
          .kicker{letter-spacing:.32em}
          .sub{font-size:13px;gap:8px}
          .stats{gap:9px;margin-top:16px}
          .stat{padding:12px 6px;border-radius:14px}
          .stat b{font-size:22px}
          .serial-progress{gap:9px;font-size:12px}
          .serial-bar{flex:1 1 100%;order:3}
          .serial-progress .act-btn{margin-left:auto}
          .toolbar{gap:8px;padding:10px;border-radius:16px;top:6px}
          .tab{padding:8px 13px;font-size:13px;min-height:38px}
          .search{flex:1 1 100%;order:5;font-size:16px;min-height:42px}
          .refresh-tip{margin-left:auto}
          .panel{padding:16px 14px;border-radius:18px;margin-bottom:14px}
          .panel-head{flex-wrap:wrap;gap:7px}
          .panel-sub{margin-left:0;font-size:11.5px}
          .act{gap:7px;font-size:12.5px;line-height:1.55}
          .act-time{font-size:11.5px}
          .rank-item{padding:12px;gap:10px}
          .rank-name{font-size:14px}
          .rank-num b{font-size:18px}
          .chart-row{gap:2px;height:104px}
          .chart-col:nth-child(even) .chart-hour{visibility:hidden}
          .cast-item{flex-basis:96px}
          .card{padding:16px;border-radius:18px}
          .watermark{font-size:64px;right:8px}
          .pipeline{gap:3px;flex-wrap:nowrap}
          .step{font-size:10.5px;gap:3px;white-space:nowrap}
          .step i{width:7px;height:7px}
          .step-line{min-width:4px}
          .actions .act-btn{flex:1;justify-content:center;min-height:44px}
          .grid{grid-template-columns:repeat(auto-fill,minmax(96px,1fr));gap:9px}
          .chat{padding:10px}
          .msg{max-width:92%}
          #to-top{right:14px;bottom:calc(18px + env(safe-area-inset-bottom))}
          .zoom-nav{width:42px;height:42px;font-size:24px}
          .zoom-nav.prev{left:8px}.zoom-nav.next{right:8px}
          #zoom{padding:12px}
          footer{font-size:12px;padding:0 8px}
        }
        @media(max-width:860px){.stats{grid-template-columns:repeat(3,1fr)}header::before{display:none}}
        @media(max-width:560px){h1{font-size:29px}header{padding:22px 18px}.wrap{padding:16px 12px 48px}.card{padding:17px}.stats{grid-template-columns:repeat(2,1fr)}.stat:last-child{grid-column:span 2}.search{margin-left:0;width:100%}.act{flex-wrap:wrap}.grid{grid-template-columns:repeat(auto-fill,minmax(102px,1fr))}}
      </style></head><body>
      <div class="bg"></div><div class="aurora"></div>
      <div class="wrap" id="board">
      <header${latestDone && latestDone.pages.length ? ` style="--hero:url('collab/img/${latestDone.id}/${latestDone.pages[0].file}')"` : ''}>
        <div class="kicker">凡人修仙传 · 协作连载</div>
        <h1>协作任务看板</h1>
        <div class="sub"><span class="live${ctl.paused ? ' paused' : ''}"><span class="live-dot"></span>${ctl.paused ? '项目已暂停 · 禁止新领取' : '生产线运行中'}</span><span>多账号领章作画 · 主编验收配音合并 · 每 30 秒自动刷新</span><button id="pause-btn" class="pause-btn${ctl.paused ? ' resume' : ''}" onclick="togglePause(${ctl.paused ? 'false' : 'true'})">${ctl.paused ? '▶ 恢复连载' : '⏸ 暂停项目'}</button></div>
        ${ctl.paused ? '<div class="paused-banner">⏸ 项目暂停中：画手不能领取新章节，已领取的章节可画完交稿。想继续时点「恢复连载」，画手就能接着领。</div>' : ''}
        <div class="stats">
          <div class="stat hot"><b>${counts.done}</b><span>已合并章</span></div>
          <div class="stat"><b>${counts.active}</b><span>作画 / 待验收</span></div>
          <div class="stat"><b>${counts.open}</b><span>待领取</span></div>
          <div class="stat"><b>${totalPages}</b><span>已交页数</span></div>
          <div class="stat"><b>${latestDone ? '第' + latestDone.chapter + '章' : '—'}</b><span>最新合并</span></div>
        </div>
        <div class="serial-progress">
          <span>连载进度</span>
          <div class="serial-bar"><div style="width:${counts.all ? Math.round((counts.done / counts.all) * 100) : 0}%"></div></div>
          <span>${latestDone ? '第755章 → 第' + latestDone.chapter + '章' : ''}${charCount ? ' · 角色表 ' + charCount + ' 人' : ''}${doneToday.length ? ' · 今日合并 ' + doneToday.length + ' 章' : ''}</span>
          <a class="act-btn gold" href="./#/read/proj-ubm1kw">▶ 进入阅读模式</a>
        </div>
      </header>
      <div class="toolbar">
        <a class="back" href="./">← 漫画工作室</a>
        <button class="tab on" data-filter="all">全部<em>${counts.all}</em></button>
        <button class="tab" data-filter="active">进行中<em>${counts.active}</em></button>
        <button class="tab" data-filter="open">待领取<em>${counts.open}</em></button>
        <button class="tab" data-filter="done">已合并<em>${counts.done}</em></button>
        <button class="tab" id="sort-btn" onclick="toggleSort()">章号 ↓</button><span class="refresh-tip" id="refresh-tip"></span><input class="search" id="search" type="search" placeholder="搜章号 / 标题 / 画手">
      </div>
      ${activityHtml}
      ${rankHtml}
      ${chartHtml}
      ${castHtml}
      <main class="cards">${cards}</main>
      <div class="none" id="none">没有符合条件的任务</div>
      <footer>交稿后由主编验收、配音并合并进阅读模式 · 韩立云皓 0.9 固定音色</footer>
      </div>
      <button id="to-top" onclick="window.scrollTo({top:0,behavior:'smooth'})" title="回到顶部">↑</button>
      <div id="zoom" onclick="closeZoom()">
        <button class="zoom-nav prev" onclick="event.stopPropagation();stepZoom(-1)">‹</button>
        <figure class="zoom-fig"><img alt=""><figcaption id="zoom-cap"></figcaption></figure>
        <button class="zoom-nav next" onclick="event.stopPropagation();stepZoom(1)">›</button>
        <span id="zoom-count"></span>
      </div>
      <script>
        var curFilter = sessionStorage.getItem('collab-filter') || 'all';
        function applyFilter(){
          var q = (document.getElementById('search').value || '').trim();
          var shown = 0;
          document.querySelectorAll('.card').forEach(function(c){
            var ok = (curFilter === 'all' || c.dataset.cat === curFilter) && (!q || c.dataset.search.indexOf(q) >= 0);
            c.style.display = ok ? '' : 'none';
            if (ok) shown++;
          });
          document.getElementById('none').style.display = shown ? 'none' : 'block';
          document.querySelectorAll('.tab').forEach(function(b){ b.classList.toggle('on', b.dataset.filter === curFilter); });
        }
        function bind(){
          document.querySelectorAll('.tab').forEach(function(b){
            b.onclick = function(){ curFilter = b.dataset.filter; sessionStorage.setItem('collab-filter', curFilter); applyFilter(); };
          });
          var s = document.getElementById('search');
          s.oninput = applyFilter;
          applyFilter();
          applySort();
          document.body.classList.add('js-reveal');
          var io = new IntersectionObserver(function(es){ es.forEach(function(e){ if (e.isIntersecting) { e.target.classList.add('in'); io.unobserve(e.target); } }); }, { threshold: 0.04 });
          document.querySelectorAll('.card,.panel').forEach(function(el){ io.observe(el); });
        }
        var sortAsc = sessionStorage.getItem('collab-sort') === 'asc';
        function applySort(){
          var main = document.querySelector('.cards');
          if (!main) return;
          var cards = Array.prototype.slice.call(main.querySelectorAll('.card'));
          cards.sort(function(a, b){ return sortAsc ? a.dataset.chapter - b.dataset.chapter : b.dataset.chapter - a.dataset.chapter; });
          cards.forEach(function(c){ main.appendChild(c); });
          var btn = document.getElementById('sort-btn');
          if (btn) btn.textContent = sortAsc ? '章号 ↑' : '章号 ↓';
        }
        function toggleSort(){ sortAsc = !sortAsc; sessionStorage.setItem('collab-sort', sortAsc ? 'asc' : 'desc'); applySort(); }
        function togglePause(paused){
          var msg = paused ? '暂停项目？画手将不能领取新章节（已领取的可画完交稿），随时可恢复。' : '恢复连载？画手可以继续领取新章节了。';
          if (!confirm(msg)) return;
          var btn = document.getElementById('pause-btn');
          if (btn) { btn.disabled = true; btn.textContent = '处理中…'; }
          fetch('collab/control', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ paused: paused }) })
            .then(function(r){ return r.json(); })
            .then(function(){ location.reload(); })
            .catch(function(){ if (btn) { btn.disabled = false; btn.textContent = '操作失败，点我重试'; } });
        }
        function readChapter(pageId, chapter, index){
          try { localStorage.setItem('manga-reader-pos:proj-ubm1kw', JSON.stringify({ pageId: pageId, chapter: chapter, index: index, at: Date.now() })); } catch (e) {}
          location.href = './#/read/proj-ubm1kw';
        }
        window.addEventListener('scroll', function(){ document.getElementById('to-top').classList.toggle('show', window.scrollY > 700); }, { passive: true });
        var zoomSet = [], zoomIdx = 0;
        function showZoom(){
          var z = document.getElementById('zoom');
          z.querySelector('img').src = zoomSet[zoomIdx].src;
          document.getElementById('zoom-cap').textContent = zoomSet[zoomIdx].cap || '';
          document.getElementById('zoom-count').textContent = zoomSet.length > 1 ? (zoomIdx + 1) + ' / ' + zoomSet.length : '';
          z.querySelectorAll('.zoom-nav').forEach(function(b){ b.style.display = zoomSet.length > 1 ? '' : 'none'; });
          z.style.display = 'flex';
        }
        function stepZoom(d){ zoomIdx = (zoomIdx + d + zoomSet.length) % zoomSet.length; showZoom(); }
        function closeZoom(){ document.getElementById('zoom').style.display = 'none'; }
        document.addEventListener('keydown', function(e){
          if (document.getElementById('zoom').style.display !== 'flex') return;
          if (e.key === 'Escape') closeZoom();
          if (e.key === 'ArrowRight') stepZoom(1);
          if (e.key === 'ArrowLeft') stepZoom(-1);
        });
        var touchX = null;
        document.addEventListener('touchstart', function(e){ touchX = e.touches[0].clientX; }, { passive: true });
        document.addEventListener('touchend', function(e){
          if (touchX === null || document.getElementById('zoom').style.display !== 'flex') return;
          var dx = e.changedTouches[0].clientX - touchX;
          if (Math.abs(dx) > 48) stepZoom(dx < 0 ? 1 : -1);
          touchX = null;
        }, { passive: true });
        function zoomImg(img){
          var group = img.closest('.cast-row,.cover-strip');
          var imgs = group ? Array.prototype.slice.call(group.querySelectorAll('img')) : [img];
          zoomSet = imgs.map(function(i){ return { src: i.src, cap: i.alt }; });
          zoomIdx = Math.max(0, imgs.indexOf(img));
          showZoom();
        }
        var countdown = 30;
        setInterval(function(){ countdown--; if (countdown < 0) countdown = 30; var el = document.getElementById('refresh-tip'); if (el) el.textContent = countdown + 's 后刷新'; }, 1000);
        function zoom(fig){
          var figs = Array.prototype.slice.call(fig.parentElement.querySelectorAll('figure'));
          zoomSet = figs.map(function(f){ return { src: f.querySelector('img').src, cap: f.querySelector('figcaption').textContent.trim() }; });
          zoomIdx = Math.max(0, figs.indexOf(fig));
          showZoom();
        }
        bind();
        setInterval(function(){
          countdown = 30;
          if (document.getElementById('zoom').style.display === 'flex') return;
          fetch(location.href, { cache: 'no-store' }).then(function(r){ return r.text(); }).then(function(html){
            var doc = new DOMParser().parseFromString(html, 'text/html');
            var fresh = doc.getElementById('board');
            if (!fresh) return;
            var openKeys = {};
            document.querySelectorAll('details[open][data-key]').forEach(function(d){ openKeys[d.dataset.key] = 1; });
            var q = document.getElementById('search').value;
            var y = window.scrollY;
            document.getElementById('board').innerHTML = fresh.innerHTML;
            document.querySelectorAll('details[data-key]').forEach(function(d){ if (openKeys[d.dataset.key]) d.open = true; });
            document.getElementById('search').value = q;
            bind();
            window.scrollTo(0, y);
          }).catch(function(){});
        }, 30000);
      </script>
      </body></html>`;
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
    return res.end(html);
  }
  const imgHit = path.match(/^\/collab\/img\/([a-z0-9-]+)\/([a-zA-Z0-9._-]+)$/);
  if (imgHit && req.method === 'GET') return sendFile(res, join(COLLAB_DIR, imgHit[1], safe(imgHit[2])));
  return null;
}

// ---------------------------------------------------------------- 路由

async function route(req, res, url) {
  const path = decodeURIComponent(url.pathname);
  const method = req.method;

  if (path === '/api/health') return json(res, 200, { ok: true, archive: ARCHIVE, version: VERSION });

  if (path.startsWith('/api/collab/') || path === '/collab' || path.startsWith('/collab/')) {
    const handled = await collabRoute(req, res, url, path);
    if (handled !== null) return handled;
  }

  if (path === '/api/config') {
    if (method === 'GET') return json(res, 200, await readConfig(CONFIG_DIR));
    if (method === 'PUT') {
      const patch = await body(req);
      return json(res, 200, await writeConfig(CONFIG_DIR, { ...patch, params: patch.params }));
    }
  }

  if (path === '/api/comfy/models' && method === 'GET') {
    const config = await readConfig(CONFIG_DIR);
    const client = new ComfyClient({ url: config.comfy.url });
    try {
      const info = await client.objectInfo();
      return json(res, 200, {
        ok: true,
        checkpoints: info.CheckpointLoaderSimple?.input?.required?.ckpt_name?.[0] || [],
        loras: info.LoraLoader?.input?.required?.lora_name?.[0] || [],
        samplers: info.KSampler?.input?.required?.sampler_name?.[0] || [],
      });
    } catch (err) {
      return json(res, 200, { ok: false, message: err.message, checkpoints: [], loras: [], samplers: [] });
    }
  }

  if (path === '/api/workflows' && method === 'GET') return json(res, 200, { workflows: await listWorkflows(CONFIG_DIR) });

  const wfMatch = path.match(/^\/api\/workflows\/([^/]+)$/);
  if (wfMatch) {
    const name = safe(wfMatch[1]);
    if (method === 'GET') {
      const wf = await readWorkflow(CONFIG_DIR, name);
      // 带上占位符清单：设置弹窗要按它决定显示哪些参数
      return json(res, 200, { ...wf, ...checkWorkflow(wf.raw) });
    }
    if (method === 'PUT') {
      const payload = await body(req);
      const raw = typeof payload.raw === 'string' ? payload.raw : JSON.stringify(payload.raw, null, 2);
      const imported = await saveWorkflow(CONFIG_DIR, raw, name);
      return json(res, 200, imported);
    }
  }

  if (path === '/api/changes' && method === 'GET') {
    const since = url.searchParams.get('since');
    const result = await changes(ARCHIVE, since === null ? undefined : Number(since));
    for (const group of result.pages) {
      const project = await getProject(ARCHIVE, group.project);
      const page = await getPage(ARCHIVE, group.project, group.page);
      if (project && page) {
        group.index = page.index;
        group.title = page.title;
        group.warnings = compilePage(page, project).warnings.length;
      }
    }
    return json(res, 200, result);
  }

  if (path === '/api/ack' && method === 'POST') return json(res, 200, await ack(ARCHIVE));

  // 任务列表：网页只读，队列由服务器内部推进
  if ((path === '/api/tasks' || path === '/api/jobs') && method === 'GET') {
    const project = url.searchParams.get('project') || '';
    const limit = Math.min(200, Number(url.searchParams.get('limit')) || 50);
    const list = tasks.list(limit).filter((task) => !project || task.project === project);
    const out = { tasks: list, active: tasks.active(), seq: tasks.lastSeq() };
    return json(res, 200, path === '/api/jobs' ? { ...out, jobs: out.tasks } : out);
  }

  // CLI 播报：出图开始 / 心跳 / 结束。这是「渲染中也能看到任务」的来源。
  if (path === '/api/tasks/external' && method === 'POST') {
    const payload = await body(req);
    const op = String(payload.op || '');
    const slug = safe(payload.project || '');
    const pageId = safe(payload.page || '');

    if (op === 'start') {
      if (!slug || !pageId) return fail(res, 400, '缺少 project / page');
      const page = await getPage(ARCHIVE, slug, pageId).catch(() => null);
      const task = tasks.announce({
        externalId: String(payload.externalId || ''),
        project: slug,
        page: pageId,
        index: page?.index,
        title: page?.title || '',
        kind: payload.kind === 'edit' ? 'edit' : 'render',
        prompt: payload.prompt ? String(payload.prompt).slice(0, 200) : undefined,
      });
      return json(res, 201, { id: task.id });
    }

    if (op === 'beat') {
      const id = String(payload.id || '');
      if (!id || !tasks.get(id)) return fail(res, 404, '任务不存在');
      tasks.beat(id, Number.isFinite(payload.progress) ? { progress: Number(payload.progress) } : {});
      return json(res, 200, { ok: true });
    }

    if (op === 'done') {
      const id = String(payload.id || '');
      if (!id || !tasks.get(id)) return fail(res, 404, '任务不存在');
      tasks.finish(id, {
        ...(payload.versionId ? { versionId: String(payload.versionId) } : {}),
        ...(payload.image ? { image: String(payload.image) } : {}),
        ...(Number.isFinite(payload.seed) ? { seed: Number(payload.seed) } : {}),
      });
      return json(res, 200, { ok: true });
    }

    if (op === 'fail') {
      const id = String(payload.id || '');
      if (!id || !tasks.get(id)) return fail(res, 404, '任务不存在');
      tasks.fail(id, payload.error || '出图失败');
      return json(res, 200, { ok: true });
    }

    return fail(res, 400, `不认识的 op：${op || '（空）'}`);
  }

  // 存档指纹：SSE 万一把事件漏了，客户端靠它发现「该刷新了」
  if (path === '/api/revision' && method === 'GET') {
    const project = safe(url.searchParams.get('project') || '');
    return json(res, 200, { stamp: await revisionStamp(project), active: tasks.active() });
  }

  if ((path === '/api/stream' || path === '/api/jobs/stream') && method === 'GET') {
    const stream = sse(res);
    const onTask = (task) => stream.send('task', task);
    const onArchive = (change) => stream.send('archive', change);
    // 监听器重建之类的事会让客户端整体重拉一次
    const onResync = (info) => stream.send('resync', info);
    bus.on('task', onTask);
    bus.on('archive', onArchive);
    bus.on('resync', onResync);
    stream.send('snapshot', { tasks: tasks.list(50), active: tasks.active(), seq: tasks.lastSeq() });
    // 长连接别被中间层掐掉
    const ping = setInterval(() => res.write(':ping\n\n'), 15000);
    req.on('close', () => {
      clearInterval(ping);
      bus.off('task', onTask);
      bus.off('archive', onArchive);
      bus.off('resync', onResync);
    });
    return;
  }

  if (path === '/api/projects') {
    if (method === 'GET') {
      const projects = await listProjects(ARCHIVE);
      const withCover = [];
      for (const project of projects) {
        const store = await getVersions(ARCHIVE, project.slug);
        const pages = await listPages(ARCHIVE, project.slug);
        const latest = store.items.slice(-1)[0];
        // 按页序的「当前采用」版本图片（空串 = 这页还没出图）
        const currentImages = pages
          .map((p) => {
            const id = currentOf(store, p.id);
            return store.items.find((v) => v.id === id)?.image || '';
          })
          .filter(Boolean);
        // 封面固定用第一页的当前版；第一页还没出图时往后顺延，卡片不至于空着
        // 胶片条只放封面之后的页，避免和封面重复
        const covers = currentImages.slice(1, 4);
        withCover.push({
          slug: project.slug,
          name: project.name,
          size: project.size,
          pages: pages.length,
          images: store.items.length,
          covers,
          cover: currentImages[0] || '',
          updatedAt: latest?.at || project.createdAt,
        });
      }
      return json(res, 200, { projects: withCover });
    }
    if (method === 'POST') {
      const payload = await body(req);
      const cfg = await readConfig(CONFIG_DIR);
      const project = await createProject(ARCHIVE, {
        name: payload.name,
        size: payload.size,
        canvas: payload.canvas || cfg.defaults.canvas,
        defaults: { style: cfg.defaults.style, vertical: cfg.defaults.vertical },
      });
      if (payload.withSamplePage) {
        await createPage(ARCHIVE, project.slug, {});
      }
      return json(res, 201, project);
    }
  }

  const projMatch = path.match(/^\/api\/projects\/([^/]+)(?:\/(.*))?$/);
  if (projMatch) {
    const slug = safe(projMatch[1]);
    const rest = projMatch[2] || '';
    const project = await getProject(ARCHIVE, slug);
    if (!project && rest !== '') return fail(res, 404, '项目不存在');

    if (rest === '') {
      if (method === 'GET') return json(res, 200, project);
      if (method === 'PUT') {
        const payload = await body(req);
        if (payload.name) project.name = String(payload.name);
        if (payload.defaults) project.defaults = { ...(project.defaults || {}), ...payload.defaults };
        if (payload.generation) project.generation = { ...(project.generation || {}), ...payload.generation };
        if (Array.isArray(payload.canvas)) project.canvas = payload.canvas;
        if (payload.params) project.params = { ...(project.params || {}), ...payload.params };
        if (Array.isArray(payload.characters)) project.characters = normalizeCharacters(payload.characters);
        if (Array.isArray(payload.chapters)) project.chapters = payload.chapters;
        await saveProject(ARCHIVE, project);
        return json(res, 200, project);
      }
      if (method === 'DELETE') {
        await removeProject(ARCHIVE, slug);
        return json(res, 200, { ok: true });
      }
    }


    if (rest === 'export-video' && method === 'POST') {
      const payload = await body(req);
      const chapterId = String(payload.chapter || '');
      const pages = await listPages(ARCHIVE, slug);
      const versions = await getVersions(ARCHIVE, slug);
      const ch = (project.chapters || []).find((c) => c.id === chapterId);
      const ids = ch ? ch.pages : pages.map((x) => x.id);
      const byId = new Map(pages.map((x) => [x.id, x]));
      const { execFile } = await import('node:child_process');
      const { promisify } = await import('node:util');
      const run = (file, args) => promisify(execFile)(file, args, { maxBuffer: 16 * 1024 * 1024 });
      const outDir = join(ARCHIVE, 'projects', slug, 'exports');
      await mkdir(outDir, { recursive: true });
      const outName = `${chapterId || 'all'}.mp4`;
      const segments = [];
      for (const pid of ids) {
        const page = byId.get(pid); if (!page) continue;
        const cur = currentOf(versions, pid);
        const img = versions.items.find((v) => v.id === cur)?.image || '';
        if (!img) continue;
        const imgFile = join(ARCHIVE, 'projects', slug, 'images', img.split('/').pop());
        const audioFile = page.audio ? join(ARCHIVE, 'projects', slug, 'audio', page.audio.split('/').pop()) : '';
        const seg = join(outDir, `seg-${pid}.mp4`);
        let audioDur = '';
        if (audioFile && existsSync(audioFile)) {
          const { stdout } = await run('ffprobe', ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', audioFile]);
          audioDur = String(stdout).trim();
        }
        const args = ['-y', '-loglevel', 'error', '-loop', '1', '-framerate', '2'];
        if (audioDur) args.push('-t', audioDur);
        args.push('-i', imgFile);
        if (audioFile && existsSync(audioFile)) args.push('-i', audioFile, '-c:a', 'aac');
        else args.push('-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo', '-t', '3', '-c:a', 'aac');
        args.push('-vf', 'scale=768:1280:force_original_aspect_ratio=decrease,pad=768:1280:(ow-iw)/2:(oh-ih)/2,format=yuv420p', '-r', '2', '-c:v', 'libx264', '-preset', 'veryfast', '-tune', 'stillimage', seg);
        await run('ffmpeg', args);
        segments.push(seg);
      }
      if (!segments.length) return fail(res, 400, '本章还没有可导出的页面');
      const listFile = join(outDir, 'list.txt');
      await writeFile(listFile, segments.map((x) => `file '${x}'`).join('\n'));
      await run('ffmpeg', ['-y', '-loglevel', 'error', '-f', 'concat', '-safe', '0', '-i', listFile, '-c', 'copy', join(outDir, outName)]);
      return json(res, 200, { ok: true, url: `/media/${slug}/exports/${outName}` });
    }

    if (rest === 'pages') {
      if (method === 'GET') {
        const pages = await listPages(ARCHIVE, slug);
        const versions = await getVersions(ARCHIVE, slug);
        // 左页序列显示这一页**当前采用**的那版，不是最新那版
        const coverOf = (pageId) => {
          const current = currentOf(versions, pageId);
          const picked = versions.items.find((v) => v.id === current);
          return picked?.image || versions.items.filter((v) => v.page === pageId).slice(-1)[0]?.image || '';
        };
        return json(res, 200, { pages: pages.map((p) => ({ ...p, cover: coverOf(p.id) })) });
      }
      if (method === 'POST') {
        const payload = await body(req);
        const created = await createPage(ARCHIVE, slug, { title: payload.title || '' });
        return json(res, 201, created.page);
      }
    }

    if (rest === 'versions/current' && method === 'POST') {
      const payload = await body(req);
      const store = await setCurrentVersion(ARCHIVE, slug, String(payload.pageId || ''), String(payload.id || ''));
      return json(res, 200, store);
    }

    const pageMatch = rest.match(/^pages\/([^/]+)(?:\/(compile|render|edit))?$/);
    if (pageMatch) {
      const pageId = safe(pageMatch[1]);
      const action = pageMatch[2];
      const page = await getPage(ARCHIVE, slug, pageId);
      if (!page) return fail(res, 404, '页面不存在');

      if (action === 'compile' && method === 'POST') {
        const compiled = compilePage(page, await getProject(ARCHIVE, slug));
        return json(res, 200, { json: compiled.json, doc: compiled.doc, warnings: compiled.warnings, stats: compiled.stats });
      }

      if (action === 'render' && method === 'POST') {
        const payload = await body(req);
        const config = await readConfig(CONFIG_DIR);
        if (tasks.activeFor(slug, page.id)) return fail(res, 409, '这一页已经有一个生成任务在排队或正在跑了');
        const task = tasks.add({
          project: slug,
          page: page.id,
          index: page.index,
          title: page.title || '',
          kind: 'render',
          source: 'web',
        });
        tasks.enqueue(task, async (_task, ctx) => {
          const result = await renderPage({
            dir: ARCHIVE,
            configDir: CONFIG_DIR,
            slug,
            project,
            page,
            config,
            opts: payload,
            onProgress: (p) => ctx.progress(p?.max ? Math.round((p.value / p.max) * 100) : 0),
          });
          return { image: result.image, seed: result.seed, versionId: result.version?.id };
        });
        return json(res, 202, { task: tasks.get(task.id) });
      }

      if (action === 'edit' && method === 'POST') {
        // 涂鸦图是整页 PNG 的 data URL，比普通请求大得多
        const payload = await body(req, 32 * 1024 * 1024);
        const config = await readConfig(CONFIG_DIR);
        const overlay = decodeDataUrl(payload.overlay);
        if (payload.overlay && !overlay) return fail(res, 400, '涂鸦图格式不对：要 data:image/png;base64,…');
        if (tasks.activeFor(slug, page.id)) return fail(res, 409, '这一页已经有一个任务在排队或正在跑了');
        const task = tasks.add({
          project: slug,
          page: page.id,
          index: page.index,
          title: page.title || '',
          kind: 'edit',
          source: 'web',
          prompt: String(payload.prompt || ''),
          marks: Array.isArray(payload.marks) ? payload.marks.length : 0,
        });
        tasks.enqueue(task, async (_task, ctx) => {
          const result = await editPage({
            dir: ARCHIVE,
            configDir: CONFIG_DIR,
            slug,
            project,
            page,
            config,
            opts: {
              prompt: payload.prompt,
              seed: payload.seed,
              marks: payload.marks,
              ...(overlay ? { overlay: overlay.buffer, overlayExt: overlay.ext } : {}),
            },
            onProgress: (p) => ctx.progress(p?.max ? Math.round((p.value / p.max) * 100) : 0),
          });
          return { image: result.image, base: result.base, versionId: result.version?.id };
        });
        return json(res, 202, { task: tasks.get(task.id) });
      }

      if (method === 'GET') {
        const store = await getVersions(ARCHIVE, slug);
        const items = store.items.filter((v) => v.page === page.id);
        // 修图用「当前采用的那一版」
        const base = sourceVersion(store, page.id);
        return json(res, 200, {
          page,
          versions: items,
          current: currentOf(store, page.id),
          editBase: base ? { id: base.id, image: base.image, kind: base.kind || 'render' } : null,
          mtime: await pageMtime(slug, page.id),
        });
      }
      if (method === 'PUT') {
        const payload = await body(req);
        const next = { ...page, ...payload, id: page.id };
        if (!payload.replaceItems) {
          // 局部更新：按 id 合并，避免把没提到的 item 删掉
          const map = new Map(page.items.map((it) => [it.id, it]));
          for (const item of payload.items || []) {
            if (item?.id && map.has(item.id)) map.set(item.id, { ...map.get(item.id), ...item });
            else map.set(item?.id || `tmp_${Math.random().toString(36).slice(2, 8)}`, item);
          }
          for (const id of payload.removeItems || []) map.delete(id);
          next.items = [...map.values()];
        }
        const saved = await savePage(ARCHIVE, slug, next, { actor: 'web' });
        return json(res, 200, { ...saved.page, mtime: await pageMtime(slug, page.id) });
      }
      if (method === 'DELETE') {
        await removePage(ARCHIVE, slug, page.id);
        return json(res, 200, { ok: true });
      }
    }
  }

  if (path.startsWith('/media/')) {
    const parts = path.split('/').filter(Boolean);
    const slug = safe(parts[1]);
    if (parts[2] === 'audio' && parts[3]) return sendFile(res, join(ARCHIVE, 'projects', slug, 'audio', safe(parts[3])));
    if (parts[2] === 'exports' && parts[3]) return sendFile(res, join(ARCHIVE, 'projects', slug, 'exports', safe(parts[3])));
    const file = safe(parts[2]);
    return sendFile(res, join(ARCHIVE, 'projects', slug, 'images', file));
  }

  if (path.startsWith('/config/')) {
    return sendFile(res, resolve(join(WEB, '..', 'config', safe(path.slice(8)))), 'text/javascript; charset=utf-8');
  }

  if (path.startsWith('/core/')) {
    return sendFile(res, join(CORE, safe(path.slice(6))), 'text/javascript; charset=utf-8');
  }

  return false;
}

// ---------------------------------------------------------------- 静态

async function serveStatic(req, res, path) {
  const rel = path === '/' ? 'index.html' : path.replace(/^\/+/, '');
  const file = resolve(join(WEB, rel));
  if (!file.startsWith(WEB + sep) && file !== WEB) return fail(res, 403, '越界访问');
  if (!existsSync(file)) return fail(res, 404, '未找到');
  if (rel === 'index.html') {
    let html = await readFile(file, 'utf8');
    const vendored = existsSync(join(WEB, 'vendor', 'preact.mjs'));
    html = html.replace('<!--IMPORTMAP-->', importmap(vendored));
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    return res.end(html);
  }
  return sendFile(res, file);
}

function importmap(vendored) {
  const map = vendored
    ? { preact: '/vendor/preact.mjs', 'preact/hooks': '/vendor/preact-hooks.mjs', htm: '/vendor/htm.mjs' }
    : {
        preact: 'https://esm.sh/preact@10.25.4',
        'preact/hooks': 'https://esm.sh/preact@10.25.4/hooks',
        htm: 'https://esm.sh/htm@3.1.1',
      };
  return `<script type="importmap">${JSON.stringify({ imports: map })}</script>`;
}

// ---------------------------------------------------------------- 启动

const server = createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  try {
    const handled = await route(req, res, url);
    if (handled !== false) return;
    if (req.method === 'GET') return await serveStatic(req, res, url.pathname);
    return fail(res, 404, '未找到');
  } catch (err) {
    if (res.headersSent) return res.end();
    const status = err.status || 500;
    if (status >= 500) console.error('[error]', err);
    fail(res, status, err.message || '服务器内部错误');
  }
});

await ensureConfig(CONFIG_DIR);
await ensureArchive(ARCHIVE);
// 先记下现有版本号，之后新增的才算「外部出的图」
await seedVersions();
startArchiveWatch();

// 外部任务的心跳看门狗：CLI 崩了别让浮窗永远停在「生成中…」
setInterval(() => {
  if (tasks.sweep()) bus.emit('task-dirty');
}, 5000).unref();

// CLI 靠这个文件找到预览服务器（播报出图进度用）
const SERVER_INFO = join(ARCHIVE, 'server.json');
async function writeServerInfo() {
  try {
    await writeFile(SERVER_INFO, `${JSON.stringify({ url: `http://${HOST}:${PORT}`, port: PORT, pid: process.pid, at: new Date().toISOString() }, null, 2)}\n`, 'utf8');
  } catch (err) {
    console.error(`[server] 写 server.json 失败（CLI 播报会退化）：${err.message}`);
  }
}
async function clearServerInfo() {
  try {
    const info = JSON.parse(await readFile(SERVER_INFO, 'utf8'));
    if (info?.pid === process.pid) await rm(SERVER_INFO, { force: true });
  } catch {
    /* 没有就算了 */
  }
}

server.listen(PORT, HOST, async () => {
  const config = await readConfig(CONFIG_DIR);
  const state = await readState(ARCHIVE);
  await writeServerInfo();
  console.log('');
  console.log(`  MOSS 漫画预览  http://${HOST}:${PORT}`);
  console.log(`  配置 ${CONFIG_DIR}`);
  console.log(`  存档 ${ARCHIVE}（rev ${state.rev}）`);
  console.log(`  ComfyUI ${config.comfy.url} · 工作流 ${config.workflow.name || '（未设置）'} · 参数 ${Object.keys(config.params || {}).length} 个`);
  console.log('');
});

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`端口 ${PORT} 被占用：PORT=5124 node server.mjs`);
    process.exit(1);
  }
  throw err;
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    void clearServerInfo().finally(() => server.close(() => process.exit(0)));
  });
}

