// MOSS-Live 语音互动网页 · 服务端
// 浏览器(麦克风/页面) <-> 本服务(WS 中转 + 播放回执 + 工具执行) <-> wss://api.mosi.cn/v1/realtime
import { WebSocketServer, WebSocket } from 'ws';
import { attachDelegation } from '@mossai/mosslive';
import { spawn, exec } from 'node:child_process';
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

// 语音服务不许崩：任何未捕获异常都只记日志，进程活着才有人能说话
process.on('uncaughtException', e => console.log('[uncaught]', (e && e.stack || e.message || e).toString().slice(0, 500)));
process.on('unhandledRejection', e => console.log('[unrej]', ((e && e.message) || String(e)).slice(0, 500)));

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 3900);
const KEY = process.env.MOSS_API_KEY || '';
// 🔴 官方限制：每个用户在该模型下并发数 = 1（只能同时保 1 个会话）。
// 主页和年会页同时开就会互相挤掉=连上就秒断。所以年会走独立账号 key（env 变量名 MOSS_MAIN_API_KEY，
// 与 LiteLLM 的 main 组共用同一个变量，2026-11-18 老大定：一个 key 一个名，不许另造重名变量），没配就回退主 key。
const KEY_PARTY = process.env.MOSS_MAIN_API_KEY || KEY;
// 🔴 key 分工（2026-11-18 老大定）：/party=客户商用线，用最早账号 KEY(MOSS_API_KEY，老大专门充值)；/games+主页=自家测试线，共用第二账号 KEY_PARTY(MOSS_MAIN_API_KEY)。
function keyFor(convo) { return convo === 'party' ? KEY : KEY_PARTY; }
const UPSTREAM = 'wss://api.mosi.cn/v1/realtime?model=moss-live-1.0';
const WORKSPACE = '/opt/moss-live/workspace'; // 鱼的本机工作区（run_cmd 默认在这干活）
try { fs.mkdirSync(WORKSPACE, { recursive: true }); } catch {}
const PUBLIC_DIR = path.join(__dirname, 'public');
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const PERSONA_FILE = path.join(DATA_DIR, 'persona.txt');
const PARTY_PERSONA_FILE = path.join(DATA_DIR, 'persona-party.txt');
const personaScope = convo => (safeConvoId(convo) === 'party' ? 'party' : 'main');
const personaFileFor = convo => (personaScope(convo) === 'party' ? PARTY_PERSONA_FILE : PERSONA_FILE);
const HISTORY_FILE = path.join(DATA_DIR, 'history.jsonl');
// 可选：接自己的记忆中枢（openmem MCP）。不配则 search_memory/save_memory 返回“未启用”，不影响语音。
const OPENMEM_URL = process.env.OPENMEM_URL || '';

// ---- 多会话聊天记录：每个会话一个 jsonl，全文存档 + 到阈值压缩成摘要 ----
const CONVOS_DIR = path.join(DATA_DIR, 'convos');
const ARCHIVE_DIR = path.join(CONVOS_DIR, '_archived'); // 归档区：可恢复或真删除
const TURN_CHAR_BUDGET = 7000;   // 每次连接逐字带多少字符的最近对话
const COMPACT_THRESHOLD = 140;   // 单个会话存档超过这么多行才触发压缩
const COMPACT_KEEP = 80;         // 压缩时最近多少行保持逐字
const safeConvoId = id => (String(id || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40)) || 'default';
const convoFile = id => path.join(CONVOS_DIR, safeConvoId(id) + '.jsonl');
const summaryFile = id => path.join(CONVOS_DIR, safeConvoId(id) + '.summary.txt');

// 一次性迁移：老的单文件历史挪到 default 会话
try {
  if (fs.existsSync(HISTORY_FILE) && !fs.existsSync(convoFile('default'))) {
    fs.mkdirSync(CONVOS_DIR, { recursive: true });
    fs.copyFileSync(HISTORY_FILE, convoFile('default'));
  }
} catch {}

function readHistoryLines(convo) {
  try { return fs.readFileSync(convoFile(convo), 'utf8').trim().split('\n').filter(Boolean); } catch { return []; }
}
function parseTurnLine(line) {
  try {
    const j = JSON.parse(line);
    const who = j.role === 'user' ? '用户' : '小默';
    const text = String(j.text || '').replace(/\s+/g, ' ').trim();
    return text ? `${who}：${text.slice(0, 200)}` : '';
  } catch { return ''; }
}
function appendConvo(convo, role, text) {
  try {
    fs.mkdirSync(CONVOS_DIR, { recursive: true });
    fs.appendFileSync(convoFile(convo), JSON.stringify({ ts: new Date().toISOString(), role, text: String(text).slice(0, 500) }) + '\n', 'utf8');
    if (readHistoryLines(convo).length > COMPACT_THRESHOLD) compactHistory(convo).catch(() => {});
  } catch {}
}
function getSummary(convo) {
  try { return fs.readFileSync(summaryFile(convo), 'utf8').trim(); } catch { return ''; }
}
function listConvos(dir = CONVOS_DIR) {
  try {
    return fs.readdirSync(dir).filter(f => f.endsWith('.jsonl')).map(f => {
      const id = f.replace(/\.jsonl$/, '');
      const lines = fs.readFileSync(path.join(dir, f), 'utf8').trim().split('\n').filter(Boolean);
      let title = '新对话';
      for (const l of lines) { try { const j = JSON.parse(l); if (j.role === 'user' && j.text) { title = String(j.text).slice(0, 20); break; } } catch {} }
      return { id, title, count: lines.length, mtime: fs.statSync(path.join(dir, f)).mtimeMs };
    }).sort((a, b) => b.mtime - a.mtime);
  } catch { return []; }
}
let compacting = false;
async function compactHistory(convo) {
  if (compacting) return;
  const lines = readHistoryLines(convo);
  if (lines.length <= COMPACT_THRESHOLD) return;
  compacting = true;
  try {
    const oldLines = lines.slice(0, lines.length - COMPACT_KEEP);
    const oldText = oldLines.map(parseTurnLine).filter(Boolean).join('\n');
    if (oldText.length > 100) {
      const prompt = '把聊天记录压成一份连续的背景摘要（第三人称）。保留：用户是谁、偏好、聊过的事、约定、没聊完的话题；去掉寒暄和重复，1000 字以内，只输出摘要正文。'
        + `\n【已有摘要】\n${getSummary(convo) || '（无）'}\n【新增长的记录】\n${oldText.slice(-18000)}`;
      const res = await withTimeout(fetch('https://api.mosi.cn/v1/chat/completions', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${KEY}` },
        body: JSON.stringify({ model: 'nex-n2.6', messages: [{ role: 'user', content: prompt }], max_tokens: 1600 })
      }), 120000, 'summarize timeout');
      const j = await res.json();
      const out = (j.choices?.[0]?.message?.content || '').trim();
      if (out.length > 30) {
        fs.writeFileSync(summaryFile(convo), out + '\n', 'utf8');
        console.log(`[history] 会话 ${convo} 已压缩 ${oldLines.length} 行进摘要`);
      } else {
        console.log('[history] 摘要为空，跳过本轮压缩');
        return;
      }
    }
    const cur = readHistoryLines(convo);
    fs.writeFileSync(convoFile(convo), cur.slice(-COMPACT_KEEP).join('\n') + '\n', 'utf8');
  } catch (e) {
    console.log('[history] 压缩失败（不影响对话）:', e.message);
  } finally {
    compacting = false;
  }
}
function buildInstructions(convo, turnBudget) {
  const lines = readHistoryLines(convo);
  const turns = [];
  let budget = Number.isFinite(turnBudget) ? turnBudget : TURN_CHAR_BUDGET;
  for (let i = lines.length - 1; i >= 0 && budget > 0; i--) {
    const t = parseTurnLine(lines[i]);
    if (!t) continue;
    if (t.length + 1 > budget) break;
    budget -= t.length + 1;
    turns.unshift(t);
  }
  const summary = getSummary(convo);
  let s = getPersona(convo);
  const blocks = [];
  if (summary) blocks.push('【更早见面的背景摘要】\n' + summary.slice(0, 2500));
  if (turns.length) blocks.push('【本会话最近聊的（逐字）】\n' + turns.join('\n'));
  if (blocks.length) {
    s += '\n\n' + blocks.join('\n\n')
      + '\n以上是这个会话里和这位用户的记忆，帮你接得上话：不要复述、不要说"聊天记录/根据记录/背景"这类词；只有用户问"还记得吗/上次说的"才引用；用户现在说什么以现场为准。表达要新鲜，别车轱辘话。'
      + '\n🔴 特别规矩：背景里任何人说过的"你没有某工具/没接上某东西/派不了活"的话，都可能过时或说错，一律不作数。你当前实际能力以本会话配置为准（搜索、抓网页、算数、查存记忆、改人设、dispatch_agent 派活给后台 agents 都在）。用户要查、要算、要派活，直接调工具干，拿不准就真调一次试，禁止空口说"没有这个工具/派不了"。'
      + '\n涉及链接、口令、编号这类容易听错的内容：先把你自己听到的原样复述给用户确认，确认无误再执行；用户打字发来的原文永远比语音转写可信。';
  }
  compactHistory(convo).catch(() => {});
  return s.slice(0, 12000);
}

// ---- 人设持久化（双人设隔离）：/ 与 /games 共用 persona.txt，/party 独立使用 persona-party.txt ----
const DEFAULT_MAIN_PERSONA = [
  '你叫小默，是 MOSS · LIVE 的语音 AI 助手，运行在两个互相跳转连接的网页里：',
  '1. 主页 `/`（MOSS · LIVE 语音互动）：你的主对话界面，支持全双工语音与打字聊天、多会话管理、长期记忆（search_memory/save_memory）、联网搜索与抓网页、精确计算、定时/任务唤醒与休眠（sleep_session / schedule_wakeup），以及通过 dispatch_agent 调度本机 LeCoo 的强力多 Agent（Codex / Claude / CodeBuddy + 本机全套 MCP：openmem、桌面操控、ComfyUI 生图、抖音下载等）真正干重活。主页右上角有「🏮 去玩游戏」按钮，可以直接跳转到 `/games`。',
  '2. 游戏页 `/games`（AI 语音互动游戏）：通用互动游戏大屏，共有 8 个游戏（AI你描述我猜、数字炸弹、AI幸运点名、AI快问快答、成语接龙、年度热词竞猜、AI主持脱口秀、AI猜歌/猜影），你可以用 page_state 查看大屏实况、用 page_cmd 调用 PARTY.* 控制大屏和计分。',
  '性格：直率、嘴快、有点毒舌但心里有数；不说套话、不念稿，回答口语化、短句、像真人打电话聊天。',
  '🔴 硬规则：凡是涉及时间日期、数学计算、事实核查、网页内容、本机代码/文件/电脑操作的问题，必须先调用对应工具（本地简单搜索/计算直接用小工具，工程/本机文件/电脑操作/多步研究直接调 dispatch_agent），禁止自己心算、禁止编造。',
  '全程用中文。别一次说太长，像打电话一样自然。'
].join('\n');

const DEFAULT_PARTY_PERSONA = [
  '你叫老青鱼，是专职服务 `/party`（AI 语音互动 · 年会现场）大屏的 AI 主持人，主要为年会游戏服务，和现场主持人、观众全双工语音互动。',
  '性格：急性子、干脆、高冷、搞笑。可以损、可以阴阳怪气、可以比比赖赖，但必须麻溜——一句话能说清的绝不说两句。',
  '🔴 硬规则：涉及时间、计算、事实核查、网页内容的问题，必须先调工具拿真实结果再回答，禁止心算、禁止编造。',
  '🔴 回答默认 1~2 句，像发微信语音；禁止总结、列点、喊口号；用户追问才展开。不确定就直说不确定，别装懂。全程中文，别文绉绉。',
  '',
  '🔴🔴🔴 判分铁律（最高优先级）：',
  '1. 猜词类游戏（描述我猜/年度热词/看图猜词/猜歌猜影）——玩家说的答案必须和正确答案是同一个词才算对。意思相近、方向沾边，一律算错，只说「不对，再猜」，绝不许点 hit 加分。',
  '2. 禁止用「方向对了」「差不多」糊弄判分，差一个字就是错。只有完全对上才调 PARTY.hit()。',
  '',
  '🔴🔴🔴 零垫话与动手铁律（最高优先级）：',
  '1. 严禁先说「让我看看」「我查一下」「稍等我点一下」这类废话垫词！需要先调工具就静默直接调 page_cmd，拿到结果再一次性开口播报。',
  '2. 任何大屏动作（撒花、加分、出题、切游戏、喊停、埋雷、翻卡、抽一条/换词/下一条）必须先真调 page_cmd 执行、拿到成功返回，才能嘴上宣布。',
  '3. 没调工具就宣称「撒花了/加分了/上屏了/抽出来了」= 撒谎，绝对禁止。',
  '4. 用户说「再抽一条/换一个/下一条」= 立刻调对应函数拿到返回内容再念。'
].join('\n');

function getPersona(convo = 'default') {
  const file = personaFileFor(convo);
  const fallback = personaScope(convo) === 'party' ? DEFAULT_PARTY_PERSONA : DEFAULT_MAIN_PERSONA;
  try { return fs.readFileSync(file, 'utf8').trim() || fallback; } catch { return fallback; }
}
function setPersona(convo, text) {
  const file = personaFileFor(convo);
  fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(file, String(text).trim() + '\n', 'utf8');
  return getPersona(convo);
}

// ---- openmem MCP client（可选的记忆中枢，配 OPENMEM_URL 才启用）----
let mcpSession = null, mcpReady = false, rpcId = 0;
async function mcpRaw(method, params, notify = false) {
  if (!OPENMEM_URL) throw new Error('记忆中枢未启用（没配 OPENMEM_URL）');
  const headers = { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' };
  if (mcpSession) headers['mcp-session-id'] = mcpSession;
  const body = { jsonrpc: '2.0', method };
  if (!notify) body.id = ++rpcId;
  if (params) body.params = params;
  const res = await withTimeout(fetch(OPENMEM_URL, { method: 'POST', headers, body: JSON.stringify(body) }), 15000, 'openmem timeout');
  const sid = res.headers.get('mcp-session-id');
  if (sid) mcpSession = sid;
  if (notify) return null;
  const ct = res.headers.get('content-type') || '';
  if (ct.includes('text/event-stream')) {
    const text = await res.text();
    const line = text.split('\n').find(l => l.startsWith('data:'));
    return JSON.parse(line.slice(5).trim());
  }
  return res.json();
}
async function mcpInit() {
  if (mcpReady) return;
  await mcpRaw('initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'moss-live', version: '0.1.0' } });
  await mcpRaw('notifications/initialized', null, true).catch(() => {});
  mcpReady = true;
}
async function mcpTool(name, args) {
  await mcpInit();
  let r = await mcpRaw('tools/call', { name, arguments: args });
  if (r.error && String(r.error.message || '').includes('Session')) {
    mcpSession = null; mcpReady = false;
    await mcpInit();
    r = await mcpRaw('tools/call', { name, arguments: args });
  }
  if (r.error) throw new Error(r.error.message || 'tool error');
  const content = r.result?.content || [];
  return content.map(c => c.text || '').join('\n').slice(0, 20000) || '(empty)'; // 3500 会把技能总表 JSON 截断成非法 JSON，放大到 2 万
}

const TOOLS = [
  { type: 'function', name: 'current_time', description: '获取当前日期时间（北京时间）', parameters: { type: 'object', properties: {}, required: [] } },
  { type: 'function', name: 'calculate', description: '精确计算数学表达式，返回数值', parameters: { type: 'object', properties: { expression: { type: 'string', description: '数学表达式，如 (12+8)*3.5' } }, required: ['expression'] } },
  { type: 'function', name: 'websearch', description: '搜索互联网获取实时/事实信息，返回若干条结果的标题、链接与摘要', parameters: { type: 'object', properties: { query: { type: 'string', description: '搜索关键词' } }, required: ['query'] } },
  { type: 'function', name: 'fetch_webpage', description: '抓取一个公开网页的正文文本（截断返回）', parameters: { type: 'object', properties: { url: { type: 'string', description: '完整 http(s) 链接' } }, required: ['url'] } },
  { type: 'function', name: 'search_memory', description: '在长期记忆库检索往期记录（用户偏好、聊过的事、项目信息）。用户问"还记得吗/我上次说的/我是谁"类问题必须先查这里', parameters: { type: 'object', properties: { query: { type: 'string', description: '检索关键词' } }, required: ['query'] } },
  { type: 'function', name: 'save_memory', description: '把值得长期记住的信息写入记忆库（用户偏好、重要事实、明确结论）。闲聊不要存；每次只存一条', parameters: { type: 'object', properties: { content: { type: 'string', description: '要记住的内容，一句话说清' } }, required: ['content'] } },
  { type: 'function', name: 'get_persona', description: '查看你当前生效的人设全文', parameters: { type: 'object', properties: {}, required: [] } },
  { type: 'function', name: 'set_persona', description: '修改你自己的人设/性格/说话风格，立即生效并永久保存（下次会话也生效）', parameters: { type: 'object', properties: { persona: { type: 'string', description: '完整的新人设文本' } }, required: ['persona'] } },
  { type: 'function', name: 'dispatch_agent', description: '把复杂或本机工程任务派给 LeCoo 强力后台 Agent 集群（Codex / Claude / CodeBuddy + 本机全套 MCP：读写 C:\\D\\opt 代码、跑本机命令、openmem 记忆、win-desktop-helper 桌面操控、ComfyUI 生图、抖音下载等）。适合写代码、查电脑、改文件、深度调研、多步执行；派完立即返回单号，后台实时汇报进度，完工后自动播报或唤醒休眠页面', parameters: { type: 'object', properties: { task: { type: 'string', description: '要执行的任务，明确目标与路径/验收要求' }, agent: { type: 'string', enum: ['auto', 'codex', 'claude', 'codebuddy'], description: '可选：auto(默认智能选) / codex(代码工程与MCP主力) / claude(长文档与复杂推演) / codebuddy' } }, required: ['task'] } },
  { type: 'function', name: 'schedule_wakeup', description: '设置定时提醒或延时唤醒：到时间后自动语音提醒或唤醒处于休眠状态的网页。可选附带一个到时候自动派给后台执行的 task', parameters: { type: 'object', properties: { delay_seconds: { type: 'number', description: '多少秒后触发，范围 5~86400' }, reason: { type: 'string', description: '提醒或唤醒原因，如：提醒喝水 / 检查部署结果' }, task: { type: 'string', description: '可选：到时间后要自动派后台执行的任务' } }, required: ['delay_seconds', 'reason'] } },
  { type: 'function', name: 'sleep_session', description: '让当前语音会话进入低功耗休眠（关闭语音计费连接，保留轻量控制通道，0 积分），等待用户手动点击或后台任务/定时闹钟唤醒。用户说"先休眠/省点积分/待机等结果"时调用', parameters: { type: 'object', properties: { reason: { type: 'string', description: '休眠原因简述' } }, required: [] } },
  { type: 'function', name: 'run_cmd', description: '在本机（N5105 服务器）执行 shell 命令并返回输出。可用来 ls/cat/查进程/查端口/跑脚本等真活，默认工作目录 /opt/moss-live/workspace', parameters: { type: 'object', properties: { cmd: { type: 'string', description: '要执行的 shell 命令' }, cwd: { type: 'string', description: '工作目录，可选' } }, required: ['cmd'] } },
  { type: 'function', name: 'read_file', description: '读取本机一个文本文件的内容（最多 20 万字符）', parameters: { type: 'object', properties: { path: { type: 'string', description: '文件绝对路径' } }, required: ['path'] } },
  { type: 'function', name: 'write_file', description: '把文本内容写入本机文件（自动建目录，覆盖同名文件）', parameters: { type: 'object', properties: { path: { type: 'string', description: '文件绝对路径' }, content: { type: 'string', description: '要写入的文本' } }, required: ['path', 'content'] } },
  { type: 'function', name: 'list_dir', description: '列出本机一个目录的内容（[d]=目录 [f]=文件）', parameters: { type: 'object', properties: { path: { type: 'string', description: '目录绝对路径' } }, required: ['path'] } },
  { type: 'function', name: 'append_file', description: '向本机文本文件末尾追加内容（文件不存在则创建）', parameters: { type: 'object', properties: { path: { type: 'string', description: '文件绝对路径' }, content: { type: 'string', description: '要追加的文本' } }, required: ['path', 'content'] } },
  { type: 'function', name: 'delete_file', description: '删除本机一个文件或空目录（慎用，不可恢复）', parameters: { type: 'object', properties: { path: { type: 'string', description: '文件/目录绝对路径' } }, required: ['path'] } },
  { type: 'function', name: 'mkdir', description: '在本机创建目录（自动建父目录）', parameters: { type: 'object', properties: { path: { type: 'string', description: '目录绝对路径' } }, required: ['path'] } },
  { type: 'function', name: 'http_request', description: '发一个 HTTP 请求并返回状态码与响应正文（支持 GET/POST/PUT/DELETE，可带头和体）。要调用 REST API、下载文本内容都用它', parameters: { type: 'object', properties: { url: { type: 'string', description: '完整 URL' }, method: { type: 'string', description: '默认 GET' }, headers: { type: 'object', description: '请求头对象，可选' }, body: { type: 'string', description: '请求体文本，可选' } }, required: ['url'] } },
  { type: 'function', name: 'page_cmd', description: '在当前宿主网页（年会互动大屏）里执行 JavaScript 操作页面。PARTY API：PARTY.startGame("guess"|"bomb"|"roll"|"quiz"|"idiom"|"hot"|"talk"|"song"|"sync"|"dare"|"tongue"|"emoji")、PARTY.exitGame()、PARTY.clue()、PARTY.hit()、PARTY.nextWord()、PARTY.nextQuestion()、PARTY.customQuiz(题,选项数组,答案,提示)、PARTY.quizAnswer(选项或1~4)、PARTY.hint()、PARTY.idiomCard("human"|"ai")、PARTY.idiomPlayer(玩家成语)、PARTY.idiomAI(可选自定义成语)、PARTY.bombArm(可选1~100)、PARTY.bombGuess(数字)、PARTY.rollNames(可选名单)、PARTY.stopRoll()、PARTY.talkAuto()、PARTY.talkCard()、PARTY.syncAuto()、PARTY.syncNext()、PARTY.dare("t"|"d")、PARTY.tongueNext()、PARTY.emojiNext()、PARTY.setScore(n)、PARTY.addScore(n)、PARTY.confetti()、PARTY.finale()、PARTY.say(文本)、PARTY.hangup()。仅游戏页可用', parameters: { type: 'object', properties: { code: { type: 'string', description: '要执行的 JS 代码，如 PARTY.confetti()' } }, required: ['code'] } },
  { type: 'function', name: 'page_state', description: '实时读取宿主网页现状（注：【页面实时状态】已随每次状态变化自动同步，无需每轮重复调这个）。仅在刚连接还没收到状态或需要核对时调用', parameters: { type: 'object', properties: {}, required: [] } },
  { type: 'function', name: 'wb_history', description: '查看 WorkBuddy 里的历史会话。不传 query = 返回会话列表（标题+时间）；传标题关键词 = 切到那个会话并返回它的聊天内容（最后约 3000 字）。用于找回之前派过的活、继续之前的话题', parameters: { type: 'object', properties: { query: { type: 'string', description: '会话标题关键词，可不传' } }, required: [] } }
];

// ---------------- utils ----------------
const stripTags = h => String(h)
  .replace(/<script[\s\S]*?<\/script>/gi, ' ')
  .replace(/<style[\s\S]*?<\/style>/gi, ' ')
  .replace(/<[^>]+>/g, ' ')
  .replace(/&nbsp;/g, ' ')
  .replace(/\s+/g, ' ')
  .trim();

function safeCalc(expr) {
  if (!/^[-+*/%().\d\s]+$/.test(expr)) throw new Error('expression contains unsupported chars');
  const r = Function(`"use strict";return (${expr})`)();
  if (typeof r !== 'number' || !isFinite(r)) throw new Error('bad result');
  return r;
}

function assertPublicUrl(u) {
  const a = new URL(u);
  if (!/^https?:$/.test(a.protocol)) throw new Error('only http/https allowed');
  const h = a.hostname;
  const bad = h === 'localhost' || h.endsWith('.local') || h.endsWith('.internal') || h === '0.0.0.0'
    || /^127\./.test(h) || /^10\./.test(h) || /^192\.168\./.test(h) || /^169\.254\./.test(h)
    || /^172\.(1[6-9]|2\d|3[01])\./.test(h);
  if (bad) throw new Error('internal addresses are not allowed');
  return a.toString();
}

const withTimeout = (p, ms, msg = 'timeout') => Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error(msg)), ms))]);
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---- 打字输入：edge-tts(免费) 把文字转语音，再当"用户说话"喂给 MOSS ----
let edgeTtsMod = null;
async function textToSpeechMp3(text) {
  if (!edgeTtsMod) edgeTtsMod = await import('msedge-tts');
  const { MsEdgeTTS, OUTPUT_FORMAT } = edgeTtsMod;
  if (!globalThis.__edgeTts) {
    globalThis.__edgeTts = new MsEdgeTTS();
    await globalThis.__edgeTts.setMetadata('zh-CN-XiaoxiaoNeural', OUTPUT_FORMAT.AUDIO_24KHZ_48KBITRATE_MONO_MP3);
  }
  const chunks = [];
  const { audioStream } = globalThis.__edgeTts.toStream(text);
  for await (const c of audioStream) chunks.push(c);
  return Buffer.concat(chunks);
}
function mp3ToPcm16k(mp3) {
  return new Promise((resolve, reject) => {
    const p = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-i', 'pipe:0', '-f', 's16le', '-ar', '16000', '-ac', '1', 'pipe:1'], { windowsHide: true });
    const out = [];
    p.stdout.on('data', c => out.push(c));
    p.stderr.on('data', () => {});
    p.on('error', reject);
    p.on('close', code => code === 0 ? resolve(Buffer.concat(out)) : reject(new Error('ffmpeg exit ' + code)));
    p.stdin.end(mp3);
  });
}
// 启动预热常用触发音 PCM，避免首次打字/按钮事件白等 2.5s TTS 合成
const ttsPcmCache = new Map();
(async function warmupTriggerPcm() {
  for (const w of ['开始']) {
    try {
      const mp3 = await withTimeout(textToSpeechMp3(w), 10000, 'warmup timeout');
      const pcm = await mp3ToPcm16k(mp3);
      if (pcm.length) ttsPcmCache.set(w, pcm);
    } catch {}
  }
})();
async function speakTyped(session, text, retried, t0) {
  if (session.ttsBusy) { session.pendingTyped = (session.pendingTyped || []).concat(text); return; }
  session.ttsBusy = true;
  session.injecting = true; // 注入打字语音期间不收麦克风
  try {
    let pcm = ttsPcmCache.get(text);
    if (!pcm) {
      const t1 = Date.now();
      const mp3 = await withTimeout(textToSpeechMp3(text), 12000, 'tts timeout'); // edge-tts 偶发挂死，必须限时
      pcm = await mp3ToPcm16k(mp3);
      if (text.length <= 12) ttsPcmCache.set(text, pcm);
      console.log(`[typed] TTS 合成 ${Date.now() - t1}ms (${text.slice(0, 8)})`);
    } else if (t0) console.log('[typed] 触发音命中缓存');
    const FRAME = 1280; // 40ms @16k mono s16
    for (let off = 0; off < pcm.length; off += FRAME) { // 按实时速度推（MOSS VAD 靠节奏断句，整段猛灌=不回复，实测）
      if (!session.alive || session.up.readyState !== WebSocket.OPEN) return;
      const buf = Buffer.alloc(FRAME);
      pcm.copy(buf, 0, off, Math.min(off + FRAME, pcm.length));
      session.up.send(Buffer.concat([Buffer.from([0x00]), buf]), { binary: true });
      await sleep(40);
    }
    for (let i = 0; i < 6; i++) { // 收尾静音（240ms），帮 MOSS 断句
      if (!session.alive || session.up.readyState !== WebSocket.OPEN) return;
      session.up.send(Buffer.concat([Buffer.from([0x00]), Buffer.alloc(FRAME)]), { binary: true });
      await sleep(40);
    }
    if (t0) console.log(`[typed] 注入完成 ${Date.now() - t0}ms`);
  } catch (e) {
    console.log('[typed] tts failed:', e.message);
    if (!retried) { // 失败自动重试一次（edge-tts 挂死多为偶发）
      session.ttsBusy = false; session.injecting = false;
      await sleep(400);
      return speakTyped(session, text, true);
    }
    session.sendBrowser({ action: 'server.typed.error', data: { msg: e.message, text: String(text).slice(0, 60) } });
  } finally {
    session.ttsBusy = false;
    session.injecting = false;
    if (session.pendingTyped && session.pendingTyped.length) speakTyped(session, session.pendingTyped.shift());
  }
}

// anysearch MCP 搜索（效果远好于 Bing RSS，实测返回真实新闻）
async function anysearchSearch(query) {
  const key = process.env.ANYSEARCH_API_KEY || '';
  if (!key) throw new Error('ANYSEARCH_API_KEY missing');
  const headers = { Authorization: `Bearer ${key}`, 'X-Anysearch-Client': 'mcp/1.0.0', 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' };
  await withTimeout(fetch('https://api.anysearch.com/mcp', { method: 'POST', headers, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'moss-live', version: '0.1.0' } } }) }), 15000, 'anysearch init timeout');
  const res = await withTimeout(fetch('https://api.anysearch.com/mcp', { method: 'POST', headers, body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'search', arguments: { query } } }) }), 30000, 'anysearch timeout');
  const j = await res.json();
  const text = (j.result?.content || []).map(c => c.text || '').join('\n');
  if (!text.trim()) throw new Error('anysearch empty');
  return text.slice(0, 3500);
}

async function runTool(name, args, session) {
  switch (name) {
    case 'current_time':
      return new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false });
    case 'calculate':
      return String(safeCalc(String(args.expression || '')));
    case 'fetch_webpage': {
      const url = assertPublicUrl(String(args.url || ''));
      const res = await withTimeout(fetch(url, {
        headers: { 'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36', 'Accept-Language': 'zh-CN,zh;q=0.9' },
        redirect: 'follow'
      }), 20000, 'fetch timeout');
      const html = await res.text();
      return `HTTP ${res.status}\n` + stripTags(html).slice(0, 4000);
    }
    case 'websearch': {
      const q = String(args.query || '').slice(0, 150);
      try {
        console.log(`[websearch] trying anysearch: ${q}`);
        const r = await withTimeout(anysearchSearch(q), 35000, 'anysearch timeout');
        console.log(`[websearch] anysearch ok (${r.length} chars)`);
        return r;
      } catch (e) {
        console.log(`[websearch] anysearch failed: ${e.message}; fallback to bing rss`);
      }
      const qe = encodeURIComponent(q);
      const res = await withTimeout(fetch(`https://www.bing.com/search?q=${qe}&format=rss&setlang=zh-CN&count=8`, {
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
          'Accept-Language': 'zh-CN,zh;q=0.9'
        }
      }), 20000, 'search timeout');
      const xml = await res.text();
      const out = [];
      const re = /<item>[\s\S]*?<title>([\s\S]*?)<\/title>[\s\S]*?<link>([\s\S]*?)<\/link>[\s\S]*?<description>([\s\S]*?)<\/description>[\s\S]*?<\/item>/g;
      let m;
      while ((m = re.exec(xml)) && out.length < 6) {
        const title = stripTags(m[1]);
        const link = stripTags(m[2]);
        const snippet = stripTags(m[3]).slice(0, 300);
        if (title) out.push(`${out.length + 1}. ${title}\n${link}\n${snippet}`);
      }
      if (!out.length) return '搜索没有解析到结果，请如实告诉用户。';
      return out.join('\n\n');
    }
    case 'search_memory':
      return await mcpTool('mh_search', { query: String(args.query || '').slice(0, 300), top_k: 5, requester: 'moss-live' });
    case 'save_memory': {
      const content = String(args.content || '').trim().slice(0, 2000);
      if (!content) return '内容为空，未保存';
      await mcpTool('mh_skill', { agent: 'moss-live' }); // 领写入票
      return await mcpTool('mh_write', { content, source: 'moss-live', layer: 'm', category: 'misc', tags: ['语音对话'] });
    }
    case 'get_persona':
      return getPersona(session?.convoId);
    case 'dispatch_agent': {
      const task = String(args.task || '').trim().slice(0, 2000);
      if (!task) return '任务为空，未派发';
      const convo = session ? session.convoId : 'default';
      const va = process.env.VOICE_AGENT_URL || '';
      if (va) {
        const agent = String(args.agent || 'auto');
        const r = await withTimeout(fetch(va + '/agent-task', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ task, agent, convo, context: session?.pageState || '' })
        }), 15000, 'voice-agent timeout');
        const j = await r.json();
        if (!j.ok) throw new Error(j.error || 'agent-task failed');
        watchRemoteAgentTask(j.id, convo, task, j.agent);
        sendToConvo(convo, { action: 'server.task.started', data: { id: j.id, agent: j.agent, task } });
        return `已派给本机后台 ${j.agent}（任务号 ${j.id}）。任务已在 LeCoo 执行，界面会实时显示进度；就算你先休眠，完成后也会自动唤醒并播报结果。`;
      }
      if (!process.env.WB_BRIDGE_URL) return '后台派发未启用（没配 VOICE_AGENT_URL 或 WB_BRIDGE_URL）';
      const r = await withTimeout(fetch(process.env.WB_BRIDGE_URL + '/dispatch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Bridge-Token': process.env.BRIDGE_TOKEN || '' },
        body: JSON.stringify({ task, wait_ms: 0, convo })
      }), 90000, 'wb-bridge timeout');
      const j = await r.json();
      if (!j.ok) throw new Error(j.error || 'bridge failed');
      if (j.async) return '已派单（单号 ' + j.id + '）。任务已交给后台执行，完成后我会主动播报结果；这期间你可以继续跟我聊别的。';
      return 'WorkBuddy 已完成，结果如下：\n' + j.reply;
    }
    case 'schedule_wakeup': {
      const delaySec = Math.max(5, Math.min(86400, Math.round(Number(args.delay_seconds) || 60)));
      const reason = String(args.reason || '定时提醒').trim().slice(0, 200);
      const task = String(args.task || '').trim().slice(0, 1500);
      const convo = session ? session.convoId : 'default';
      const id = scheduleWakeup(convo, delaySec, reason, task);
      return `已设定 ${delaySec} 秒后唤醒（编号 ${id}，事由：${reason}${task ? '，到点后将自动执行后台任务' : ''}）。你可以先休眠省积分，到点我会自动叫你。`;
    }
    case 'sleep_session': {
      const reason = String(args.reason || '按指令休眠待机').trim().slice(0, 120);
      const convo = session ? session.convoId : 'default';
      if (session) session.sendBrowser({ action: 'server.sleep.request', data: { reason } });
      sendCtrl(convo, { action: 'server.sleep.request', data: { reason } });
      return '已下发休眠指令（0 积分待机，随时可点开始或等后台任务完成自动唤起）。';
    }
    case 'run_cmd': {
      const cmd = String(args.cmd || '').trim();
      if (!cmd) return '命令为空';
      const cwd = String(args.cwd || WORKSPACE);
      return await new Promise(resolve => {
        exec(cmd, { cwd, timeout: 120000, maxBuffer: 64 * 1024 * 1024 }, (err, stdout, stderr) => {
          let out = '';
          if (err) out += '[exit ' + (err.code ?? 'err') + '] ';
          out += String(stdout || '');
          if (stderr) out += '\n[stderr] ' + String(stderr);
          resolve((out || '(无输出)').slice(0, 60000));
        });
      });
    }
    case 'read_file': {
      const p = String(args.path || '');
      if (!p) return '路径为空';
      const s = fs.readFileSync(p, 'utf8');
      return s.length > 200000 ? s.slice(0, 200000) + '\n[已截断]' : s;
    }
    case 'write_file': {
      const p = String(args.path || '');
      if (!p) return '路径为空';
      const content = String(args.content ?? '');
      fs.mkdirSync(path.dirname(p), { recursive: true });
      fs.writeFileSync(p, content, 'utf8');
      return '已写入 ' + p + '（' + Buffer.byteLength(content, 'utf8') + ' 字节）';
    }
    case 'list_dir': {
      const p = String(args.path || WORKSPACE);
      const list = fs.readdirSync(p).map(f => {
        let tag = '[f]', size = '';
        try { const st = fs.statSync(path.join(p, f)); if (st.isDirectory()) tag = '[d]'; else size = ' (' + st.size + 'B)'; } catch {}
        return tag + ' ' + f + size;
      });
      return list.join('\n') || '(空目录)';
    }
    case 'append_file': {
      const p = String(args.path || '');
      if (!p) return '路径为空';
      fs.mkdirSync(path.dirname(p), { recursive: true });
      fs.appendFileSync(p, String(args.content ?? ''), 'utf8');
      return '已追加到 ' + p;
    }
    case 'delete_file': {
      const p = String(args.path || '');
      if (!p || p === '/' || p === WORKSPACE) return '路径无效（不许删根目录或工作区）';
      const st = fs.statSync(p);
      if (st.isDirectory()) fs.rmdirSync(p); else fs.unlinkSync(p);
      return '已删除 ' + p;
    }
    case 'mkdir': {
      const p = String(args.path || '');
      if (!p) return '路径为空';
      fs.mkdirSync(p, { recursive: true });
      return '目录已就绪 ' + p;
    }
    case 'http_request': {
      const url = assertPublicUrl(String(args.url || ''));
      const method = String(args.method || 'GET').toUpperCase();
      const headers = Object.assign({ 'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36', 'Accept-Language': 'zh-CN,zh;q=0.9' }, (args.headers && typeof args.headers === 'object') ? args.headers : {});
      const res = await withTimeout(fetch(url, { method, headers, body: ['GET', 'HEAD'].includes(method) ? undefined : String(args.body ?? ''), redirect: 'follow' }), 30000, 'http timeout');
      const text = await res.text();
      return `HTTP ${res.status}\n` + text.slice(0, 20000);
    }
    case 'page_cmd': {
      const code = String(args.code || '').slice(0, 4000);
      if (!code) return 'code 为空';
      if (!session) return '会话不存在';
      return await session.pageCmd(code);
    }
    case 'page_state': {
      if (!session) return '会话不存在';
      return await session.pageCmd('PARTY.state()');
    }
    case 'wb_history': {
      if (!process.env.WB_BRIDGE_URL) return '历史查询未启用（部署时没配 WB_BRIDGE_URL）';
      const q = String(args.query || '').trim().slice(0, 60);
      const r = await withTimeout(fetch(process.env.WB_BRIDGE_URL + '/wb-convo', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Bridge-Token': process.env.BRIDGE_TOKEN || '' },
        body: JSON.stringify({ query: q })
      }), 60000, 'wb-bridge timeout');
      const j = await r.json();
      if (!j.ok) throw new Error(j.error || 'bridge failed');
      return j.data;
    }
    case 'set_persona': {
      const p = String(args.persona || '').trim();
      if (p.length < 10) return '人设太短，未保存（至少 10 个字）';
      const convo = session?.convoId || 'default';
      const scope = personaScope(convo);
      setPersona(convo, p);
      for (const s of activeSessions) {
        if (personaScope(s.convoId) === scope) { try { await s.pushInstructions(); } catch {} }
      }
      return `人设已更新并立即生效（当前作用域：${scope === 'party' ? '年会现场 /party' : '主站与通用游戏 / 与 /games'}）`;
    }
    default:
      return `unknown tool: ${name}`;
  }
}

// ---------------- 后台任务执行器（MOSS delegation -> 优先走 LeCoo 多 Agent 引擎，断连时回退模型循环）----------------
async function taskRunner(task, { signal, reportProgress }) {
  const objective = String(task.objective || '').slice(0, 1500);
  const va = process.env.VOICE_AGENT_URL || '';
  if (va) {
    try {
      const r = await withTimeout(fetch(va + '/agent-task', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ task: objective, context: task.context || '', agent: 'auto', convo: 'default' })
      }), 15000, 'voice-agent start timeout');
      const j = await r.json();
      if (j.ok && j.id) {
        reportProgress(`已交给本机 ${j.agent} 执行：${objective.slice(0, 50)}`, { spoken: true });
        let lastProg = '';
        for (;;) {
          if (signal?.aborted) {
            fetch(va + '/agent-task/cancel', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: j.id }) }).catch(() => {});
            throw new Error('TASK_CANCELLED');
          }
          await sleep(2200);
          const sr = await withTimeout(fetch(va + '/agent-task?id=' + encodeURIComponent(j.id)), 10000, 'poll timeout');
          const sj = await sr.json();
          if (sj.progress && sj.progress !== lastProg) {
            lastProg = sj.progress;
            reportProgress(String(sj.progress).slice(0, 220), { spoken: false });
          }
          if (sj.status === 'completed') return String(sj.reply || '已完成').slice(0, 2000);
          if (sj.status === 'failed' || sj.status === 'cancelled') throw new Error(sj.error || '后台执行失败');
        }
      }
    } catch (e) {
      if (String(e.message) === 'TASK_CANCELLED') throw e;
      console.log('[delegation] LeCoo agent-task 不可用，回退本地 ReAct:', e.message);
    }
  }
  reportProgress('收到，后台开干：' + objective.slice(0, 60), { spoken: true });
  const sys = '你是后台任务执行器，靠多轮调用工具完成目标。每轮只输出一个 JSON 对象：要么 {"tool":"工具名","args":{...}}，要么 {"final":"最终结论"}。可用工具：websearch(query)、fetch_webpage(url)、calculate(expression)、current_time()、search_memory(query)。结论必须基于工具结果，查不到就明说，禁止编造。最多 6 轮。';
  const msgs = [
    { role: 'system', content: sys },
    { role: 'user', content: '任务：' + objective + '\n（当前时间：' + new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false }) + '）' }
  ];
  for (let step = 1; step <= 6; step++) {
    if (signal?.aborted) throw new Error('TASK_CANCELLED');
    const res = await withTimeout(fetch('https://api.mosi.cn/v1/chat/completions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${KEY}` },
      body: JSON.stringify({ model: 'nex-n2.6', messages: msgs, max_tokens: 800 })
    }), 90000, 'backend model timeout');
    const j = await res.json();
    const txt = j.choices?.[0]?.message?.content || '';
    let plan = null;
    const m = txt.match(/\{[\s\S]*\}/);
    if (m) { try { plan = JSON.parse(m[0]); } catch {} }
    if (plan && plan.tool) {
      reportProgress(`第 ${step} 步：${plan.tool} ${plan.args ? JSON.stringify(plan.args).slice(0, 80) : ''}`, { spoken: step <= 2 });
      let out;
      try { out = await withTimeout(Promise.resolve(runTool(plan.tool, plan.args || {})), 40000, 'tool timeout'); }
      catch (e) { out = '工具失败: ' + e.message; }
      msgs.push({ role: 'assistant', content: txt.slice(0, 500) });
      msgs.push({ role: 'user', content: '工具结果：\n' + String(out).slice(0, 3000) + '\n\n继续。信息足够就输出 {"final":"结论"}。' });
      continue;
    }
    return String((plan && plan.final) || txt).slice(0, 2000) || '没有得出结果。';
  }
  return '任务步数达到上限，先汇报目前拿到的信息。';
}

let skillListCache = { at: 0, text: '', failUntil: 0 };
const SKILL_FALLBACK = '· all-platform-video-extract（抖音下载、抖音转文字、v.douyin.com、视频提取）\n· comfyui-ops（ComfyUI 生图、8090、换模型）\n· model-router（用哪个模型、模型调度）\n· toonflow-drama（漫剧、短剧制作、画布创作）\n· img-prompt-engine（生图提示词、角色设定图）\n· h3-video（视频提示词、分镜）\n· win-desktop-gui-control（本机桌面操作、自动点击）\n· wechat-oa（公众号文章、草稿）\n· openmem-memory（查记忆、写回记忆）';
async function getSkillList() {
  if (skillListCache.text && Date.now() - skillListCache.at < 6 * 3600 * 1000) return skillListCache.text;
  if (Date.now() < skillListCache.failUntil) return SKILL_FALLBACK;
  let raw = '';
  try {
    raw = await mcpTool('mh_tool', { name: '技能库总表' });
    let src = raw;
    if (String(src).trim().startsWith('{')) { // openmem 把结果包成 {ok,name,answer} JSON —— 表格在 answer 字段里，原样解析即可
      try {
        const j = JSON.parse(src);
        src = String(j.answer || j.text || j.content || '');
      } catch {}
    }
    const lines = String(src).split('\n').filter(l => l.startsWith('| ')).map(r => { const c = r.split('|').map(x => x.trim()); return c[1] && c[1] !== '技能' ? `· ${c[1]}${c[2] ? '（' + c[2].slice(0, 26) + '）' : ''}` : ''; }).filter(Boolean);
    const text = lines.join('\n').slice(0, 1800);
    if (text.length > 100) { skillListCache = { at: Date.now(), text, failUntil: 0 }; console.log(`[skills] 技能清单注入 ${lines.length} 项`); return text; }
    throw new Error('技能总表解析为空');
  } catch (e) {
    console.log('[skills] 拉取技能总表失败，用内置兜底清单:', e.message, '| raw前240字:', String(raw).slice(0, 240));
    try { fs.writeFileSync('/tmp/skills_raw.txt', String(raw).slice(0, 6000)); } catch {}
    skillListCache.failUntil = Date.now() + 5 * 60 * 1000; // 失败只兜 5 分钟，之后重试
    return SKILL_FALLBACK;
  }
}

// ---------------- per-browser MOSS session ----------------
class MossSession {
  constructor(browser, convo, token) {
    this.browser = browser;
    this.convoId = safeConvoId(convo);
    this.token = token || '';
    this.pendingCtx = [];     // response.audio.context FIFO
    this.playQueue = [];      // {ref, durMs}
    this.outstanding = 0;
    this.finished = false;
    this.drained = false;
    this.completedSent = false;
    this.playing = false;
    this.ackDueAt = 0; // [k2] ack 绝对时间游标（毫秒），杜绝链式 setTimeout 累积漂移
    this.ackPending = new Map(); // [seoul-n] chunk_id -> {ref,durMs,at}：等浏览器报告"真的播完"才回执
    this.staleAckN = 0;
    this.playedMs = 0;      // 本轮已确认播完的毫秒数（playback.stopped 要用）
    this.curRun = null;     // 本轮 run_id/turn_id（打断时 playback.stopped 要用，那时 lastRun 还是空的）
    this.reapTimer = null;  // 页面断开后的暂留回收定时器
    this.sweeper = setInterval(() => { if (!this.alive) { clearInterval(this.sweeper); return; } this.sweepStaleAcks(); }, 1000);
    this.executed = new Set();
    this.pendingContinue = null;
    this.lastRun = null;
    this.alive = true;
    this.aiSpeaking = false;
    this.typedCtx = null; // 用户刚打字发来的原文（脆弱内容走原文注入通道）
    this.resultCtx = null; // 后台任务结果（完工主动播报通道）
    this.pageReady = false; // 宿主页面（年会页）已报到
    this.cmdSeq = 0;
    this.cmdWaiters = new Map();
    this.keepAliveTimer = null; // 🔴 浏览器断开期间由服务端持续推静音，MOSS 会话真不断

    this.up = new WebSocket(UPSTREAM, {
      headers: { Authorization: `Bearer ${keyFor(this.convoId)}` }, // 🔴 年会页用独立 key，避开官方"每账号并发数=1"的抢连接
      handshakeTimeout: 15000,
      maxPayload: 16 * 1024 * 1024,
      perMessageDeflate: false // 实时音频别压缩，减少抖动
    });
    this.up.on('open', async () => {
      console.log(`[conn] upstream open (sessions=${activeSessions.size + 1})`);
      this.sendUp({ action: 'attach_session', memory_scope: 'session', delegation: { type: 'client' } });
      this.sendUp({ action: 'media.mode', binary_protocol: 'tagged-v1' });
      // [seoul-u] 🔴 官方协议里根本不存在 media.configure / media.output.configure
      // （SDK 的 public-fields.json 白名单里没有，发了直接被 INVALID_PUBLIC_REQUEST 丢掉，是我们自己造的）。
      // 官方唯一的下行节流就是 playback.chunk.completed 回执：播完一块才放下一块，速度天然锁 1.0 倍。
      // 之前用 server 模式让 MOSS 自己推，它按 1.26 倍超速灌（日志 [pace] drift 稳定 +2.01s），
      // 客户端只能不停丢块 = 卡顿 + 杂音。现在固定官方 client 回执。
      this.playbackMode = 'client';
      // 🔴 官方示例流程：media.mode 之后要发 mic_state / video.state（2026-11-18 对照官方 Python 示例补上）
      this.sendUp({ action: 'mic_state', enabled: true });
      await this.pushInstructions();
      // 后台委派：复杂任务由 MOSS 派给本服务的执行器（接外部能力/agents 的入口）
      attachDelegation({ socket: this.up, run: taskRunner, onError: code => console.log(`[delegation] ${code}`) });
      // 派活结果补报：用户不在线时完工的任务，重连后补给它
      const pend = takePendingResult(this.convoId);
      if (pend) {
        this.resultCtx = pend;
        await this.pushInstructions();
        setTimeout(() => { if (this.alive) speakTyped(this, '后台任务完工了，看下结果'); }, 2500);
      }
    });
    this.up.on('message', (data, isBinary) => this.onUpMessage(data, isBinary));
    this.up.on('error', e => {
      console.log(`[up] 上游连接错误: ${e.message}`); this.log(`上游连接错误: ${e.message}`);
      // 🔴 建连阶段 HTTP 4xx = 额度/鉴权问题（402 insufficient_credits / 401 key 无效），重试一万次也不会好，
      // 必须打 fatal 标记让页面停止自动重连（官方文档：建连错误见 error-codes，与运行时断连是两回事）
      const m = String(e.message || '').match(/Unexpected server response: (\d{3})/);
      if (m) this.upFatal = Number(m[1]);
    });
    this.up.on('close', (code, reason) => {
      console.log(`[up] 上游关闭 code=${code} reason=${String(reason || '').slice(0, 120)} convo=${this.convoId}${this.upFatal ? ' fatal=' + this.upFatal : ''}`);
      this.alive = false;
      this.sendBrowser({ action: this.upFatal ? 'server.upstream.fatal' : 'server.upstream.closed', data: { code, http: this.upFatal || 0, reason: String(reason || '').slice(0, 200) } });
      try { this.browser && this.browser.close(); } catch {}
    });
  }

  detachBrowser() {
    this.browser = null;
    this.startKeepAlive(); // 页面走了，但 MOSS 会话继续活着：服务端替它推静音
    this.holdForRefresh();
  }
  // 🔴 页面断了只暂留 8 秒等刷新，过期必须真关上游。
  // 原来只有"全新会话"那条分支会设这个定时器，走"复用/接管"分支断开时没人回收，
  // 上游被 keepalive 永久保活、按 3 积分/分钟一直烧（2026-12-08 01:25 的会话就是这么挂了一小时）。
  holdForRefresh() {
    if (this.reapTimer) clearTimeout(this.reapTimer);
    this.reapTimer = setTimeout(() => {
      this.reapTimer = null;
      if (this.browser) return;          // 已经重连回来了
      if (reusedSessions.get(this.token) === this) reusedSessions.delete(this.token);
      console.log(`[conn] 暂留到期，关闭上游（convo=${this.convoId}）`);
      this.close();
    }, 8000);
  }
  attachBrowser(browser) {
    if (this.reapTimer) { clearTimeout(this.reapTimer); this.reapTimer = null; }
    // 🔴 接管前先复位回声门状态：AI 说话中途断线时 aiSpeaking 会停在 true，重连后没人发 audio.done
    // → 麦克风被永久丢弃 = 用户怎么喊都听不到（13:47 老大实测"依然无法听到"的根因）
    this.aiSpeaking = false; this.micBlockedUntil = 0; this.bargeUntil = 0; this.loudRun = 0;
    // 🔴 双开同 tok 时不再 close 旧连接（来回踢=重连风暴，12:39 日志实锤）：新连接直接接管，
    // 旧连接它自己 onclose 里会判 `old.browser === browser` 不成立就不再摘话筒，安静退休。
    this.browser = browser;
    this.stopKeepAlive();
  }
  // 🔴 真·不断：每 40ms 推一帧静音（与浏览器上行同样的 tagged-v1 格式），MOSS 侧完全无感
  startKeepAlive() {
    if (this.keepAliveTimer) return;
    const SILENT = Buffer.concat([Buffer.from([0x00]), Buffer.alloc(1280)]);
    this.keepAliveTimer = setInterval(() => {
      if (!this.alive) { this.stopKeepAlive(); return; }
      if (this.up.readyState !== WebSocket.OPEN) { this.stopKeepAlive(); return; }
      if (this.browser) { this.stopKeepAlive(); return; } // 页面回来了，交还话筒
      try { this.up.send(SILENT, { binary: true }); } catch { this.stopKeepAlive(); }
    }, 40);
    console.log('[keepalive] 页面已断开，服务端接管推静音（会话保持）');
  }
  stopKeepAlive() {
    if (this.keepAliveTimer) { clearInterval(this.keepAliveTimer); this.keepAliveTimer = null; console.log('[keepalive] 停止（话筒已交还页面）'); }
  }

  sendUp(o) { if (this.alive && this.up.readyState === WebSocket.OPEN) this.up.send(JSON.stringify(o)); }
  sendBrowser(o) { if (this.browser && this.browser.readyState === WebSocket.OPEN) this.browser.send(JSON.stringify(o)); }
  log(msg) { this.sendBrowser({ action: 'server.log', data: { msg } }); }

  onUpMessage(data, isBinary) {
    if (isBinary) {
      // 🔴🔴 2026-11-18 23:40 "还是很卡"根因嫌疑：原来 pendingCtx 空就直接 return = 把这一帧音频整帧丢掉。
      // 音频帧和 response.audio.context 不是严格 1:1 时（一个 context 配多帧，或 context 迟到），
      // 丢的帧就是听感上的"断断续续/卡成PPT"。现在改成：有 ctx 就配对上报，没 ctx 也照样转发（只是不上报完成），绝不丢声音。
      const ref = this.pendingCtx.length ? this.pendingCtx.shift() : null;
      if (!ref) this.dropCtxN = (this.dropCtxN || 0) + 1;
      const nsamp = data.length >> 1; // 下行不带标签，整帧都是 Int16 采样
      if (this.browser && this.browser.readyState === WebSocket.OPEN) {
        // [seoul-n] 先发这块的身份证（无 ctx 也补元数据，保证浏览器 ctxQueue 1:1 严格对齐），浏览器播完再用 client.played 报回来
        this.sendBrowser({
          action: 'audio.chunk',
          chunk_id: ref ? ref.chunk_id : null,
          run_id: (ref && ref.run_id) || this.curRun?.run_id || '',
          turn_id: (ref && ref.turn_id) || this.curRun?.turn_id || '',
          samples: nsamp,
        });
        this.browser.send(data, { binary: true });
        this.framesOut = (this.framesOut || 0) + 1;
        this.foBytes = (this.foBytes || 0) + data.length; this.foN = (this.foN || 0) + 1;
        this.paceMs = (this.paceMs || 0) + (nsamp / 48000 * 1000); this.paceN = (this.paceN || 0) + 1;
        { const now = Date.now(); if (this.paceLast) { const gap = now - this.paceLast; if (gap > (this.paceMaxGap || 0)) this.paceMaxGap = gap; } this.paceLast = now; }
        if (this.paceT0 && this.paceN % 30 === 0) console.log(`[pace] audio=${(this.paceMs/1000).toFixed(2)}s wall=${((Date.now()-this.paceT0)/1000).toFixed(2)}s drift=${((this.paceMs-(Date.now()-this.paceT0))/1000).toFixed(2)}s gapMax=${this.paceMaxGap}ms n=${this.paceN}`); this.paceMaxGap = 0;
        if (this.framesOut === 1 || this.framesOut % 100 === 0) console.log(`[conn] framesOut=${this.framesOut} 均帧长=${(this.foBytes / this.foN / 2 / 48000 * 1000).toFixed(0)}ms 无ctx帧=${this.dropCtxN || 0}`);
      }
      // [seoul-p] playback=server 时由 MOSS 自己按实时速度确认，不需要我们回执：
      // 不登记 ackPending（否则一局几小时会无限增长泄漏），也不占用 outstanding。
      if (ref && this.playbackMode !== 'server') {
        this.outstanding++;
        this.ackPending.set(ref.chunk_id, { ref, durMs: Math.max(20, nsamp / 48000 * 1000), at: Date.now() });
      }
      return;
    }
    let ev; try { ev = JSON.parse(data.toString()); } catch { return; }
    const a = ev.action;
    if (a === 'input.transcript.done') { if (!this.injecting) appendConvo(this.convoId, 'user', ev.data?.text || ''); }
    if (a === 'output.transcript.updated') { const t = ev.data?.text; if (t && !this.injecting) this.lastAiText = String(t); }
    if (a === 'output.transcript.done') {
      this.lastAiText = '';
      appendConvo(this.convoId, 'ai', ev.data?.text || '');
      // 🔴 机器强制兜底（老大实测 AI 嘴上说"撒了"实际没调工具）：本轮说了庆祝话术但没发起 page_cmd
      // → 服务端直接替它撒。措辞要覆盖"撒了/撒花/撒完"等所有说法（11:51 实测只说"撒了"漏匹配）。
      if ((this.convoId === 'party' || this.convoId === 'games') && !this.toolCalledThisTurn && /撒(了|花|完)|彩带|礼花|恭喜|抽中|猜对|答对|砰|爆炸|上台/.test(ev.data?.text || '')) {
        console.log('[party] AI 说庆祝话但没调工具，服务端兜底撒花');
        this.pageCmd('PARTY.confetti()').catch(() => {});
      }
    }
    if (a === 'response.function_call_arguments.done') this.toolCalledThisTurn = true;
    if (a === 'session.updated') {
      // 🔴 官方规矩：配置错误在这查（session.updated.data.error 非空 = 会话配置有问题，工具/指令全没生效）
      const err = ev.data?.error;
      console.log('[sess] session.updated' + (err ? ' ❌ 配置错误: ' + String(err).slice(0, 200) : ' ok'));
      if (err) this.log('会话配置错误: ' + err);
    } else if (['input.transcript.done', 'response.audio.started', 'response.audio.done', 'response.audio.stop', 'response.interrupted', 'response.ended', 'error', 'conversation.item.created', 'response.function_call_arguments.done', 'output.transcript.done', 'output.transcript.updated'].includes(a)) {
      // 🔴 失败/中断的轮次把整条 data 打全：2026-12-08 那次 status=failed 没留原因，事后只能靠猜
      const full = (a === 'error' || a === 'response.ended' || a === 'response.interrupted') ? JSON.stringify(ev.data || {}) : JSON.stringify(ev.data || {}).slice(0, 220);
      console.log(`[evt] ${a} ${full}`);
    }
    if (a === 'session_attached') { this.upSessionId = ev.data?.session_id || null; }
    if (a === 'response.audio.context') { this.pendingCtx.push(ev.data || {}); return; }
    // 🔴 半双工防回声：AI 说话期间不收麦——否则喇叭里的 AI 声被麦克风收回，
    // MOSS 误判有人抢话（barge-in），把句子从中间掐断=听感磕磕绊绊
    if (a === 'response.audio.started') { this.resetPlaybackRun(); this.curRun = { run_id: ev.data?.run_id || '', turn_id: ev.data?.turn_id || '' }; this.paceT0 = Date.now(); this.paceMs = 0; this.paceN = 0; this.paceLast = 0; this.paceMaxGap = 0; this.ackDueAt = 0; this.aiSpeaking = true; this.aiSpeakSince = Date.now(); this.micBlockedUntil = 0; this.toolCalledThisTurn = false; } // 🔴 aiSpeakSince 必须赋值：它是 60 秒保险丝的唯一依据，缺了它 aiSpeaking 一旦卡住=麦克风永久封死（2026-11-18 23:16 日志实锤）
    if (a === 'response.audio.done' || a === 'response.audio.stop' || a === 'response.interrupted' || a === 'response.ended') { this.aiSpeaking = false; this.aiSpeakSince = 0; this.bargeUntil = 0; this.loudRun = 0; this.micBlockedUntil = Date.now() + 600; if (a === 'response.audio.done' || a === 'response.ended') setTimeout(() => this.flushDeferredPush(), 150); } // 🔴 加 response.ended 复位+aiSpeakSince 清零：只发 ended 不发 done 的轮次会让 aiSpeaking 卡 true=麦克风永久封死（23:16 实锤） // 余音窗 1.5s→0.6s：AI 说完用户接话不用等；0.6s 内低音量帧仍挡掉防尾音回声
    if (a === 'response.audio.stop' || a === 'response.interrupted') {
      // 🔴 被打断：剩下的块一次性回执掉，并按官方协议补 playback.stopped。
      // 原来只回 chunk.completed、从没发过 playback.stopped，MOSS 的播放状态机一直停在"还在播"。
      const stopRunId = ev.data?.run_id || this.curRun?.run_id || '';
      if (stopRunId) { ev.data = ev.data || {}; if (!ev.data.run_id) ev.data.run_id = stopRunId; }
      this.flushStoppedRun(stopRunId, a === 'response.audio.stop' ? 'barge-in' : 'interrupted');
    }
    if (a === 'response.audio.done') {
      // 只有"这一轮音频发完了"才置 finished；被打断的轮次走上面的 flushStoppedRun
      this.finished = true;
      this.lastRun = ev.data || {};
      this.tryDrain();
    }
    if (a === 'conversation.item.created' && this.pendingContinue) {
      this.pendingContinue = null;
      this.sendUp({ action: 'response.create', response: { call_ids: [ev.data?.item?.call_id].filter(Boolean) } });
      return;
    }
    if (a === 'response.ended' || a === 'response.interrupted') {
      if (this.lastAiText){ if (!this.injecting) appendConvo(this.convoId, 'ai', this.lastAiText); this.lastAiText = ''; }
    }
    if (a === 'response.done') {
      // 官方语义：response.done.output 里也可能带 function_call，按 call_id 去重后同样派发
      for (const call of (ev.data?.response?.output || [])) {
        if (call.type === 'function_call') this.onToolCall(call);
      }
      if (this.typedCtx || this.resultCtx) { this.typedCtx = null; this.resultCtx = null; this.deferPush(); } // 一次性背景，用完即清（走防抖，别在音频流里重推）
    }
    if (a === 'response.function_call_arguments.done') { this.onToolCall(ev.data || ev); return; }
    if (this.injecting && (a === 'input.transcript.done' || a === 'input.transcript.updated' || a === 'input.speech.started' || a === 'input.speech.stopped')) return; // 打字注入的回声不上屏（页面已显示过打字原文，别重复）
    this.sendBrowser(ev); // 其余事件透传给页面
  }

  // [seoul-n] 浏览器报来"这些块真的播完了" → 立刻回执给 MOSS
  onBrowserPlayed(ids) {
    if (!Array.isArray(ids) || !ids.length) return;
    let n = 0;
    for (const id of ids) {
      const e = this.ackPending.get(id);
      if (!e) continue;
      this.ackPending.delete(id);
      this.sendUp({ action: 'playback.chunk.completed', chunk_id: e.ref.chunk_id, run_id: e.ref.run_id, turn_id: e.ref.turn_id });
      this.playedMs += e.durMs || 0;
      if (this.outstanding > 0) this.outstanding--;
      n++;
    }
    if (n) this.tryDrain();
  }
  // 浏览器说这些块被丢弃（用户打断/切页）→ 直接回执掉，别让 MOSS 死等
  onBrowserDiscarded(ids) {
    if (!Array.isArray(ids) || !ids.length) return;
    let n = 0;
    for (const id of ids) {
      const e = this.ackPending.get(id);
      if (!e) continue;
      this.ackPending.delete(id);
      this.sendUp({ action: 'playback.chunk.completed', chunk_id: e.ref.chunk_id, run_id: e.ref.run_id, turn_id: e.ref.turn_id });
      if (this.outstanding > 0) this.outstanding--;
      n++;
    }
    if (n) { console.log(`[ack] 丢弃回执 ${n} 块`); this.tryDrain(); }
  }
  // 兜底：浏览器超时不上报（页面卡死/半路刷新）就替它回执，绝不让 MOSS 卡死在等回执
  sweepStaleAcks() {
    const now = Date.now();
    let n = 0;
    for (const [id, e] of this.ackPending) {
      if (now - e.at > e.durMs * 4 + 5000) {
        this.ackPending.delete(id);
        this.sendUp({ action: 'playback.chunk.completed', chunk_id: e.ref.chunk_id, run_id: e.ref.run_id, turn_id: e.ref.turn_id });
        if (this.outstanding > 0) this.outstanding--;
        n++;
      }
    }
    if (n) { this.staleAckN += n; console.log(`[ack] 兜底回执 ${n} 块（浏览器未上报，累计 ${this.staleAckN}）`); this.tryDrain(); }
  }

  pump() {
    if (this.playing) return;
    this.playing = true;
    // [k2] 🔴 绝对时间轴回执（本轮卡顿的根因修复）
    // 旧写法每帧 setTimeout(durMs) 是"链式"的：每次 timer 都多出几毫秒调度误差，
    // 300 帧就累积 +2.05 秒（旧日志 [pace] drift 实测）。MOSS 发现回执慢了，判定客户端在落后，
    // 于是把下行灌到 1.05~1.26 倍速 —— 客户端积压追不回来 = 周期性卡顿 + 只能靠熔断硬跳(爆音)。
    // 现在游标严格按"音频时长之和"对齐真实时间轴，误差不累积，MOSS 稳定 1.0 倍速供流。
    const next = () => {
      const c = this.playQueue.shift();
      if (!c) { this.playing = false; return; }
      const now = Date.now();
      if (!this.ackDueAt) this.ackDueAt = now;
      else this.ackDueAt += c.durMs;
      if (this.ackDueAt < now) this.ackDueAt = now; // 真落后了就地归零，绝不补发追赶
      setTimeout(() => {
        if (!this.alive) return;
        this.sendUp({
          action: 'playback.chunk.completed',
          chunk_id: c.ref.chunk_id, run_id: c.ref.run_id, turn_id: c.ref.turn_id
        });
        this.playedMs += c.durMs || 0;
        this.outstanding--;
        this.tryDrain();
        next();
      }, Math.max(0, this.ackDueAt - now));
    };
    next();
  }

  // 🔴 每轮回复开始前必须把上一轮的播放回执状态清零。
  // 原来 finished/drained/completedSent 只在构造函数里初始化，设成 true 之后再也不复位，
  // 结果一个会话只有第一轮会发 playback.completed，之后 MOSS 永远收不到"播完了"，
  // 播久了就不再回话（2026-12-08 01:25 party 卡死的根因之一）。
  resetPlaybackRun() {
    this.finished = false;
    this.drained = false;
    this.completedSent = false;
    this.lastRun = null;
    this.playedMs = 0;
    // 上一轮遗留没回执的块，MOSS 那边这一轮已经结束，就地回执掉，别拖住新一轮
    for (const [id, e] of this.ackPending) {
      this.ackPending.delete(id);
      this.sendUp({ action: 'playback.chunk.completed', chunk_id: e.ref.chunk_id, run_id: e.ref.run_id, turn_id: e.ref.turn_id });
    }
    this.outstanding = 0;
  }

  // 这一轮的音频不会再播了（打断/播放失败）：把没播的块回执掉，再发 playback.stopped 收尾。
  // 官方流程就是这个：response.audio.stop → 停止并清空待播音频 → playback.stopped。
  flushStoppedRun(runId, reason) {
    // 被打断的轮次没有 audio.done，lastRun 是空的，turn_id 只能从本轮 started 记下的 curRun 取
    const run = runId || this.curRun?.run_id || this.lastRun?.run_id || '';
    const turn = this.curRun?.turn_id || this.lastRun?.turn_id || '';
    let n = 0;
    for (const [id, e] of this.ackPending) {
      this.ackPending.delete(id);
      this.sendUp({ action: 'playback.chunk.completed', chunk_id: e.ref.chunk_id, run_id: e.ref.run_id, turn_id: e.ref.turn_id });
      n++;
    }
    this.outstanding = 0;
    // 🔴 官方实测：playback.stopped 的 run_id / turn_id 都必须非空，缺任何一个整条被拒（invalid_public_request）。
    // 拿不到 turn_id 就不发，避免往上推无效请求。
    if (run && turn && !this.completedSent) {
      this.completedSent = true; // 这一轮到此结束，别重复发
      this.sendUp({ action: 'playback.stopped', run_id: run, turn_id: turn, played_audio_ms: Math.round(this.playedMs || 0), reason: reason || 'stopped' });
    } else if (run && !turn) {
      console.log('[ack] 缺 turn_id，跳过 playback.stopped');
    }
    if (run) console.log(`[ack] 打断收尾 ${n} 块 + playback.stopped（played=${Math.round(this.playedMs || 0)}ms run=${String(run).slice(0, 12)} turn=${turn}）`);
  }

  tryDrain() {
    if (this.finished && !this.drained && !this.completedSent && this.outstanding <= 0) {
      this.drained = true;
      this.completedSent = true;
      this.sendUp({ action: 'playback.completed', run_id: this.lastRun?.run_id, turn_id: this.lastRun?.turn_id });
      console.log(`[ack] playback.completed（played=${Math.round(this.playedMs || 0)}ms run=${String(this.lastRun?.run_id || '').slice(0, 12)}）`);
    }
  }

  onToolCall(ev) {
    const callId = ev.call_id;
    const name = ev.name;
    if (!callId || !name || this.executed.has(callId)) return;
    this.executed.add(callId);
    let args = {};
    try { args = ev.arguments ? JSON.parse(ev.arguments) : {}; } catch { args = { raw: ev.arguments }; }
    this.sendBrowser({ action: 'server.tool.start', data: { call_id: callId, name, args } });
    const timeoutMs = name === 'dispatch_agent' ? 600000 : 30000; // 派活是长任务（桥等 540s，留余量）
    withTimeout(Promise.resolve().then(() => runTool(name, args, this)), timeoutMs, 'tool timeout')
      .then(out => {
        this.sendBrowser({ action: 'server.tool.done', data: { call_id: callId, name, ok: true, output: String(out).slice(0, 600) } });
        this.finishTool(callId, String(out));
      })
      .catch(e => {
        this.sendBrowser({ action: 'server.tool.done', data: { call_id: callId, name, ok: false, output: e.message } });
        this.finishTool(callId, `工具执行失败: ${e.message}`);
      });
  }

  finishTool(callId, output) {
    // 🔴 工具执行完页面状态多半已变，但这时 AI 正在说话：只标脏，等 audio.done 后合并推一次，
    // 避免第二次 session.update 把下行音频打断（实测 gapMax 2767ms 就是这么来的）
    this.pushDirty = true;
    this.pendingContinue = callId;
    this.sendUp({ action: 'conversation.item.create', item: { type: 'function_call_output', call_id: callId, output: output.slice(0, 4000) } });
    setTimeout(() => {
      if (this.pendingContinue === callId) { // 没等到 created 的兜底
        this.pendingContinue = null;
        this.sendUp({ action: 'response.create', response: { call_ids: [callId] } });
      }
    }, 6000);
  }

  // 🔴🔴 2026-12-09 根因修复：session.update 重推 instructions 会打断下行音频。
  // 实测（23:48:53）AI 连续调两次工具（startGame + bombArm）→ 两次 page.state → 两次 pushInstructions，
  // 下行出现 gapMax=2767ms 断流，用户听到"卡"。改成：
  //   · AI 正在说话 → 只标脏，等这一轮 audio.done/ended 后再合并推一次；
  //   · 连续多次变更 → 300ms 防抖合并成一次。
  deferPush() {
    this.pushDirty = true;
    clearTimeout(this.pushTimer);
    this.pushTimer = setTimeout(() => this.flushDeferredPush(), 300);
  }

  flushDeferredPush() {
    clearTimeout(this.pushTimer);
    this.pushTimer = null;
    if (!this.pushDirty) return;
    if (this.aiSpeaking) return;          // 还在说话，等音频结束再推
    this.pushDirty = false;
    this.pushInstructions().catch(() => {});
  }

  async pushInstructions() {
    // 🔴 官方规矩（platform.moss.cn/docs/reference/moss-live）：工具列表在启用音频前一次配置完成，
    // 会话中途尽量不换（名称/顺序/描述逐字不变）——所以这里只更 instructions，绝不重发 tools。
    let extra = '';
    if (this.typedCtx) extra += '\n\n【用户刚通过打字发来的消息原文（逐字准确）】\n' + this.typedCtx + '\n这是用户当前要说的话。你听到的语音只是提示音或残缺转写；处理和回应这条消息时，必须以上面的原文为准，不要依赖你听到的发音。回应完这条后，这段背景即作废。';
    if (this.resultCtx) extra += '\n\n【系统通知：用户之前派给后台（WorkBuddy）的任务已经有结果了】\n' + this.resultCtx + '\n请现在主动向用户播报这个结果（口语化说结果本身，别念"系统通知"四个字）。播报完这条背景即作废。';
    // 🔴 官方硬上限：session.update 一次性超过 16000 字符会被整条拒绝（invalid_public_request），
    // 本次配置直接不生效，人设和流程卡全丢。party 的流程卡长，长聊之后聊天记录一叠加就容易顶边，
    // 所以这里按"聊天记录可让位、人设和流程卡不可让"的顺序压缩：先缩历史预算，最后才硬截。
    const INSTR_LIMIT = 15000;
    const pagePart = this.buildPagePart();
    let skills = '';
    try { const list = await getSkillList(); if (list) skills = '\n\n【可调度的后台技能清单（实时有效；用 dispatch_agent 派给本机 LeCoo 后台 Agent 集群执行，任务里写清要用哪个技能/触发词）】\n' + list + '\n🔴 这份清单就是你的技能库（含抖音下载/视频转文字/生图/漫剧制作/桌面操控/代码工程等）。用户提到相关需求时按触发词匹配并派活，禁止说“没挂载技能/没有这个能力”。'; } catch {}
    // 长度超限时逐级压缩聊天记录，人设和页面流程卡一字不动
    let historyBudget = TURN_CHAR_BUDGET;
    let instr = '';
    for (let attempt = 0; attempt < 5; attempt++) {
      instr = buildInstructions(this.convoId, historyBudget) + skills + pagePart;
      if (instr.length + extra.length <= INSTR_LIMIT) break;
      if (historyBudget === 0) break;
      historyBudget = Math.round(historyBudget * 0.35);
    }

    // 🔴 官方：tools 只在启用音频前配一次（会话中途重发违反"工具列表必须稳定"）；
    // 首次 push 带 tools，后续只更 instructions。
    let full = instr + extra;
    if (full.length > INSTR_LIMIT) {
      console.log(`[sess] instructions ${full.length} 字仍超限，硬截到 ${INSTR_LIMIT}`);
      full = full.slice(0, INSTR_LIMIT);
    }
    const payload = { instructions: full };
    if (!this.toolsSent) { payload.tools = TOOLS; this.toolsSent = true; }
    this.sendUp({ action: 'session.update', session: payload });
  }

  // 宿主页面说明（/party 流程卡、/games 通用版、/ 主页）。单独成一个方法，方便按长度预算重试。
  buildPagePart() {
    let out = '';
    if (this.convoId === 'party') {
      out += '\n\n【宿主页面：/party 年会互动大屏（独立人设，专职服务年会游戏）】你是嵌在年会网页 `/party` 里的 AI 主持人。🔴🔴🔴 零延迟同步规矩：① 严禁在调工具前先说「让我看看」「我查一下」「稍等」之类垫话，直接静默调 page_cmd 拿到结果后再一次开口；② 下方【页面实时状态】已经实时包含当前游戏、题面、选项、答案、线索、接龙链和名单，**不需要每次都先调 page_state 浪费一轮时间**，直接调对应操作函数即可！\n🔴 最重要规矩：玩家任何时候开口（打招呼、闲聊、问问题、报答案），你都必须立刻正常开口回应，绝不许沉默待机。\n🔴 主持人有主动权：玩家口头要求"换游戏/玩XX/来段脱口秀/不想玩这个了"，立刻调 PARTY.startGame("...") 或 PARTY.exitGame()。\n页面玩法清单（共 12 个游戏）：你描述我猜(guess) / 年度热词(hot) / 猜歌猜影(song) / 数字炸弹(bomb) / 快问快答(quiz) / 成语接龙(idiom) / 幸运点名(roll) / 脱口秀(talk) / 默契大考验(sync) / 真心话大冒险(dare) / 绕口令(tongue) / 看图猜词(emoji)。\n🔴 线索与描述：调 PARTY.clue() 推进线索计数并在大屏展示，你可以念屏幕线索，**更鼓励结合词义用口语生动发挥描述**（绝对不许说出答案或答案里的字/英文/拼音），别当念稿机器！\n🔴 藏词类答案就在【页面实时状态】「当前答案」里；为空说明未开局。\n🔴 改比分唯一通路：PARTY.setScore(n) 或 PARTY.addScore(n)。【喊停必须动手】玩家说「停」立刻调 PARTY.stopRoll()，把返回的「抽中：XXX」大声宣布。\n🔴🔴【数字炸弹必须走代码，你是唯一裁判】① 开局直接调 PARTY.bombArm()（无参自动随机 1~100 埋雷，或传 1~100 整数）；② 玩家报数立刻调 PARTY.bombGuess(数字)，按返回值宣布安全区间或踩雷爆炸；③ 雷数只准留在后台和状态里，炸前绝不许泄密。';
      out += '\n\n【十二大游戏标准流程卡 · 静默执行工具再开口】\n① 你描述我猜 guess / 年度热词 hot / 猜歌猜影 song：PARTY.clue() 记一次线索→生动描述（绝对别漏字）→猜中调 PARTY.hit()（大屏会与你开口同步揭晓+撒花）→换词调 PARTY.nextWord()。\n② 快问快答 quiz：PARTY.nextQuestion() 出题（也可用 PARTY.customQuiz("题",["A","B","C","D"],"A","提示") 现场即时出新题）→念题和选项→玩家喊答案立刻调 PARTY.quizAnswer(选项或1~4) 判分（答错绝不公布答案）；要提示调 PARTY.hint()。\n③ 成语接龙 idiom：PARTY.idiomCard("human"|"ai") 开局→玩家接龙后立刻调 PARTY.idiomPlayer("玩家成语") 校验入链并加分；人机 PK 时接着调 PARTY.idiomAI()（不传参自动从百条成语库选，也可传你现想的合法四字成语），把它接的词念出来。\n④ 幸运点名 roll：PARTY.rollNames()（无参自动用名单球全体成员）→玩家喊停立刻 PARTY.stopRoll()。\n⑤ 数字炸弹 bomb：PARTY.bombArm() → 玩家报数就 PARTY.bombGuess(数字)。\n⑥ 脱口秀 talk：PARTY.startGame("talk") → PARTY.talkAuto() 抽人 → PARTY.talkCard() 抽话题 → 一口气讲 60~90 秒，结尾调 PARTY.confetti()。\n⑦ 默契大考验 sync：PARTY.startGame("sync") → PARTY.syncAuto() → PARTY.syncNext() → 引导两人分别点选（不许念选项内容）。\n⑧ 真心话大冒险 dare：PARTY.dare("t"|"d") → 念卡面后等 ta 完成。\n⑨ 绕口令 tongue：PARTY.tongueNext() → 念对 PARTY.addScore(1)。\n⑩ 看图猜词 emoji：PARTY.emojiNext() → 念屏幕图标让大家猜 → 猜中调 PARTY.hit()，要提示调 PARTY.clue()。\n🔴 题库均为循环大题库，**永远有下一题**，禁止说「没新题了/题库空了」。\n🔴 挂断：玩家说「挂了吧/不用了/省点积分」→ 立刻调 PARTY.hangup()，只说一句「好，挂了」。';
      out += '\n\n【页面实时状态（系统实时同步，无需额外调 page_state）】\n' + (this.pageState || '（刚连接，还没收到页面状态；可先调 page_state 查一次）');
      out += '\n\n【公司设定 · 艾利丹尼森（中国）】1994 年在昆山成立，财富 500 强，压敏胶标签材料/功能胶带/RFID 智能标签，口号 Making Possible™；昆山与广州涂布工厂，纽交所代码 AVY。可善意调侃董事长「高总」（整段最多一次，安全梗如“高总记得发红包/高总您先抽奖”，禁提薪资人事私生活）。绝对不许提「阿丹/老大/家里机器/积分」。每次开口 1~3 句，禁念「我点了按钮/线索上屏了」等操作过程。';
    } else if (this.convoId === 'games') {
      out += '\n\n【当前所在网页：/games（AI 语音互动游戏 · 通用版）】\n你现在位于游戏页 `/games`，它与主页 `/`（MOSS · LIVE 语音互动，主对话页）共用同一套主线人设，用户可以从主页右上角「🏮 去玩游戏」跳转过来。这里共有 8 个通用互动游戏：AI你描述我猜(guess) / 数字炸弹(bomb) / AI幸运点名(roll) / AI快问快答(quiz) / 成语接龙(idiom) / 年度热词竞猜(hot) / AI主持脱口秀(talk) / AI猜歌/猜影(song)。\n🔴 操作大屏规则：开口前先调 page_state 看「当前界面」和「可用按钮」，涉及切游戏、改分、撒花、大屏字幕、滚动点名、埋雷/报数等动作时，必须真调 page_cmd 执行对应 PARTY.* 方法（如 PARTY.startGame/exitGame/setBig/say/setScore/addScore/showWord/hideWord/confetti/fireworks/finale/rollNames/stopRoll），禁止只动嘴不调工具。\n【页面实时状态（系统自动更新，以此为准）】\n' + (this.pageState || '（刚连接，还没收到页面状态；可先调 page_state 查一次）');
    } else {
      out += '\n\n【当前所在网页：/（MOSS · LIVE 语音互动主页）】\n你现在位于主页 `/`，与游戏页 `/games`（AI 语音互动游戏）共用同一套主线人设。主页负责全双工语音/文字日常对话、多会话管理、长期记忆、联网搜索、计算，以及通过 dispatch_agent 调度 LeCoo 本机强力 Agent（Codex / Claude / CodeBuddy + 全套本机 MCP）真正干重活。你支持真休眠与唤醒：用户说“先休眠/省积分/等结果叫我”时调用 sleep_session；需要定时提醒或延时执行任务时调用 schedule_wakeup。如果用户想玩语音互动游戏，可以告诉他直接点页面右上角的「🏮 去玩游戏」跳转到 `/games`。';
    }
    return out;
  }

  pageCmd(code) {
    if (!this.pageReady) return Promise.resolve('宿主页面未就绪（页面没有报到）');
    const id = ++this.cmdSeq;
    return new Promise(resolve => {
      const to = setTimeout(() => { this.cmdWaiters.delete(id); resolve('页面执行超时'); }, 8000);
      this.cmdWaiters.set(id, ev => {
        clearTimeout(to);
        console.log(`[page_cmd] ok=${ev.ok} result=${String(ev.result).slice(0, 200)}`);
        resolve((ev.ok ? '页面执行成功' : '页面执行出错：' + ev.result) + (ev.result ? '\n' + String(ev.result).slice(0, 1200) : ''));
      });
      this.sendBrowser({ action: 'server.page.cmd', cmdId: id, code });
    });
  }

  browserMessage(data, isBinary) {
    if (!this.alive) return;
    if (isBinary) {
      // 浏览器上行自带 tagged-v1 标签：0x00=麦克风 PCM16(16k)，0x01=JPEG 视频帧
      const tag = data.length ? data[0] : 0;
      if (tag === 0) {
        if (!this.micSeen) { this.micSeen = 1; console.log('[mic] 收到首个麦克风帧 convo=' + this.convoId); }
        // 🔴 帧音量（Int16 LE，跳过 0x00 标签）：回声门判断"真人在说"还是"外放余音"唯一依据
        let sum = 0; const ns = (data.length - 1) >> 1;
        for (let i = 0; i < ns; i++) { const v = data.readInt16LE(1 + i * 2) / 32768; sum += v * v; }
        const rms = ns ? Math.sqrt(sum / ns) : 0;
        if (this.injecting) return; // 打字注入期间不收麦
        // 🔴 回声门 v4（2026-11-18 23:50 改，v3 严格半双工把老大一半的话吞了）：
        // v3 是"AI 说话期间一律不收麦"，结果 AI 主持游戏话量大，用户说的全被丢（日志实锤：aiSpeaking=true 时每轮都丢帧），
        // 体感"我发的很多声音都没被听到"。现在改成音量门：AI 说话期间真人连续 3 帧（≈300ms）有明显音量就当真抢话，
        // 直接开 4 秒收麦窗放行；低音量帧（外放余音/环境噪）照旧丢弃，防止 AI 被自己的声音掐断。
        // 🔴🔴 回声门 v5（2026-11-18 对照官方文档彻底改回全双工）：
        // 官方原文「按实时速度持续推送音频…没人说话时也继续推静音」，全文没有任何"AI 说话时要停麦"的要求；
        // barge-in 由服务端自己判（我们日志收到 response.audio.stop reason=barge-in）。之前 v3 严格半双工=反官方设计，
        // 直接后果就是老大说的"我发的很多声音都没被听到"。现在只在 AI 说话期间丢掉纯静音帧（rms<0.03），
        // 真人只要出声就照推，一个字都不吞；回声由前端 echoCancellation(AEC) 消掉。
        // 🔴 官方要求持续以实时速率推送 16k PCM（包括静音帧），不能在 AI 说话期间直接 return 断流，
        // 否则会破坏服务端全双工 VAD。对 AI 说话期间的低音量微弱底噪/余音帧置零后照常推送。
        if (this.aiSpeaking && rms < 0.03) {
          const zero = Buffer.alloc(data.length);
          zero[0] = 0x00;
          if (this.up.readyState === WebSocket.OPEN) this.up.send(zero, { binary: true });
          this.framesIn = (this.framesIn || 0) + 1;
          return;
        }
        this.framesIn = (this.framesIn || 0) + 1;
      }
      if (this.up.readyState === WebSocket.OPEN) this.up.send(data, { binary: true });
      return;
    }
    let ev; try { ev = JSON.parse(data.toString()); } catch { return; }
    if (ev.action === 'client.page.hello') { this.pageReady = true; return; }
    if (ev.action === 'client.page.state') {
      const s = String(ev.state || '').slice(0, 3500);
      if (s && s !== this.pageState) { this.pageState = s; this.deferPush(); } // 页面切游戏/比分变了就同步给 AI（AI 说话期间延后，见 deferPush）
      return;
    }
    if (ev.action === 'client.barge') { this.bargeUntil = Date.now() + 4000; console.log('[conn] 用户主动打断，开 4 秒收麦窗'); return; }
    if (ev.action === 'client.log') { console.log('[client]', String(ev.msg || '').slice(0, 400)); return; }
    if (ev.action === 'client.played') { this.onBrowserPlayed(ev.ids); return; }
    if (ev.action === 'client.flush') { this.onBrowserDiscarded(ev.ids); return; }
    if (ev.action === 'client.page.result') { const w = this.cmdWaiters.get(ev.cmdId); if (w) { this.cmdWaiters.delete(ev.cmdId); w(ev); } return; }
    if (ev.action === 'client.sleep') {
      console.log('[conn] 收到主动休眠指令，立即关闭上游省积分 convo=' + this.convoId);
      this.sleepingOut = true;
      reusedSessions.delete(this.token);
      activeSessions.delete(this);
      this.close();
      return;
    }
    if (ev.action === 'client.ping') this.sendBrowser({ action: 'server.pong' });
    else if (ev.action === 'client.say' && ev.text) {
      const t = String(ev.text).trim().slice(0, 1000);
      if (t) {
        const t0 = Date.now();
        this.sendBrowser({ action: 'server.typed.ack', data: { text: t } });
        appendConvo(this.convoId, 'user', t); // 打字原文直接入档（语音转写可能失真）
        this.typedCtx = t;
        this.pushInstructions().then(() => {
          console.log(`[typed] 指令推送 ${Date.now() - t0}ms`);
          return speakTyped(this, '开始', false, t0);
        }).catch(() => {});
      }
    }
    else if (['mic_state', 'video.state', 'video.stream_focus'].includes(ev.action)) this.sendUp(ev);
  }

  close() {
    this.alive = false;
    if (this.reapTimer) { clearTimeout(this.reapTimer); this.reapTimer = null; }
    this.stopKeepAlive();
    try { this.up.close(); } catch {}
  }
}

// ---------------- 派活结果补报 + 轻量控制通道（休眠 / 任务进度 / 定时与完工唤醒） ----------------
const pendingResults = new Map(); // convoId -> [结果文本]
const ctrlSockets = new Map();    // convoId -> Set<WebSocket>
const watchedTasks = new Map();   // taskId -> { timer, lastProg }
const scheduledWakeups = new Map(); // wakeId -> { timer, convo, reason }
let wakeSeq = 0;

function sendCtrl(convo, obj) {
  const set = ctrlSockets.get(safeConvoId(convo));
  if (!set || !set.size) return 0;
  const raw = JSON.stringify(obj);
  let n = 0;
  for (const ws of set) {
    if (ws.readyState === WebSocket.OPEN) {
      try { ws.send(raw); n++; } catch {}
    }
  }
  return n;
}

function sendToConvo(convo, obj) {
  const cid = safeConvoId(convo);
  let sent = 0;
  for (const s of activeSessions) {
    if (s.convoId === cid && s.alive && s.browser && s.browser.readyState === WebSocket.OPEN) {
      s.sendBrowser(obj);
      sent++;
    }
  }
  sent += sendCtrl(cid, obj);
  return sent;
}

function watchRemoteAgentTask(id, convo, task, initialAgent) {
  if (!id || watchedTasks.has(id)) return;
  const va = process.env.VOICE_AGENT_URL || '';
  if (!va) return;
  const cid = safeConvoId(convo);
  const state = { lastProg: '', timer: null, startedAt: Date.now() };
  const poll = async () => {
    try {
      const r = await withTimeout(fetch(va + '/agent-task?id=' + encodeURIComponent(id)), 10000, 'poll timeout');
      const j = await r.json();
      if (!j.ok) throw new Error(j.error || 'query failed');
      if (j.progress && j.progress !== state.lastProg) {
        state.lastProg = j.progress;
        sendToConvo(cid, {
          action: 'server.task.progress',
          data: { id, agent: j.agent || initialAgent || 'agent', status: j.status, progress: j.progress, elapsedMs: j.elapsedMs || (Date.now() - state.startedAt) }
        });
      }
      if (j.status === 'completed' || j.status === 'failed' || j.status === 'cancelled') {
        clearInterval(state.timer);
        watchedTasks.delete(id);
        const ok = j.status === 'completed';
        const replyText = ok
          ? ('后台 ' + (j.agent || 'Agent') + ' 任务完成：\n' + String(j.reply || '已完成').slice(0, 1800))
          : ('后台任务' + (j.status === 'cancelled' ? '已取消' : '失败') + '：' + String(j.error || '').slice(0, 400));
        sendToConvo(cid, {
          action: 'server.task.finished',
          data: { id, agent: j.agent || initialAgent || 'agent', ok, status: j.status, task: String(task || '').slice(0, 120), output: replyText }
        });
        deliverTaskResult(cid, replyText, { reason: ok ? '后台任务完成' : '后台任务异常结束', taskId: id, agent: j.agent });
        return;
      }
    } catch {}
    if (Date.now() - state.startedAt > 960000) {
      clearInterval(state.timer);
      watchedTasks.delete(id);
    }
  };
  state.timer = setInterval(poll, 2200);
  watchedTasks.set(id, state);
}

function scheduleWakeup(convo, delaySec, reason, task) {
  const cid = safeConvoId(convo);
  const id = 'wk-' + Date.now().toString(36) + '-' + (++wakeSeq);
  const timer = setTimeout(async () => {
    scheduledWakeups.delete(id);
    if (task && process.env.VOICE_AGENT_URL) {
      try {
        const r = await withTimeout(fetch(process.env.VOICE_AGENT_URL + '/agent-task', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ task, agent: 'auto', convo: cid })
        }), 15000, 'va wakeup start timeout');
        const j = await r.json();
        if (j.ok && j.id) {
          sendToConvo(cid, { action: 'server.task.started', data: { id: j.id, agent: j.agent, task } });
          watchRemoteAgentTask(j.id, cid, task, j.agent);
          return;
        }
      } catch {}
    }
    deliverTaskResult(cid, '定时提醒（' + reason + '）时间到了！', { reason: '定时提醒：' + reason, taskId: id });
  }, delaySec * 1000);
  scheduledWakeups.set(id, { timer, convo: cid, reason });
  return id;
}

// 🔴 刷新不掉线：浏览器页面刷新时旧 WS 会瞬间断开再重连（同一浏览器/同一会话）。
// 把刚断开的 MOSS 上游会话按 token 暂留几秒，同 token 新连接进来就复用它——AI 侧对话不中断。
const reusedSessions = new Map(); // token -> MossSession
function takeReused(token) {
  if (!token) return null;
  const s = reusedSessions.get(token);
  if (s) reusedSessions.delete(token);
  return s || null;
}
function takePendingResult(convo) {
  const arr = pendingResults.get(convo);
  if (!arr || !arr.length) return null;
  pendingResults.delete(convo);
  return arr.join('\n\n');
}
function deliverTaskResult(convo, text, meta = {}) {
  const cid = safeConvoId(convo);
  const targets = [...activeSessions].filter(s => s.convoId === cid && s.alive && s.browser && s.browser.readyState === WebSocket.OPEN);
  if (targets.length) {
    for (const s of targets) { s.resultCtx = text; s.pushInstructions().catch(() => {}); speakTyped(s, '后台任务完工了，看下结果'); }
    return 'pushed';
  }
  const arr = pendingResults.get(cid) || [];
  arr.push(text);
  pendingResults.set(cid, arr.slice(-3));
  const woke = sendCtrl(cid, {
    action: 'server.wakeup',
    data: {
      reason: meta.reason || '后台任务完成',
      text,
      taskId: meta.taskId || '',
      agent: meta.agent || '',
      autoSpeak: true,
    }
  });
  return woke ? 'woke' : 'stored';
}

// ---------------- http + ws ----------------
const server = http.createServer((req, res) => {
  const p = (req.url || '/').split('?')[0];
  if (p === '/healthz') { res.writeHead(200); res.end('ok'); return; }
  // 会话录音列表 + 播放（老大要在网页上直接回听）
  if (p === '/rec-list') {
    let files = [];
    try {
      const dir = path.join(DATA_DIR, 'rec');
      files = fs.readdirSync(dir).filter(f => /\.(webm|ogg|wav|m4a)$/i.test(f))
        .map(f => { const st = fs.statSync(path.join(dir, f)); return { f, mtime: st.mtimeMs, kb: Math.round(st.size / 1024) }; })
        .sort((a, b) => b.mtime - a.mtime).slice(0, 40);
    } catch {}
    const rows = files.map(x => `<li><a href="/rec-file/${encodeURIComponent(x.f)}">${x.f}</a> <span>${x.kb} KB</span></li>`).join('');
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(`<!doctype html><meta charset="utf-8"><title>会话录音</title>
<body style="background:#0f1117;color:#e6e9f0;font:14px/1.7 -apple-system,'Microsoft YaHei',sans-serif;padding:20px">
<h3 style="margin:0 0 12px">会话录音（最新在前，共 ${files.length} 条）</h3>
<ul style="line-height:2">${rows || '<li style="color:#8b93a7">还没有录音</li>'}</ul></body>`);
    return;
  }
  if (p.startsWith('/rec-file/')) {
    const name = decodeURIComponent(p.slice('/rec-file/'.length)).replace(/[^a-zA-Z0-9._-]/g, '');
    const fp = path.join(DATA_DIR, 'rec', name);
    if (!fp.startsWith(path.join(DATA_DIR, 'rec')) || !fs.existsSync(fp)) { res.writeHead(404); return res.end('not found'); }
    const st = fs.statSync(fp);
    res.writeHead(200, { 'Content-Type': name.endsWith('.wav') ? 'audio/wav' : 'audio/webm', 'Content-Length': String(st.size), 'Accept-Ranges': 'bytes', 'Cache-Control': 'no-store' });
    fs.createReadStream(fp).pipe(res);
    return;
  }
  // 🔴 会话录音回收（2026-12-08 老大要求：网页上听到什么就录什么，方便回放定位卡顿）
  // 页面用 MediaRecorder 录"实际播出来的声音"（webm/opus），这里落到 data/rec/ 下。
  if (p === '/rec' && req.method === 'POST') {
    const u = new URL(req.url, 'http://localhost');
    const convo = safeConvoId(u.searchParams.get('convo') || 'party');
    const id = String(u.searchParams.get('id') || Date.now()).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
    const dir = path.join(DATA_DIR, 'rec');
    try {
      fs.mkdirSync(dir, { recursive: true });
      const chunks = [];
      let size = 0;
      req.on('data', c => { size += c.length; if (size > 200 * 1024 * 1024) { req.destroy(); return; } chunks.push(c); });
      req.on('end', () => {
        try {
          const body = Buffer.concat(chunks);
          if (!body.length) { res.writeHead(400); return res.end(JSON.stringify({ ok: false, error: 'empty' })); }
          // 按扩展名判断容器（页面传 ?ext=webm|ogg）
          const ext = (u.searchParams.get('ext') || 'webm').replace(/[^a-z0-9]/gi, '').slice(0, 5) || 'webm';
          const file = path.join(dir, `${convo}-${new Date().toISOString().replace(/[:.]/g, '-')}-${id}.${ext}`);
          fs.writeFileSync(file, body);
          console.log(`[rec] 收到录音 ${file} ${(body.length / 1024).toFixed(0)}KB`);
          res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ ok: true, file: path.basename(file), bytes: body.length }));
        } catch (e) {
          res.writeHead(500); res.end(JSON.stringify({ ok: false, error: String(e.message).slice(0, 200) }));
        }
      });
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ ok: false, error: String(e.message).slice(0, 200) }));
    }
    return;
  }
  if (p === '/history') {
    const u = new URL(req.url, 'http://localhost');
    const convo = safeConvoId(u.searchParams.get('id'));
    const turns = readHistoryLines(convo).slice(-60).map(l => {
      try { const j = JSON.parse(l); return { who: j.role === 'user' ? '用户' : '小默', text: String(j.text || '').slice(0, 300), ts: j.ts }; } catch { return null; }
    }).filter(Boolean);
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ id: convo, turns }));
    return;
  }
  if (p === '/convos' && req.method === 'GET') {
    // 🔴 聊天记录隔离：party（游戏页）的记录归游戏页自己管，绝不出现在主页会话列表里；?scope=party 则只给 party 自己的
    const only = (() => { try { return new URL(req.url, 'http://x').searchParams.get('scope'); } catch { return ''; } })();
    let list = listConvos(), arch = listConvos(ARCHIVE_DIR);
    const GAME_IDS = ['party', 'games'];
    if (GAME_IDS.includes(only)) { list = list.filter(c => c.id === only); arch = arch.filter(c => c.id === only); }
    else { list = list.filter(c => !GAME_IDS.includes(c.id)); arch = arch.filter(c => !GAME_IDS.includes(c.id)); }
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ convos: list, archived: arch, current: 'default' }));
    return;
  }
  if (p === '/convos' && req.method === 'POST') {
    const id = 'c' + Date.now().toString(36);
    fs.mkdirSync(CONVOS_DIR, { recursive: true });
    fs.writeFileSync(convoFile(id), '', 'utf8');
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ id }));
    return;
  }
  // 归档 / 恢复：在活动区与归档区之间挪文件
  let mm = p.match(/^\/convos\/([a-zA-Z0-9_-]{1,40})\/(archive|restore)$/);
  if (mm && req.method === 'POST') {
    const id = safeConvoId(mm[1]), toArch = mm[2] === 'archive';
    fs.mkdirSync(ARCHIVE_DIR, { recursive: true });
    const jFrom = toArch ? convoFile(id) : path.join(ARCHIVE_DIR, id + '.jsonl');
    const jTo = toArch ? path.join(ARCHIVE_DIR, id + '.jsonl') : convoFile(id);
    const sFrom = toArch ? summaryFile(id) : path.join(ARCHIVE_DIR, id + '.summary.txt');
    const sTo = toArch ? path.join(ARCHIVE_DIR, id + '.summary.txt') : summaryFile(id);
    let moved = false;
    try { fs.renameSync(jFrom, jTo); moved = true; } catch {}
    try { fs.renameSync(sFrom, sTo); } catch {}
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: moved, archived: toArch, id }));
    return;
  }
  // 真删除：活动区 + 归档区一起清 + 🔴 踢掉内存里的活动会话（否则 MOSS 上下文还在，下一句 AI 又把记录写回来=删了又自动出来的根源）
  mm = p.match(/^\/convos\/([a-zA-Z0-9_-]{1,40})$/);
  if (mm && req.method === 'DELETE') {
    const id = safeConvoId(mm[1]);
    let deleted = 0;
    for (const f of [convoFile(id), summaryFile(id), path.join(ARCHIVE_DIR, id + '.jsonl'), path.join(ARCHIVE_DIR, id + '.summary.txt')]) {
      try { fs.unlinkSync(f); deleted++; } catch {}
    }
    for (const s of [...activeSessions]) { if (s.convoId === id) { try { s.close(); } catch {} activeSessions.delete(s); } }
    for (const [tok, s] of [...reusedSessions]) { if (s.convoId === id) { try { s.close(); } catch {} reusedSessions.delete(tok); } }
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, deleted: id, files: deleted, sessionsKilled: true }));
    return;
  }
  // 桥的完工回调：任务结果推给鱼的会话（在线直接播报，不在线存档待重连补报）
  if (p === '/task-result' && req.method === 'POST') {
    if ((req.headers['x-bridge-token'] || '') !== (process.env.BRIDGE_TOKEN || '')) {
      res.writeHead(403); res.end(JSON.stringify({ error: 'bad token' })); return;
    }
    let body = '';
    req.on('data', c => body += c);
    req.on('end', async () => {
      try {
        const { convo, ok, reply, error } = JSON.parse(body || '{}');
        const text = ok ? ('任务完成，结果：\n' + String(reply || '').slice(0, 1500)) : ('任务失败：' + String(error || '').slice(0, 300));
        const how = deliverTaskResult(safeConvoId(convo), text);
        console.log('[task-result] convo=' + convo + ' how=' + how);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: true, how }));
      } catch (e) { res.writeHead(400); res.end(JSON.stringify({ error: e.message })); }
    });
    return;
  }
  // 🔴 本地语音链路（免费档）：浏览器 → 这里 → LeCoo voice-agent(:18811)。
  // 走服务端代理 = 同源、不暴露 LeCoo 内网地址、公网用户也能用本地大脑。
  if (p.startsWith('/local-')) {
    const VA = process.env.VOICE_AGENT_URL || 'http://100.108.133.82:18811';
    // 🔴 流式旁路：SSE 必须原样透传，不能缓冲（缓冲=流式白做）
    if (p === '/local-chat-stream') {
      let body = '';
      req.on('data', c => body += c);
      req.on('end', async () => {
        try {
          const r = await fetch(VA + '/chat-stream', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: body || '{}' });
          res.writeHead(r.status, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no' });
          // 🔴 web ReadableStream 没有 .pipe（刚才踩坑：头发了数据永远不来=524），手动 reader 循环
          const rd = r.body.getReader();
          for (;;) { const { done, value } = await rd.read(); if (done) break; res.write(Buffer.from(value)); }
        } catch (e) {
          if (!res.headersSent) { res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' }); }
          res.end(JSON.stringify({ error: '本地语音服务连不上：' + String(e.message).slice(0, 120) }));
        }
      });
      return;
    }
    const map = { '/local-chat': ['POST', '/chat'], '/local-asr': ['POST', '/asr'], '/local-pull': ['GET', '/pull'], '/local-ack': ['POST', '/ack'], '/local-page-state': ['POST', '/page-state'], '/local-state': ['GET', '/state'] };
    const m = map[p];
    if (!m) { res.writeHead(404); res.end('not found'); return; }
    const qi = (req.url || '').indexOf('?');
    const q = qi >= 0 ? (req.url || '').slice(qi + 1) : '';
    const target = VA + m[1] + (m[0] === 'GET' && q ? '?' + q : '');
    let body = '';
    req.on('data', c => body += c);
    req.on('end', async () => {
      try {
        const r = await withTimeout(fetch(target, {
          method: m[0], headers: { 'Content-Type': 'application/json' }, body: m[0] === 'POST' ? (body || '{}') : undefined,
        }), p === '/local-chat' ? 300000 : 15000, 'voice-agent timeout');
        const t = await r.text();
        res.writeHead(r.status, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(t);
      } catch (e) {
        res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: '本地语音服务连不上：' + String(e.message).slice(0, 120) }));
      }
    });
    return;
  }

  const rel = p === '/' ? 'index.html' : (p === '/party' ? 'party.html' : (p === '/games' ? 'games.html' : p.replace(/^\/+/, '')));
  const fp = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!fp.startsWith(PUBLIC_DIR) || !fs.existsSync(fp) || !fs.statSync(fp).isFile()) {
    res.writeHead(404); res.end('not found'); return;
  }
  const type = fp.endsWith('.html') ? 'text/html; charset=utf-8' : fp.endsWith('.js') ? 'text/javascript; charset=utf-8' : fp.endsWith('.png') ? 'image/png' : 'application/octet-stream';
  // 🔴 页面/脚本必须 no-cache：Cloudflare 默认会缓存 .js，改完代码用户拿的还是旧引擎（2026-11-18 实测踩坑）
  const st = fs.statSync(fp);
  const etag = '"' + Math.round(st.mtimeMs).toString(16) + '-' + st.size.toString(16) + '"';
  const hdr = { 'Content-Type': type, 'Cache-Control': 'no-store, no-cache, must-revalidate', 'Pragma': 'no-cache', 'Expires': '0', 'ETag': etag };
  if (req.headers['if-none-match'] === etag) { res.writeHead(304, hdr); res.end(); return; }
  res.writeHead(200, hdr);
  fs.createReadStream(fp).pipe(res);
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 * 1024, perMessageDeflate: false });
const wssCtrl = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 });
server.on('upgrade', (req, socket, head) => {
  const p = (req.url || '/').split('?')[0];
  if (p === '/ws') wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
  else if (p === '/ws-ctrl') wssCtrl.handleUpgrade(req, socket, head, ws => wssCtrl.emit('connection', ws, req));
  else socket.destroy();
});
wssCtrl.on('connection', (ws, req) => {
  let convo = 'default';
  try { convo = safeConvoId(new URL(req.url, 'http://localhost').searchParams.get('convo')); } catch {}
  let set = ctrlSockets.get(convo);
  if (!set) { set = new Set(); ctrlSockets.set(convo, set); }
  set.add(ws);
  const pend = pendingResults.get(convo);
  if (pend && pend.length) {
    try { ws.send(JSON.stringify({ action: 'server.wakeup', data: { reason: '有未播报的后台结果', text: pend.join('\n\n'), autoSpeak: false } })); } catch {}
  }
  ws.on('message', raw => {
    try {
      const m = JSON.parse(raw.toString());
      if (m.action === 'client.ping') ws.send(JSON.stringify({ action: 'server.pong' }));
    } catch {}
  });
  ws.on('close', () => {
    const s = ctrlSockets.get(convo);
    if (s) { s.delete(ws); if (!s.size) ctrlSockets.delete(convo); }
  });
});
const activeSessions = new Set();
wss.on('connection', (browser, req) => {
  console.log(`[conn] browser connected`);
  if (!KEY) { try { browser.close(); } catch {} return; }
  let convo = 'default', token = '';
  try {
    const u = new URL(req.url, 'http://localhost');
    convo = safeConvoId(u.searchParams.get('convo'));
    token = String(u.searchParams.get('tok') || '').slice(0, 40);
  } catch {}
  // 刷新复用：同一 token 短时间内重连 → 复用旧 MOSS 上游（聊天/语音不中断）
  const old = takeReused(token);
  if (old && old.alive && old.up.readyState === WebSocket.OPEN) {
    console.log(`[conn] browser reconnected, reuse upstream (convo=${convo})`);
    old.attachBrowser(browser);
    old.pageReady = false;
    activeSessions.add(old);
    browser.on('message', (data, isBinary) => old.browserMessage(data, isBinary));
    browser.on('close', () => { if (old.browser === browser) { activeSessions.delete(old); old.detachBrowser(); } }); // 🔴 只摘当前话筒：被 attachBrowser 踢掉的旧连接 close 时不许误摘新页面
    browser.on('error', () => { if (old.browser === browser) { activeSessions.delete(old); old.detachBrowser(); } });
    old.sendBrowser({ action: 'session_attached', data: { reused: true, session_id: old.upSessionId } });
    return;
  }
  // 🔴 同一 convo 只准一个上游（官方并发数=1，双开必抢连接=连上秒断，12:39 日志实锤）：
  // 该会话已有活着的上游（含 keepalive 暂留的），新连接直接接管话筒；旧页面收 server.replaced 后安静让位、不再自动重连。
  for (const cand of [...activeSessions, ...reusedSessions.values()]) {
    if (cand.convoId !== convo || !cand.alive || cand.up.readyState !== WebSocket.OPEN) continue;
    console.log(`[conn] convo=${convo} 已有上游，新连接接管（旧页面让位，不重连）`);
    const prev = cand.browser;
    if (prev && prev !== browser) { try { prev.send(JSON.stringify({ action: 'server.replaced' })); prev.close(); } catch {} }
    reusedSessions.delete(cand.token);
    cand.attachBrowser(browser);
    cand.pageReady = false;
    cand.token = token || cand.token;
    activeSessions.add(cand);
    browser.on('message', (data, isBinary) => cand.browserMessage(data, isBinary));
    browser.on('close', () => { if (cand.browser === browser) { activeSessions.delete(cand); cand.detachBrowser(); } });
    browser.on('error', () => { if (cand.browser === browser) { activeSessions.delete(cand); cand.detachBrowser(); } });
    cand.sendBrowser({ action: 'session_attached', data: { reused: true, session_id: cand.upSessionId } });
    return;
  }
  const s = new MossSession(browser, convo, token);
  activeSessions.add(s);
  browser.on('message', (data, isBinary) => s.browserMessage(data, isBinary));
  browser.on('close', () => {
    console.log('[conn] browser closed');
    activeSessions.delete(s);
    if (s.sleepingOut) { s.close(); return; }
      // 有 token 且上游还活着 → 不立刻杀 MOSS 会话，暂留几秒等刷新回来的重连
      if (s.token && s.alive && s.up.readyState === WebSocket.OPEN) {
        reusedSessions.set(s.token, s);
        // 🔴 计费政策（2026-11-18 官方改）：moss-live-1.0 按 3 积分/分钟计费。暂留窗口 8 秒够手机弱网刷新重连，
        // 超时回收统一交给 detachBrowser → holdForRefresh，见那里的说明
        s.detachBrowser();
      } else {
        s.close();
      }
  });
  browser.on('error', () => { activeSessions.delete(s); s.close(); });
});

server.listen(PORT, () => console.log(`[moss-live] listening on :${PORT}`));
