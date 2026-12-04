// 小吃点单后端：托管前端页面 + 用 Upstash Redis 保存共享数据
// 环境变量：
//   UPSTASH_REDIS_REST_URL     Upstash 控制台里的 REST URL
//   UPSTASH_REDIS_REST_TOKEN   Upstash 控制台里的 REST Token
//   PORT                       端口（Render 会自动注入）
import express from 'express';
import { Redis } from '@upstash/redis';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const app = express();
app.use(express.json({ limit: '4mb' }));

const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const redis = (REDIS_URL && REDIS_TOKEN) ? new Redis({ url: REDIS_URL, token: REDIS_TOKEN }) : null;

// 每种数据一个 key
const K = {
  menu:     'snack:menu',
  cats:     'snack:cats',
  users:    'snack:users',
  orders:   'snack:orders',
  ordersHist: 'snack:orders_hist',     // 归档：已完成且超过 24 小时的订单（{ uid: 订单 }），平时不随轮询传输
  orderDel: 'snack:orderdel',  // 已删除订单的「墓碑」：{ 订单唯一标识: 删除时该单的提交时间 }
  prepDone:    'snack:prep_done',     // 备料单「已完成」标记：{ 订单uid: 标记时间 }（多设备共享）
  pendingDone: 'snack:pending_done',  // 待处理看板「已完成」标记：{ 订单uid: 标记时间 }（多设备共享）
  rev:      'snack:rev'
};

// 归档阈值：已完成且完成（或提交）超过 24 小时的订单，移出「活跃订单」列表、存入归档。
// 这样日常轮询不再传输越积越多的历史订单（带宽大头）；「已完成」标签需要时再按 ?hist=1 拉取。
const ARCHIVE_MS = 24 * 3600 * 1000;
const isOldDone = (o, now) => !!o.done && (Number(o.doneAt) || Number(o.at) || 0) < (now - ARCHIVE_MS);

// 归档数据是个 { uid: 订单 } 的对象；兼容「已被 JSON 自动解析成对象」与「仍是字符串」两种情况
function parseHist(raw) {
  if (!raw) return {};
  if (typeof raw === 'string') {
    try { const o = JSON.parse(raw); return (o && typeof o === 'object' && !Array.isArray(o)) ? o : {}; }
    catch (e) { return {}; }
  }
  if (typeof raw === 'object' && !Array.isArray(raw)) return raw;
  return {};
}

// 写入口令：设置了环境变量 SNACK_KEY 才启用（未设置 = 保持开放，向后兼容）。
// 之后所有 PUT /api/state 必须带请求头 x-snack-key，防止任何人都能改数据。
const SNACK_KEY = process.env.SNACK_KEY || '';
const authOk = req => !SNACK_KEY || String(req.get('x-snack-key') || '') === SNACK_KEY;

// 订单唯一标识：单号会重复（自动编号与手填撞号、两台设备各自编号），
// 合并/删除一律按 uid 判定，单号只作显示。旧订单没有 uid 时按「单号+提交时间」推算，
// 与前端 orderUid() 的算法保持一致。
function orderUid(o) {
  if (!o) return null;
  if (o.uid) return String(o.uid);
  if (o.no == null) return null;
  return 'u' + String(o.no) + '_' + (Number(o.at) || 0);
}

// 把「已删除的订单」记入墓碑（保留更新的时间），并限制数量避免无限增长
function putTombstone(tomb, list) {
  if (!Array.isArray(list)) return tomb;
  for (const d of list) {
    if (d == null) continue;
    const uid = orderUid(typeof d === 'object' ? d : { no: d });
    if (!uid) continue;
    const at = Number(typeof d === 'object' ? d.at : 0) || 0;
    if (!tomb[uid] || tomb[uid] < at) tomb[uid] = at;
  }
  const ks = Object.keys(tomb);
  if (ks.length > 1000) {
    ks.sort((a, b) => (tomb[a] || 0) - (tomb[b] || 0));
    ks.slice(0, ks.length - 1000).forEach(k => delete tomb[k]);
  }
  return tomb;
}

// 合并订单：按唯一标识取并集（incoming 覆盖同一张单的旧数据），并剔除已删除的
function mergeOrders(cur, incoming, tomb) {
  const gone = o => { const k = orderUid(o); return k != null && tomb[k] !== undefined && (tomb[k] || 0) >= (Number(o.at) || 0); };
  const map = new Map();
  (Array.isArray(cur) ? cur : []).forEach(o => { const k = orderUid(o); if (k && !gone(o)) map.set(k, o); });
  (Array.isArray(incoming) ? incoming : []).forEach(o => { const k = orderUid(o); if (k && !gone(o)) map.set(k, o); });
  return [...map.values()];
}

// 「已完成」标记（备料单 / 待处理看板）：各设备各点各的单，所以按 uid 取并集而不是整段覆盖，
// 避免后点的设备把先点的那批标记冲掉。标记超过 2 天自动清掉，避免无限增长（订单都是当天用完）。
// 取值带符号：正数 = 标记完成的时间；负数 = 撤回完成的时间（撤回后要能在所有设备上真正取消，
// 若单纯删除会被别的设备的并集推送复活，所以按「绝对值最大的那次操作」取胜，即最新操作生效）。
const DONE_MAX_AGE = 2 * 24 * 3600 * 1000;
function mergeMarks(cur, incoming) {
  const now = Date.now();
  const out = {};
  const put = v => {
    if (!v || typeof v !== 'object' || Array.isArray(v)) return;
    for (const k of Object.keys(v)) {
      const at = Number(v[k]) || 0;
      if (!at || now - Math.abs(at) > DONE_MAX_AGE) continue;
      if (!out[k] || Math.abs(out[k]) < Math.abs(at)) out[k] = at;
    }
  };
  put(cur); put(incoming);
  return out;
}

const noRedis = res => res.status(503).json({
  error: 'Upstash 未配置：请设置 UPSTASH_REDIS_REST_URL 和 UPSTASH_REDIS_REST_TOKEN'
});

app.get('/api/health', (req, res) => res.json({ ok: true, redis: !!redis }));

// 实时推送（SSE）：任何一次写入后把新版本号推给所有在线页面，
// 让别的设备立刻看到变化，而不用等下一次轮询（把 3 秒延迟降到几乎实时）。
const sseClients = new Set();
app.get('/api/events', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });
  res.write('retry: 1500\n\n');   // 断线后 1.5 秒内自动重连（默认 3 秒，缩短可更快恢复实时推送）
  res.write(`data: ${JSON.stringify({ rev: 0 })}\n\n`);   // 先发一帧，让前端立刻握手
  sseClients.add(res);
  const hb = setInterval(() => { try { res.write(': hb\n\n'); } catch (e) { /* 连接已断，close 事件会清理 */ } }, 20000);
  req.on('close', () => { clearInterval(hb); sseClients.delete(res); });
});
function broadcast(rev) {
  const msg = `data: ${JSON.stringify({ rev })}\n\n`;
  for (const c of sseClients) { try { c.write(msg); } catch (e) { sseClients.delete(c); } }
}

// 读取共享数据。三种用法：
//   /api/state                      → 全部（兼容旧客户端）
//   /api/state?cols=menu,orders     → 只读指定的集合（各页面按需拉取，省命令/带宽）
//   /api/state?hist=1               → 只读「归档订单」（已完成标签按需加载旧单时用）
// rev 永远返回，用于多设备判断是否有更新。
app.get('/api/state', async (req, res) => {
  if (!redis) return noRedis(res);
  try {
    const cols = String(req.query.cols || '').split(',').map(s => s.trim()).filter(Boolean);
    const wantHist = String(req.query.hist || '') === '1';
    const all = cols.length === 0 && !wantHist;   // 没指定 cols 且不是只取归档 → 全量
    const want = c => all || cols.includes(c);

    const names = [], reqs = [];
    const add = (name, key) => { if (want(name)) { names.push(name); reqs.push(redis.get(key)); } };
    add('menu', K.menu); add('cats', K.cats); add('users', K.users);
    add('orders', K.orders); add('prepDone', K.prepDone); add('pendingDone', K.pendingDone);
    names.push('rev'); reqs.push(redis.get(K.rev));
    if (wantHist) { names.push('ordersHist'); reqs.push(redis.get(K.ordersHist)); }

    const vals = await Promise.all(reqs);
    const out = {};
    names.forEach((n, i) => { out[n] = vals[i]; });
    out.rev = Number(out.rev) || 0;
    if (out.ordersHist !== undefined) out.ordersHist = Object.values(parseHist(out.ordersHist));
    res.json(out);
  } catch (e) {
    res.status(500).json({ error: String(e && e.message || e) });
  }
});

// 轻量版本号查询：前端轮询先用它比对「有没有更新」，没变就不拉全量。
// 只读 1 个 key（1 条命令），把每次轮询的开销从 7 条命令降到 1 条。
app.get('/api/rev', async (req, res) => {
  if (!redis) return noRedis(res);
  try {
    const rev = await redis.get(K.rev);
    res.json({ rev: Number(rev) || 0 });
  } catch (e) {
    res.status(500).json({ error: String(e && e.message || e) });
  }
});

// 保存共享数据：body 里给哪个集合就只写哪个集合
// 订单特殊处理：按唯一标识「合并」而不是整段覆盖，避免多台设备同时下单时互相把对方的新单冲掉
app.put('/api/state', async (req, res) => {
  if (!redis) return noRedis(res);
  if (!authOk(req)) return res.status(401).json({ error: '口令错误或缺失 / key required' });
  try {
    const body = req.body || {};
    const out = { ok: true };

    // ---- 订单：合并 + 删除墓碑 + 归档「已完成且超过 24 小时」的单 ----
    if (body.orders !== undefined || body.orderDel !== undefined) {
      const [cur, tombRaw] = await Promise.all([redis.get(K.orders), redis.get(K.orderDel)]);
      const tomb = (tombRaw && typeof tombRaw === 'object' && !Array.isArray(tombRaw)) ? { ...tombRaw } : {};
      putTombstone(tomb, body.orderDel);
      const merged = mergeOrders(cur, body.orders, tomb);
      const now = Date.now();
      const toArch = merged.filter(o => isOldDone(o, now));
      const active = merged.filter(o => !isOldDone(o, now));
      await Promise.all([redis.set(K.orders, active), redis.set(K.orderDel, tomb)]);
      // 有需要归档的单才去读/写归档（避免每次点单都读一遍越积越大的历史，反而更费带宽）
      if (toArch.length) {
        const hist = parseHist(await redis.get(K.ordersHist));
        for (const o of toArch) hist[orderUid(o)] = o;
        await redis.set(K.ordersHist, hist);
      }
      // 把合并后的权威结果回给客户端，保证各设备立刻收敛
      out.orders = active;
    }

    // ---- 「已完成」标记：按 uid 取并集，把合并后的权威结果回给客户端，保证多人立刻收敛 ----
    if (body.prepDone !== undefined || body.pendingDone !== undefined) {
      const [curPrep, curPend] = await Promise.all([redis.get(K.prepDone), redis.get(K.pendingDone)]);
      const prep = body.prepDone !== undefined ? mergeMarks(curPrep, body.prepDone) : curPrep;
      const pend = body.pendingDone !== undefined ? mergeMarks(curPend, body.pendingDone) : curPend;
      await Promise.all([redis.set(K.prepDone, prep || {}), redis.set(K.pendingDone, pend || {})]);
      out.prepDone = prep || {};
      out.pendingDone = pend || {};
    }

    // ---- 清空「已完成」时，连归档里的历史单一并清掉 ----
    if (body.clearHist) await redis.del(K.ordersHist);

    // ---- 其余集合：整段覆盖即可 ----
    const jobs = [];
    for (const c of ['menu', 'cats', 'users']) if (body[c] !== undefined) jobs.push(redis.set(K[c], body[c]));
    if (jobs.length) await Promise.all(jobs);

    out.rev = await redis.incr(K.rev);
    broadcast(out.rev);          // 立刻通知所有在线页面有更新
    res.json(out);
  } catch (e) {
    res.status(500).json({ error: String(e && e.message || e) });
  }
});

// 前端静态文件（index.html 与 server.js 同目录）
app.use(express.static(__dirname, { index: 'index.html' }));
app.get('*', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

const port = process.env.PORT || 3000;
app.listen(port, () => {
  console.log(`🍢 小吃点单已启动：http://localhost:${port}  (Redis: ${redis ? '已连接' : '未配置'})`);
});
