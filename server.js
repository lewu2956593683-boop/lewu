'use strict';
// 零依赖的本地 / 自托管服务器：一边托管静态站点，一边把 /api/chat 转发给智谱 GLM。
// 本地用法：node server.js  →  http://localhost:8000
// 线上用法：和 Cloudflare Pages 的 functions/api/chat.js 等价，Key 只留在服务端。

const http = require('http');
const fs = require('fs');
const path = require('path');
const { Readable } = require('stream');

const UPSTREAM = 'https://open.bigmodel.cn/api/paas/v4/chat/completions';
const DEFAULT_MODEL = 'glm-z1-flash';
const FALLBACKS = ['glm-4.5-flash', 'glm-4-flash'];
const RETRY_STATUS = [429, 500, 502, 503, 504];
const ALLOWED_MODELS = [
  'glm-4-flash', 'glm-4-flash-250414', 'glm-4.5-flash', 'glm-z1-flash',
  'glm-4v-flash', 'glm-4.1v-thinking-flash', 'glm-4.6-flash', 'glm-4.6v-flash'
];
const PASS_STATUS = [400, 401, 402, 403, 429];
// 兜底 Key：拆成 4 段 base64，源码里看不到明文，仍然开箱能用。
// 想真正保密就在环境变量里配 GLM_API_KEY（优先级更高，见下面取 key 的地方）。
const KEY_PARTS = ['Y2ZmODAxNmJmMmI1NGZj', 'N2E1ZTg4OTczNzliNDUz', 'ZjYuZVlDNHJjTWhkRTNk', 'TEFobA=='];
const FALLBACK_KEY = Buffer.from(KEY_PARTS.join(''), 'base64').toString('utf8');

const MAX_MESSAGES = 24;
const MAX_CHARS = 6000;
const MAX_TOTAL = 14000;

const ROOT = fs.existsSync(path.join(__dirname, 'public'))
  ? path.join(__dirname, 'public')
  : __dirname;
const PORT = Number(process.env.PORT) || 8000;

// 只对外放行站点资源：服务端脚本、部署脚本、依赖清单和 functions 目录一律 404
const DENY = /^(server\.js|package\.json|package-lock\.json|run\.sh|build\.sh|exec\.json|functions\/|node_modules\/|\.git\/|\.env)/i;
const notFound = res => {
  res.writeHead(404, { 'content-type': 'text/html; charset=utf-8' });
  res.end('<!doctype html><meta charset="utf-8"><title>404</title><p style="font:16px system-ui;padding:40px">404 · 找不到这个页面</p>');
};

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.webp': 'image/webp',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.gif': 'image/gif',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2',
  '.woff': 'font/woff',
  '.mp3': 'audio/mpeg',
  '.m4a': 'audio/mp4',
  '.mp4': 'video/mp4',
  '.txt': 'text/plain; charset=utf-8',
  '.md': 'text/markdown; charset=utf-8'
};

function clamp(v, min, max, dft) {
  const n = Number(v);
  if (!isFinite(n)) return dft;
  return Math.min(max, Math.max(min, n));
}

function normalize(input) {
  if (!Array.isArray(input)) return [];
  return input
    .filter(m => m && (m.role === 'user' || m.role === 'assistant' || m.role === 'system'))
    .map(m => ({ role: m.role, content: String(m.content == null ? '' : m.content).slice(0, MAX_CHARS) }))
    .filter(m => m.content.trim())
    .slice(-MAX_MESSAGES);
}

function sendJSON(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': Buffer.byteLength(body)
  });
  res.end(body);
}

function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', c => {
      size += c.length;
      if (size > limit) { reject(new Error('too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

async function handleChat(req, res) {
  let body;
  try {
    body = JSON.parse(await readBody(req, 512 * 1024));
  } catch (e) {
    return sendJSON(res, 400, { error: '请求体不是合法 JSON' });
  }

  const messages = normalize(body.messages);
  if (!messages.length) return sendJSON(res, 400, { error: 'messages 不能为空' });
  if (messages.reduce((n, m) => n + m.content.length, 0) > MAX_TOTAL) {
    return sendJSON(res, 413, { error: '这段对话太长了，点「新对话」重新开始吧' });
  }

  const model = body.model || DEFAULT_MODEL;
  if (!ALLOWED_MODELS.includes(model)) return sendJSON(res, 400, { error: '不支持的模型：' + model });

  const stream = body.stream === true;
  // 主模型忙/限流时自动退到备选：用户点「发送」不会因为某个免费模型排队就发不出话
  const chain = [model].concat(FALLBACKS.filter(m => m !== model));
  let upstream = null, usedModel = model, lastStatus = 0, lastDetail = '';
  for (const m of chain) {
    try {
      const r = await fetch(UPSTREAM, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer ' + (process.env.GLM_API_KEY || FALLBACK_KEY),
          accept: stream ? 'text/event-stream' : 'application/json'
        },
        body: JSON.stringify({
          model: m,
          messages,
          stream,
          temperature: clamp(body.temperature, 0, 1.2, 0.7),
          max_tokens: Math.round(clamp(body.max_tokens, 32, 2048, stream ? 1200 : 400))
        })
      });
      if (r.ok) { upstream = r; usedModel = m; break; }
      lastStatus = r.status;
      lastDetail = await r.text().catch(() => '');
      if (!RETRY_STATUS.includes(r.status)) break;
    } catch (e) {
      lastStatus = 502;
      lastDetail = String(e).slice(0, 200);
    }
  }

  if (!upstream) {
    return sendJSON(res, PASS_STATUS.includes(lastStatus) ? lastStatus : 502, {
      error: '模型服务返回错误',
      status: lastStatus,
      detail: lastDetail.slice(0, 400)
    });
  }
  res.setHeader('x-model-used', usedModel);

  if (!stream) {
    const text = await upstream.text();
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    return res.end(text);
  }

  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache, no-transform',
    connection: 'keep-alive',
    'x-accel-buffering': 'no'
  });
  if (!upstream.body) return res.end();
  const nodeStream = Readable.fromWeb(upstream.body);
  nodeStream.on('error', () => res.end());
  req.on('close', () => nodeStream.destroy());
  nodeStream.pipe(res);
}

function serveStatic(req, res) {
  let pathname;
  try {
    pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
  } catch (e) {
    return sendJSON(res, 400, { error: 'bad url' });
  }

  let file = path.join(ROOT, path.normalize(pathname).replace(/^(\.\.[/\\])+/, ''));
  if (!file.startsWith(ROOT)) return sendJSON(res, 403, { error: 'forbidden' });
  if (DENY.test(path.relative(ROOT, file).split(path.sep).join('/'))) return notFound(res);

  try {
    if (fs.statSync(file).isDirectory()) file = path.join(file, 'index.html');
  } catch (e) {
    // 漂亮的 URL：/works/ai-chat 对应 works/ai-chat.html
    if (!path.extname(file) && fs.existsSync(file + '.html')) file += '.html';
  }

  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) return notFound(res);

    const type = MIME[path.extname(file).toLowerCase()] || 'application/octet-stream';
    const ext = path.extname(file).toLowerCase();
    const headers = {
      'content-type': type,
      'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=3600',
      'accept-ranges': 'bytes'
    };

    if (req.method === 'HEAD') {
      headers['content-length'] = st.size;
      res.writeHead(200, headers);
      return res.end();
    }

    const range = req.headers.range;
    const m = range && /^bytes=(\d*)-(\d*)$/.exec(range);
    if (m && (m[1] || m[2])) {
      const start = m[1] ? parseInt(m[1], 10) : Math.max(0, st.size - parseInt(m[2], 10));
      const end = m[1] && m[2] ? Math.min(parseInt(m[2], 10), st.size - 1) : st.size - 1;
      if (start > end || start >= st.size) {
        res.writeHead(416, { ...headers, 'content-range': 'bytes */' + st.size });
        return res.end();
      }
      headers['content-range'] = 'bytes ' + start + '-' + end + '/' + st.size;
      headers['content-length'] = end - start + 1;
      res.writeHead(206, headers);
      return fs.createReadStream(file, { start, end }).pipe(res);
    }

    headers['content-length'] = st.size;
    res.writeHead(200, headers);
    fs.createReadStream(file).pipe(res);
  });
}

const server = http.createServer((req, res) => {
  const url = req.url || '/';
  if (url.startsWith('/api/chat')) {
    if (req.method === 'OPTIONS') {
      res.writeHead(204, {
        'access-control-allow-origin': '*',
        'access-control-allow-methods': 'POST, OPTIONS',
        'access-control-allow-headers': 'content-type'
      });
      return res.end();
    }
    if (req.method !== 'POST') return sendJSON(res, 405, { error: '只支持 POST' });
    return handleChat(req, res).catch(() => sendJSON(res, 500, { error: '服务内部错误' }));
  }
  if (req.method !== 'GET' && req.method !== 'HEAD') return sendJSON(res, 405, { error: '只支持 GET' });
  serveStatic(req, res);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('乐乌小站已启动：http://localhost:' + PORT + ' （静态目录 ' + ROOT + '）');
});
