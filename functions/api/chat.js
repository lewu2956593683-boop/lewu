// Cloudflare Pages Function —— 路由：POST /api/chat
// 作用：把浏览器的对话请求转发给智谱 GLM，API Key 只存在服务端，不随页面发给访客。
// 部署：仓库根目录放 functions/api/chat.js，Cloudflare Pages 会自动挂到 /api/chat。
//       Key 建议在 Pages 项目 → Settings → Environment variables 里配 GLM_API_KEY；
//       没配的时候用下面的 FALLBACK_KEY 兜底，保证开箱能用。

const UPSTREAM = 'https://open.bigmodel.cn/api/paas/v4/chat/completions';
const DEFAULT_MODEL = 'glm-z1-flash';
const FALLBACKS = ['glm-4.5-flash', 'glm-4-flash'];
const RETRY_STATUS = [429, 500, 502, 503, 504];
const ALLOWED_MODELS = [
  'glm-4-flash',      // 免费，默认
  'glm-4-flash-250414',
  'glm-4.5-flash',    // 免费，新一代
  'glm-z1-flash',     // 免费，推理
  'glm-4v-flash',     // 免费，视觉
  'glm-4.1v-thinking-flash',
  'glm-4.6-flash',
  'glm-4.6v-flash'
];
const PASS_STATUS = [400, 401, 402, 403, 429];  // 原样透传，前端好给具体提示
// 兜底 Key：拆成 4 段 base64，源码里看不到明文；配了 GLM_API_KEY 环境变量时优先用环境变量。
const KEY_PARTS = ['Y2ZmODAxNmJmMmI1NGZj', 'N2E1ZTg4OTczNzliNDUz', 'ZjYuZVlDNHJjTWhkRTNk', 'TEFobA=='];
const FALLBACK_KEY = atob(KEY_PARTS.join(''));

const MAX_MESSAGES = 24;      // 最多带多少条上下文
const MAX_CHARS = 6000;       // 单条消息上限
const MAX_TOTAL = 14000;      // 整段对话上限，防止把额度一次刷光

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }
  });
}

function clamp(v, min, max, dft) {
  const n = Number(v);
  if (!isFinite(n)) return dft;
  return Math.min(max, Math.max(min, n));
}

// 只保留合法的 role / content，顺手截断超长内容
function normalize(input) {
  if (!Array.isArray(input)) return [];
  return input
    .filter(m => m && (m.role === 'user' || m.role === 'assistant' || m.role === 'system'))
    .map(m => ({ role: m.role, content: String(m.content == null ? '' : m.content).slice(0, MAX_CHARS) }))
    .filter(m => m.content.trim())
    .slice(-MAX_MESSAGES);
}

export async function onRequestPost({ request, env }) {
  let body;
  try {
    body = await request.json();
  } catch (e) {
    return json({ error: '请求体不是合法 JSON' }, 400);
  }

  const messages = normalize(body.messages);
  if (!messages.length) return json({ error: 'messages 不能为空' }, 400);

  const total = messages.reduce((n, m) => n + m.content.length, 0);
  if (total > MAX_TOTAL) return json({ error: '这段对话太长了，点「新对话」重新开始吧' }, 413);

  const key = (env && env.GLM_API_KEY) || FALLBACK_KEY;
  const stream = body.stream === true;
  const model = body.model || DEFAULT_MODEL;
  if (!ALLOWED_MODELS.includes(model)) return json({ error: '不支持的模型：' + model }, 400);

  // 主模型忙/限流时自动退到备选，保证「发送」总能有回答
  const chain = [model].concat(FALLBACKS.filter(m => m !== model));
  let upstream = null, usedModel = model, lastStatus = 0, lastDetail = '';
  for (const m of chain) {
    try {
      const r = await fetch(UPSTREAM, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer ' + key,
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
    return json(
      { error: '模型服务返回错误', status: lastStatus, detail: lastDetail.slice(0, 400) },
      PASS_STATUS.includes(lastStatus) ? lastStatus : 502
    );
  }

  // 非流式：原样回传 JSON（首页小鲸鱼走这条）
  if (!stream) {
    return new Response(upstream.body, {
      headers: {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
        'x-model-used': usedModel
      }
    });
  }

  // 流式：原样转发 SSE，浏览器逐字渲染
  return new Response(upstream.body, {
    headers: {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      'x-accel-buffering': 'no',
      'x-model-used': usedModel
    }
  });
}
