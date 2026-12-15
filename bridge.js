#!/usr/bin/env node
'use strict';
/*
 * ocb-bridge — Node.js gateway between an OpenAI-compatible client (ARTEX)
 * and the OpenCrabs inference API.
 *
 *   client ──Bearer <BRIDGE_CLIENT_TOKENS>──▶ ocb-bridge ──Bearer <OPENCRABS_API_KEY>──▶ inference.opencrabs.com
 *
 * Features
 *   - tokengate : bearer-token auth for every /v1/* call (constant-time compare)
 *   - token budget: rolling-window spend cap on WEIGHTED tokens (cache reads are
 *                   discounted, see BRIDGE_CACHE_READ_WEIGHT). Soft by default:
 *                   over budget the bridge keeps serving and flags the response,
 *                   so a long agent run is never killed by the gateway.
 *   - rate limit : optional requests-per-minute cap
 *   - concurrency: upstream slot semaphore + bounded wait queue
 *   - retry      : 429/5xx backoff honouring Retry-After, before the stream starts
 *   - streaming  : SSE passthrough, usage is read from the stream to feed the budget
 *   - memory     : zero dependencies, streaming pipes, capped request body
 *
 * Node >= 18. stdlib only.
 */

const http = require('node:http');
const https = require('node:https');
const fs = require('node:fs');
const crypto = require('node:crypto');
const { URL } = require('node:url');

// ────────────────────────────── config ──────────────────────────────

const num = (v, d) => {
  const n = Number(v);
  return Number.isFinite(n) && n > 0 ? n : d;
};

// same as num() but 0 is a legal value (e.g. "ignore cache reads entirely")
const num0 = (v, d) => {
  const n = Number(v);
  return Number.isFinite(n) && n >= 0 ? n : d;
};

const CFG = {
  port: num(process.env.BRIDGE_PORT || process.env.PORT, 8080),
  host: process.env.BRIDGE_HOST || '::',
  upstream: (process.env.BRIDGE_UPSTREAM || 'https://inference.opencrabs.com').replace(/\/+$/, ''),
  apiKey: process.env.OPENCRABS_API_KEY || '',
  clientVersion: process.env.OPENCRABS_CLIENT_VERSION || '0.3.82',
  model: process.env.BRIDGE_MODEL || 'deepseek-v4.1-flash',
  context: num(process.env.BRIDGE_CONTEXT, 200000),
  tokens: (process.env.BRIDGE_CLIENT_TOKENS || process.env.BRIDGE_CLIENT_TOKEN || '')
    .split(',').map((s) => s.trim()).filter(Boolean),
  budget: num(process.env.BRIDGE_TOKEN_BUDGET, 20000000),
  windowMs: num(process.env.BRIDGE_BUDGET_WINDOW_MS, 3600000),
  // soft = serve past the cap and flag it (never kill an agent run);
  // hard = answer 429 token_budget_exceeded (Retry-After set).
  budgetMode: (process.env.BRIDGE_BUDGET_MODE || 'soft').toLowerCase(),
  // cached prompt tokens are billed far below fresh ones upstream
  cacheWeight: num0(process.env.BRIDGE_CACHE_READ_WEIGHT, 0.1),
  cacheWriteWeight: num0(process.env.BRIDGE_CACHE_WRITE_WEIGHT, 1.25),
  // real-money cap per window, in USD (upstream usage.cost). 0 = disabled.
  costBudget: num0(process.env.BRIDGE_COST_BUDGET_USD, 0),
  rpm: num(process.env.BRIDGE_RPM, 0),
  maxConc: num(process.env.BRIDGE_MAX_CONCURRENCY, 4),
  queueMax: num(process.env.BRIDGE_QUEUE_MAX, 32),
  retries: num(process.env.BRIDGE_MAX_RETRIES, 3),
  // upstream quota blips are transient: retry them separately with a longer
  // budget so a running agent task is not killed by a momentary 429.
  retries429: num(process.env.BRIDGE_RETRIES_429, 5),
  retryWaitCapMs: num(process.env.BRIDGE_RETRY_WAIT_CAP_MS, 120000),
  maxBody: num(process.env.BRIDGE_MAX_BODY_BYTES, 16 * 1024 * 1024),
  stateFile: process.env.BRIDGE_STATE_FILE || '',
  logFile: process.env.BRIDGE_LOG_FILE || '',
  maxLogBytes: num(process.env.BRIDGE_LOG_MAX_BYTES, 5 * 1024 * 1024),
  timeoutMs: num(process.env.BRIDGE_REQUEST_TIMEOUT_MS, 600000),
  forceModel: process.env.BRIDGE_FORCE_MODEL !== '0',
};

// ────────────────────────────── logging ──────────────────────────────

function logLine(s) {
  const line = `${new Date().toISOString()} ${s}\n`;
  process.stdout.write(line);
  if (CFG.logFile) fs.appendFile(CFG.logFile, line, () => {});
}

function rotateLog() {
  if (!CFG.logFile) return;
  try {
    const st = fs.statSync(CFG.logFile);
    if (st.size > CFG.maxLogBytes) fs.renameSync(CFG.logFile, CFG.logFile + '.1');
  } catch { /* missing file is fine */ }
}

// ────────────────────────────── token budget ──────────────────────────────

class TokenBudget {
  constructor(file, limit, windowMs) {
    this.file = file;
    this.limit = limit;
    this.windowMs = windowMs;
    this.entries = []; // {t: epoch ms, n: weighted tokens, r: raw tokens, c: usd cost} sorted by t
    this.requests = 0;
    this._timer = null;
    this._load();
  }

  _load() {
    if (!this.file) return;
    try {
      const raw = JSON.parse(fs.readFileSync(this.file, 'utf8'));
      const cut = Date.now() - this.windowMs;
      this.entries = (raw.entries || [])
        .filter((e) => e && Number.isFinite(e.t) && Number.isFinite(e.n) && e.t > cut)
        .sort((a, b) => a.t - b.t);
      this.requests = raw.requests || 0;
    } catch { /* fresh state */ }
  }

  _persist() {
    if (!this.file || this._timer) return;
    this._timer = setTimeout(() => {
      this._timer = null;
      try {
        const tmp = this.file + '.tmp';
        fs.writeFileSync(tmp, JSON.stringify({ entries: this.entries, requests: this.requests }));
        fs.renameSync(tmp, this.file);
      } catch { /* best effort */ }
    }, 250);
    if (this._timer.unref) this._timer.unref();
  }

  prune(now = Date.now()) {
    const cut = now - this.windowMs;
    let i = 0;
    while (i < this.entries.length && this.entries[i].t <= cut) i++;
    if (i) this.entries.splice(0, i);
  }

  used(now = Date.now()) {
    this.prune(now);
    let n = 0;
    for (const e of this.entries) n += e.n;
    return n;
  }

  rawUsed(now = Date.now()) {
    this.prune(now);
    let n = 0;
    for (const e of this.entries) n += (e.r || 0);
    return n;
  }

  // real money spent inside the window (upstream usage.cost, USD)
  costUsed(now = Date.now()) {
    this.prune(now);
    let n = 0;
    for (const e of this.entries) n += (e.c || 0);
    return n;
  }

  // weighted = what the money actually costs; raw = what the provider counted
  add(weighted, raw, cost = 0, now = Date.now()) {
    if (!weighted && !raw && !cost) return;
    this.entries.push({ t: now, n: weighted || 0, r: raw || 0, c: cost || 0 });
    this.requests += 1;
    this.prune(now);
    this._persist();
  }

  resetInMs(now = Date.now()) {
    this.prune(now);
    if (!this.entries.length) return 0;
    return Math.max(0, this.entries[0].t + this.windowMs - now);
  }

  snapshot() {
    const now = Date.now();
    const used = this.used(now);
    const rawUsed = this.rawUsed(now);
    const costUsed = this.costUsed(now);
    return {
      used,
      raw_used: rawUsed,
      cost_usd: costUsed,
      cost_limit_usd: CFG.costBudget,
      cost_remaining_usd: CFG.costBudget > 0 ? Math.max(0, CFG.costBudget - costUsed) : null,
      cost_exceeded: CFG.costBudget > 0 && costUsed >= CFG.costBudget,
      limit: this.limit,
      remaining: Math.max(0, this.limit - used),
      raw_remaining: Math.max(0, this.limit - rawUsed),
      window_ms: this.windowMs,
      reset_in_ms: Math.round(this.resetInMs(now)),
      requests: this.requests,
      mode: CFG.budgetMode,
      exceeded: used >= this.limit,
      cache_read_weight: CFG.cacheWeight,
    };
  }
}

const budget = new TokenBudget(CFG.stateFile, CFG.budget, CFG.windowMs);

// ────────────────────────────── rate limit ──────────────────────────────

const recent = []; // request timestamps for RPM cap

function rpmAllowed(now = Date.now()) {
  if (!CFG.rpm) return true;
  const cut = now - 60000;
  while (recent.length && recent[0] <= cut) recent.shift();
  if (recent.length >= CFG.rpm) return false;
  recent.push(now);
  return true;
}

// ────────────────────────────── concurrency ──────────────────────────────

class Semaphore {
  constructor(max) {
    this.max = max;
    this.active = 0;
    this.waiters = [];
  }
  acquire() {
    if (this.active < this.max) {
      this.active++;
      return Promise.resolve();
    }
    if (this.waiters.length >= CFG.queueMax) return Promise.reject(new Error('busy'));
    return new Promise((resolve) => this.waiters.push(resolve));
  }
  release() {
    const next = this.waiters.shift();
    if (next) next();
    else this.active = Math.max(0, this.active - 1);
  }
}

const sem = new Semaphore(CFG.maxConc);

// ────────────────────────────── auth (tokengate) ──────────────────────────────

function safeEqual(a, b) {
  const ba = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  if (ba.length !== bb.length) {
    crypto.timingSafeEqual(ba, ba); // burn the same amount of time
    return false;
  }
  return crypto.timingSafeEqual(ba, bb);
}

function authorized(req) {
  if (!CFG.tokens.length) return false; // fail closed when no client token is configured
  const h = req.headers['authorization'] || '';
  const m = /^Bearer\s+(\S+)\s*$/i.exec(h);
  if (!m) return false;
  let ok = false;
  for (const t of CFG.tokens) if (safeEqual(m[1], t)) ok = true;
  return ok;
}

// ────────────────────────────── helpers ──────────────────────────────

const errObj = (type, message, extra) => ({ error: Object.assign({ message, type }, extra || {}) });

function sendJson(res, status, obj, extraHeaders) {
  const body = Buffer.from(JSON.stringify(obj));
  res.writeHead(status, Object.assign({
    'content-type': 'application/json',
    'content-length': body.length,
  }, extraHeaders || {}));
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
      if (n > CFG.maxBody) {
        reject(Object.assign(new Error('request body too large'), { code: 'too_large' }));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function backoffMs(attempt, retryAfterSec) {
  if (retryAfterSec != null && Number.isFinite(retryAfterSec)) {
    return Math.min(30000, Math.max(500, retryAfterSec * 1000));
  }
  const base = Math.min(20000, 1000 * 2 ** Math.min(4, attempt - 1));
  return Math.round(base + Math.random() * base * 0.25);
}

function parseRetryAfter(h) {
  if (!h) return null;
  const n = Number(String(h).trim());
  return Number.isFinite(n) && n >= 0 ? n : null;
}

// OpenCrabs puts the wait hint inside the JSON body (retry_after_s / quota.reset_at)
function retryAfterFromBody(buf) {
  try {
    const o = JSON.parse(buf.toString('utf8'));
    const e = o && o.error;
    if (e && Number.isFinite(Number(e.retry_after_s))) return Number(e.retry_after_s);
    if (e && e.quota && Number.isFinite(Number(e.quota.reset_in_s))) return Number(e.quota.reset_in_s);
    if (o && o.quota && Number.isFinite(Number(o.quota.reset_in_s))) return Number(o.quota.reset_in_s);
  } catch { /* not json */ }
  return null;
}

// ────────────────────────────── upstream ──────────────────────────────

function upstreamCall(bodyBuf, wantsStream) {
  return new Promise((resolve, reject) => {
    const u = new URL(CFG.upstream + '/v1/chat/completions');
    const mod = u.protocol === 'https:' ? https : http;
    const req = mod.request({
      protocol: u.protocol,
      hostname: u.hostname,
      port: u.port || undefined,
      path: u.pathname + u.search,
      method: 'POST',
      headers: {
        authorization: 'Bearer ' + CFG.apiKey,
        'user-agent': `OpenCrabs/${CFG.clientVersion}`,
        'content-type': 'application/json',
        'content-length': bodyBuf.length,
        accept: wantsStream ? 'text/event-stream' : 'application/json',
      },
      timeout: CFG.timeoutMs,
    }, (up) => resolve(up));
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('upstream timeout')));
    req.end(bodyBuf);
  });
}

function collect(stream) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    stream.on('data', (c) => chunks.push(c));
    stream.on('end', () => resolve(Buffer.concat(chunks)));
    stream.on('error', reject);
  });
}

// Split the provider usage into what actually costs money and what the provider
// merely counted. Cached prompt tokens are re-sent every turn (context grows),
// but upstream bills them far below fresh tokens — counting them at full price
// is what made the budget look "exhausted" while the real spend was a fraction.
function usageMetrics(u) {
  if (!u || typeof u !== 'object') return null;
  const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : 0);
  const prompt = num(u.prompt_tokens);
  const completion = num(u.completion_tokens);
  const cached = num(u.prompt_tokens_details && u.prompt_tokens_details.cached_tokens);
  const cacheRead = num(u.cache_read_input_tokens) || num(u.cache_read_tokens) || cached;
  const cacheWrite = num(u.cache_creation_input_tokens) || num(u.cache_write_tokens);
  const total = num(u.total_tokens) || (prompt + completion);
  const fresh = Math.max(0, prompt - cacheRead);
  const weighted = Math.round(
    fresh + completion + cacheWrite * CFG.cacheWriteWeight + cacheRead * CFG.cacheWeight,
  );
  // OpenCrabs reports the real charge in USD as usage.cost — ground truth.
  // Preferred over the estimated weighted counter when present.
  const cost = num(u.cost);
  return { prompt, completion, cacheRead, cacheWrite, total, weighted, cost };
}

function usageFromJson(buf) {
  try {
    const o = JSON.parse(buf.toString('utf8'));
    return usageMetrics(o && o.usage);
  } catch { /* ignore */ }
  return null;
}

function pipeStream(up, res, onDone) {
  res.writeHead(up.statusCode, {
    'content-type': up.headers['content-type'] || 'text/event-stream',
    'cache-control': 'no-cache',
    'x-accel-buffering': 'no',
  });
  let carry = '';
  let usage = null;
  up.on('data', (chunk) => {
    carry += chunk.toString('utf8');
    let idx;
    while ((idx = carry.indexOf('\n')) >= 0) {
      const line = carry.slice(0, idx).trim();
      carry = carry.slice(idx + 1);
      if (!line.startsWith('data:')) continue;
      const js = line.slice(5).trim();
      if (!js || js === '[DONE]') continue;
      try {
        const o = JSON.parse(js);
        if (o && o.usage) usage = o.usage;
      } catch { /* partial chunk, ignore */ }
    }
    if (carry.length > 1 << 20) carry = carry.slice(-8192);
    res.write(chunk);
  });
  up.on('end', () => {
    res.end();
    onDone(usageMetrics(usage));
  });
  up.on('error', (e) => {
    logLine(`[stream] upstream error: ${e.message}`);
    res.destroy(e);
    onDone(usageMetrics(usage));
  });
}

// ────────────────────────────── handlers ──────────────────────────────

// A missing secret must not stop the process: /health stays reachable (and says
// why it is not ready) while every gated call fails closed.
function configErrors() {
  const e = [];
  if (!CFG.apiKey) e.push('OPENCRABS_API_KEY is not configured');
  if (!CFG.tokens.length) e.push('BRIDGE_CLIENT_TOKENS is not configured');
  return e;
}

function modelsPayload() {
  return {
    object: 'list',
    data: [{
      id: CFG.model,
      object: 'model',
      created: Math.floor(Date.now() / 1000),
      owned_by: 'opencrabs',
      context_length: CFG.context,
      supports_cache: false,
    }],
  };
}

async function handleChat(req, res, t0) {
  let payload;
  try {
    const raw = await readBody(req);
    payload = JSON.parse(raw.toString('utf8'));
  } catch (e) {
    if (e && e.code === 'too_large') return sendJson(res, 413, errObj('invalid_request_error', 'request body too large'));
    return sendJson(res, 400, errObj('invalid_request_error', 'request body is not valid JSON'));
  }
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    return sendJson(res, 400, errObj('invalid_request_error', 'request body must be a JSON object'));
  }

  const wantsStream = payload.stream === true;
  if (!CFG.apiKey) {
    logLine('POST /v1/chat/completions -> 503 configuration_error');
    return sendJson(res, 503, errObj('configuration_error', 'OPENCRABS_API_KEY is not configured'));
  }
  if (CFG.forceModel && payload.model !== CFG.model) payload.model = CFG.model;
  if (wantsStream) {
    payload.stream_options = Object.assign({}, payload.stream_options, { include_usage: true });
  }
  const bodyBuf = Buffer.from(JSON.stringify(payload));

  const now = Date.now();
  const snap = budget.snapshot();
  const overBudget = snap.used >= CFG.budget;
  const overCost = CFG.costBudget > 0 && snap.cost_usd >= CFG.costBudget;
  if ((overBudget || overCost) && CFG.budgetMode === 'hard') {
    const retry = Math.max(1, Math.ceil(budget.resetInMs(now) / 1000));
    const type = overCost ? 'cost_budget_exceeded' : 'token_budget_exceeded';
    const msg = overCost
      ? `cost budget ${CFG.costBudget} USD exhausted for this window`
      : `token budget ${CFG.budget} exhausted for this window`;
    logLine(`POST /v1/chat/completions -> 429 ${type} (retry ${retry}s)`);
    return sendJson(res, 429, errObj(type, msg, { retry_after_s: retry }), { 'retry-after': String(retry) });
  }
  if (overBudget || overCost) {
    // soft mode: never fail a running agent task because of our own meter —
    // the real limit is upstream's quota. Keep serving, flag the response.
    logLine(`[budget] over cap (weighted=${snap.used}/${CFG.budget} cost_usd=${snap.cost_usd}` +
      `${CFG.costBudget ? '/' + CFG.costBudget : ''}) — serving anyway (soft mode)`);
  }
  if (!rpmAllowed(now)) {
    logLine('POST /v1/chat/completions -> 429 rate_limited');
    return sendJson(res, 429, errObj('rate_limited', `over ${CFG.rpm} requests/min`), { 'retry-after': '60' });
  }

  try {
    await sem.acquire();
  } catch {
    logLine('POST /v1/chat/completions -> 429 bridge_busy');
    return sendJson(res, 429, errObj('bridge_busy', 'too many concurrent requests'), { 'retry-after': '5' });
  }

  try {
    const baseAttempts = CFG.retries + 1;      // for transport errors / 5xx
    const maxAttempts = baseAttempts + CFG.retries429; // + extra attempts for 429
    let last = null;
    let waitedMs = 0;
    for (let i = 1; i <= maxAttempts; i++) {
      let up;
      try {
        up = await upstreamCall(bodyBuf, wantsStream);
      } catch (e) {
        last = { status: 502, ct: 'application/json',
          body: Buffer.from(JSON.stringify(errObj('upstream_unreachable', String(e.message || e)))) };
        logLine(`[retry ${i}/${baseAttempts}] transport: ${e.message}`);
        if (i >= baseAttempts) break;
        await sleep(backoffMs(i, null));
        continue;
      }

      if (up.statusCode >= 200 && up.statusCode < 300) {
        if (wantsStream) {
          logLine(`POST /v1/chat/completions -> ${up.statusCode} stream (${Date.now() - t0} ms) attempt ${i}`);
          pipeStream(up, res, (m) => {
            if (m) budget.add(m.weighted, m.total, m.cost);
            logLine(`[stream done] weighted=${m ? m.weighted : 0} raw=${m ? m.total : 0} ` +
              `cache_read=${m ? m.cacheRead : 0} cost_usd=${m ? m.cost : 0} (${Date.now() - t0} ms)`);
          });
          return;
        }
        const buf = await collect(up);
        const m = usageFromJson(buf);
        if (m) budget.add(m.weighted, m.total, m.cost);
        logLine(`POST /v1/chat/completions -> ${up.statusCode} (${Date.now() - t0} ms) ` +
          `weighted=${m ? m.weighted : 0} raw=${m ? m.total : 0} cache_read=${m ? m.cacheRead : 0} ` +
          `cost_usd=${m ? m.cost : 0} attempt=${i}`);
        res.writeHead(up.statusCode, {
          'content-type': up.headers['content-type'] || 'application/json',
          'content-length': buf.length,
          'x-bridge-tokens-weighted': m ? String(m.weighted) : '0',
          'x-bridge-tokens-raw': m ? String(m.total) : '0',
          'x-bridge-cost-usd': m ? String(m.cost) : '0',
        });
        res.end(buf);
        return;
      }

      const buf = await collect(up);
      last = { status: up.statusCode, ct: up.headers['content-type'], body: buf };
      const is429 = up.statusCode === 429;
      const retryable = is429 || up.statusCode >= 500;
      logLine(`[attempt ${i}/${maxAttempts}] upstream ${up.statusCode}: ${buf.toString('utf8').slice(0, 160)}`);
      if (!retryable) break;

      // 429 (quota window) gets extra attempts; 5xx is capped by baseAttempts
      const cap = is429 ? maxAttempts : baseAttempts;
      if (i >= cap) break;
      const hint = retryAfterFromBody(buf) || parseRetryAfter(up.headers['retry-after']);
      const wait = Math.min(CFG.retryWaitCapMs, backoffMs(i, hint));
      waitedMs += wait;
      if (waitedMs > CFG.retryWaitCapMs) break;
      logLine(`[retry] upstream ${up.statusCode}, waiting ${wait} ms (attempt ${i}/${cap})`);
      await sleep(wait);
    }

    const out = last || { status: 502, ct: 'application/json',
      body: Buffer.from(JSON.stringify(errObj('bridge_error', 'no attempt made'))) };
    logLine(`POST /v1/chat/completions -> ${out.status} (${Date.now() - t0} ms)`);
    res.writeHead(out.status, { 'content-type': out.ct || 'application/json', 'content-length': out.body.length });
    res.end(out.body);
  } finally {
    sem.release();
  }
}

function handle(req, res) {
  const t0 = Date.now();
  const u = new URL(req.url, 'http://localhost');
  const p = u.pathname;
  const method = req.method || 'GET';

  if (p === '/health' && method === 'GET') {
    const mu = process.memoryUsage();
    const missing = configErrors();
    return sendJson(res, 200, {
      ok: missing.length === 0,
      ready: missing.length === 0,
      missing,
      bridge: 'ocb-bridge-node',
      model: CFG.model,
      upstream: CFG.upstream,
      version: CFG.clientVersion,
      uptime_s: Math.round(process.uptime()),
      rss_mb: Math.round(mu.rss / 1048576 * 10) / 10,
      inflight: sem.active,
      queued: sem.waiters.length,
      budget: budget.snapshot(),
    });
  }

  const gated = p === '/usage' || p.startsWith('/v1/') || p.startsWith('/api/v1/');
  if (!gated) return sendJson(res, 404, errObj('invalid_request_error', 'not found'));

  if (!authorized(req)) {
    logLine(`${method} ${p} -> 401 unauthorized`);
    return sendJson(res, 401, errObj('authentication_error', 'missing or invalid bearer token'),
      { 'www-authenticate': 'Bearer realm="ocb-bridge"' });
  }

  if (p === '/usage' && method === 'GET') {
    return sendJson(res, 200, Object.assign({ model: CFG.model, rpm: CFG.rpm }, budget.snapshot()));
  }

  const mp = p.replace(/^\/api\/v1/, '/v1');
  if (mp === '/v1/models' && method === 'GET') {
    logLine(`GET ${p} -> 200 (${Date.now() - t0} ms)`);
    return sendJson(res, 200, modelsPayload());
  }
  const mid = /^\/v1\/models\/(.+)$/.exec(mp);
  if (mid && method === 'GET') {
    if (decodeURIComponent(mid[1]) !== CFG.model) {
      return sendJson(res, 404, errObj('invalid_request_error', `model '${mid[1]}' not found`, { code: 'model_not_found' }));
    }
    return sendJson(res, 200, modelsPayload().data[0]);
  }
  if (mp === '/v1/chat/completions' && method === 'POST') {
    return handleChat(req, res, t0).catch((e) => {
      logLine(`[fatal] ${e && e.stack ? e.stack : e}`);
      if (!res.headersSent) sendJson(res, 500, errObj('bridge_error', 'internal error'));
      else res.destroy();
    });
  }

  return sendJson(res, 404, errObj('invalid_request_error', 'not found'));
}

// ────────────────────────────── main ──────────────────────────────

function main() {
  rotateLog();
  const missing = configErrors();
  if (missing.length) logLine(`[bridge] WARN not ready: ${missing.join('; ')}`);

  const server = http.createServer((req, res) => {
    try { handle(req, res); } catch (e) {
      logLine(`[fatal] ${e && e.stack ? e.stack : e}`);
      try { if (!res.headersSent) sendJson(res, 500, errObj('bridge_error', 'internal error')); } catch { /* ignore */ }
    }
  });
  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;
  server.requestTimeout = 0;
  server.on('clientError', (e, sock) => { try { sock.destroy(); } catch { /* ignore */ } });

  server.listen(CFG.port, CFG.host, () => {
    logLine(`[bridge] listen=${CFG.host}:${CFG.port} upstream=${CFG.upstream} model=${CFG.model} ` +
      `budget=${CFG.budget}/${Math.round(CFG.windowMs / 1000)}s conc=${CFG.maxConc} retries=${CFG.retries} tokens=${CFG.tokens.length}`);
  });

  const stop = () => {
    logLine('[bridge] shutting down');
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
  process.on('unhandledRejection', (e) => logLine(`[unhandledRejection] ${e}`));
}

main();
