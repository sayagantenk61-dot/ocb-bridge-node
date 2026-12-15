#!/usr/bin/env node
'use strict';
/* test.js — self-contained test harness for ocb-bridge (no network, no deps). */

const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');

const results = [];
function check(name, cond, detail) {
  results.push({ name, ok: !!cond, detail: detail || '' });
  console.log(`${cond ? 'PASS' : 'FAIL'}  ${name}${detail ? '  — ' + detail : ''}`);
}

function req(port, method, p, { token, body, stream } = {}) {
  return new Promise((resolve, reject) => {
    const data = body === undefined ? null : Buffer.from(typeof body === 'string' ? body : JSON.stringify(body));
    const headers = {};
    if (token) headers.authorization = 'Bearer ' + token;
    if (data) { headers['content-type'] = 'application/json'; headers['content-length'] = data.length; }
    if (stream) headers.accept = 'text/event-stream';
    const r = http.request({ host: '127.0.0.1', port, method, path: p, headers }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        let json = null;
        try { json = JSON.parse(text); } catch { /* sse or plain */ }
        resolve({ status: res.statusCode, headers: res.headers, text, json });
      });
    });
    r.on('error', reject);
    if (data) r.write(data);
    r.end();
  });
}

function freePort() {
  return new Promise((resolve) => {
    const s = http.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

// ── fake upstream ──────────────────────────────────────────────────────
// usage mirrors a cache-heavy agent turn: 1000 prompt tokens of which 800 are
// cache reads, 5 completion tokens.
const UPSTREAM_USAGE = {
  prompt_tokens: 1000,
  completion_tokens: 5,
  total_tokens: 1005,
  cache_read_input_tokens: 800,
  prompt_tokens_details: { cached_tokens: 800 },
  cost: 0.00042, // OpenCrabs reports the real charge in USD
};
// weighted = (1000-800) + 5 + 800*0.1 = 285
const EXPECTED_WEIGHTED = 285;

const upstreamState = { calls: 0, fail429: 0, last: null, stream: false };

function startUpstream() {
  return new Promise((resolve) => {
    const srv = http.createServer((rq, rs) => {
      const chunks = [];
      rq.on('data', (c) => chunks.push(c));
      rq.on('end', () => {
        upstreamState.calls++;
        const text = Buffer.concat(chunks).toString('utf8');
        let body = null;
        try { body = JSON.parse(text); } catch { /* ignore */ }
        upstreamState.last = { headers: rq.headers, body, path: rq.url, method: rq.method };
        upstreamState.stream = !!(body && body.stream);

        if (upstreamState.fail429 > 0) {
          upstreamState.fail429--;
          rs.writeHead(429, { 'content-type': 'application/json', 'retry-after': '1' });
          rs.end(JSON.stringify({
            error: { message: 'upstream rate limit', type: 'rate_limit', retry_after_s: 1 },
          }));
          return;
        }
        if (body && body.stream) {
          rs.writeHead(200, { 'content-type': 'text/event-stream' });
          rs.write('data: {"choices":[{"delta":{"content":"hi"}}],"usage":null}\n\n');
          rs.write(`data: {"choices":[],"usage":${JSON.stringify(UPSTREAM_USAGE)}}\n\n`);
          rs.write('data: [DONE]\n\n');
          rs.end();
          return;
        }
        rs.writeHead(200, { 'content-type': 'application/json' });
        rs.end(JSON.stringify({
          id: 'cmpl-test', object: 'chat.completion', model: body && body.model,
          choices: [{ index: 0, message: { role: 'assistant', content: 'pong' }, finish_reason: 'stop' }],
          usage: UPSTREAM_USAGE,
        }));
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, port: srv.address().port }));
  });
}

function startBridge(env) {
  const child = spawn(process.execPath, [path.join(__dirname, 'bridge.js')], {
    env: Object.assign({}, process.env, env),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', () => {});
  child.stderr.on('data', (d) => process.stderr.write('[bridge stderr] ' + d));
  return child;
}

async function waitHealth(port, tries = 50) {
  for (let i = 0; i < tries; i++) {
    try {
      const r = await req(port, 'GET', '/health');
      if (r.status === 200) return r.json;
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error('bridge did not become healthy');
}

async function main() {
  const up = await startUpstream();
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ocb-test-'));
  const port = await freePort();
  const env = {
    BRIDGE_PORT: String(port),
    BRIDGE_HOST: '127.0.0.1',
    BRIDGE_UPSTREAM: `http://127.0.0.1:${up.port}`,
    OPENCRABS_API_KEY: 'up-key-test',
    BRIDGE_CLIENT_TOKENS: 'client-token-abc',
    BRIDGE_MODEL: 'deepseek-v4.1-flash',
    BRIDGE_TOKEN_BUDGET: '100000',
    BRIDGE_BUDGET_WINDOW_MS: '60000',
    BRIDGE_MAX_RETRIES: '2',
    BRIDGE_RETRIES_429: '3',
    BRIDGE_RETRY_WAIT_CAP_MS: '5000',
    BRIDGE_STATE_FILE: path.join(tmp, 'usage.json'),
  };
  const bridge = startBridge(env);
  try {
    const health = await waitHealth(port);
    check('health 200 without auth', health.ok === true && health.model === 'deepseek-v4.1-flash');
    check('budget defaults to soft mode', health.budget.mode === 'soft', health.budget.mode);

    let r = await req(port, 'GET', '/v1/models');
    check('models without token -> 401', r.status === 401 && !!r.headers['www-authenticate']);
    r = await req(port, 'GET', '/v1/models', { token: 'wrong' });
    check('models wrong token -> 401', r.status === 401);
    r = await req(port, 'GET', '/v1/models', { token: 'client-token-abc' });
    check('models with token -> 200 deepseek', r.status === 200 && r.json.data[0].id === 'deepseek-v4.1-flash');

    // chat, non-stream; client asks for a different model → rewritten
    r = await req(port, 'POST', '/v1/chat/completions', {
      token: 'client-token-abc',
      body: { model: 'gpt-4o-mini', messages: [{ role: 'user', content: 'ping' }] },
    });
    check('chat non-stream 200', r.status === 200 && r.json.choices[0].message.content === 'pong');
    check('model forced to deepseek-v4.1-flash', upstreamState.last.body.model === 'deepseek-v4.1-flash');
    check('upstream got OpenCrabs UA', upstreamState.last.headers['user-agent'] === 'OpenCrabs/0.3.82',
      upstreamState.last.headers['user-agent']);
    check('upstream got upstream key', upstreamState.last.headers.authorization === 'Bearer up-key-test');
    check('response carries weighted token header', r.headers['x-bridge-tokens-weighted'] === String(EXPECTED_WEIGHTED),
      `weighted=${r.headers['x-bridge-tokens-weighted']} raw=${r.headers['x-bridge-tokens-raw']}`);
    const chatHeaders = r.headers;

    r = await req(port, 'GET', '/usage', { token: 'client-token-abc' });
    check('usage counted weighted tokens (cache discounted)', r.status === 200 && r.json.used === EXPECTED_WEIGHTED,
      JSON.stringify(r.json));
    check('usage keeps raw count separately', r.json.raw_used === UPSTREAM_USAGE.total_tokens,
      `raw_used=${r.json.raw_used}`);
    check('usage tracks real USD cost from upstream', r.json.cost_usd === UPSTREAM_USAGE.cost,
      `cost_usd=${r.json.cost_usd}`);
    check('response carries cost header', chatHeaders['x-bridge-cost-usd'] === String(UPSTREAM_USAGE.cost),
      `x-bridge-cost-usd=${chatHeaders['x-bridge-cost-usd']}`);

    // streaming
    r = await req(port, 'POST', '/v1/chat/completions', {
      token: 'client-token-abc', stream: true,
      body: { model: 'deepseek-v4.1-flash', stream: true, messages: [{ role: 'user', content: 'hi' }] },
    });
    check('stream 200 sse passthrough', r.status === 200 && /data: \[DONE\]/.test(r.text) && r.text.includes('"hi"'),
      r.text.slice(0, 80).replace(/\n/g, ' '));
    check('stream requested include_usage', upstreamState.last.body.stream_options &&
      upstreamState.last.body.stream_options.include_usage === true);
    await new Promise((res) => setTimeout(res, 150));
    r = await req(port, 'GET', '/usage', { token: 'client-token-abc' });
    check('stream usage counted (weighted)', r.json.used === EXPECTED_WEIGHTED * 2, JSON.stringify(r.json));

    // retry: upstream 429 once, then 200
    upstreamState.fail429 = 1;
    const before = upstreamState.calls;
    r = await req(port, 'POST', '/v1/chat/completions', {
      token: 'client-token-abc',
      body: { model: 'deepseek-v4.1-flash', messages: [{ role: 'user', content: 'retry me' }] },
    });
    check('retries upstream 429 then 200', r.status === 200 && upstreamState.calls - before === 2,
      `calls=${upstreamState.calls - before}`);

    const h2 = await req(port, 'GET', '/health');
    check('rss under 200MB', h2.json.rss_mb < 200, `rss=${h2.json.rss_mb}MB`);
  } finally {
    bridge.kill('SIGTERM');
    // NOTE: the fake upstream stays up — the budget bridges below still need it
  }

  // ── soft budget: over cap but still served (never kill a running task) ──
  const port2 = await freePort();
  const b2 = startBridge(Object.assign({}, env, {
    BRIDGE_PORT: String(port2),
    BRIDGE_TOKEN_BUDGET: '50',
    BRIDGE_STATE_FILE: path.join(tmp, 'usage2.json'),
  }));
  try {
    await waitHealth(port2);
    const body = { model: 'deepseek-v4.1-flash', messages: [{ role: 'user', content: 'x' }] };
    const a = await req(port2, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    const b = await req(port2, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    const c = await req(port2, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    check('soft budget: calls still served past cap', a.status === 200 && b.status === 200 && c.status === 200,
      `${a.status},${b.status},${c.status}`);
    const u2 = await req(port2, 'GET', '/usage', { token: 'client-token-abc' });
    check('soft budget: usage flags exceeded', u2.json.exceeded === true && u2.json.mode === 'soft',
      JSON.stringify(u2.json));
  } finally { b2.kill('SIGTERM'); }

  // ── hard budget: explicit 429 with Retry-After ──
  const port2b = await freePort();
  const b2b = startBridge(Object.assign({}, env, {
    BRIDGE_PORT: String(port2b),
    BRIDGE_TOKEN_BUDGET: '50',
    BRIDGE_BUDGET_MODE: 'hard',
    BRIDGE_STATE_FILE: path.join(tmp, 'usage2b.json'),
  }));
  try {
    await waitHealth(port2b);
    const body = { model: 'deepseek-v4.1-flash', messages: [{ role: 'user', content: 'x' }] };
    const a = await req(port2b, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    const c = await req(port2b, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    check('hard budget: first call passes', a.status === 200, `status=${a.status}`);
    check('hard budget: later call gated 429', c.status === 429 && c.json.error.type === 'token_budget_exceeded' &&
      Number(c.headers['retry-after']) >= 1, `status=${c.status} retry=${c.headers['retry-after']}`);
  } finally { b2b.kill('SIGTERM'); }

  // ── hard cost budget: real USD cap, 429 cost_budget_exceeded ──
  const port2c = await freePort();
  const b2c = startBridge(Object.assign({}, env, {
    BRIDGE_PORT: String(port2c),
    BRIDGE_TOKEN_BUDGET: '100000000',
    BRIDGE_COST_BUDGET_USD: '0.0004', // upstream cost per call is 0.00042 → 2nd call must be gated
    BRIDGE_BUDGET_MODE: 'hard',
    BRIDGE_STATE_FILE: path.join(tmp, 'usage2c.json'),
  }));
  try {
    await waitHealth(port2c);
    const body = { model: 'deepseek-v4.1-flash', messages: [{ role: 'user', content: 'x' }] };
    const a = await req(port2c, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    const c = await req(port2c, 'POST', '/v1/chat/completions', { token: 'client-token-abc', body });
    check('hard cost budget: first call passes', a.status === 200, `status=${a.status}`);
    check('hard cost budget: later call gated 429 cost_budget_exceeded',
      c.status === 429 && c.json.error.type === 'cost_budget_exceeded', `status=${c.status} ${c.text.slice(0, 120)}`);
    const u2c = await req(port2c, 'GET', '/usage', { token: 'client-token-abc' });
    check('cost usage reported with limit', u2c.json.cost_usd > 0 && u2c.json.cost_limit_usd === 0.0004,
      JSON.stringify(u2c.json));
  } finally { b2c.kill('SIGTERM'); }

  // ── missing-secrets mode: boots, /health says why, gated calls fail closed ──
  const port3 = await freePort();
  const bare = startBridge({
    BRIDGE_PORT: String(port3), BRIDGE_HOST: '127.0.0.1',
    OPENCRABS_API_KEY: '', BRIDGE_CLIENT_TOKENS: '',
    BRIDGE_STATE_FILE: path.join(tmp, 'usage3.json'),
  });
  try {
    const h3 = await waitHealth(port3);
    check('boots without secrets (health 200, ok=false)', h3.ok === false && h3.ready === false &&
      h3.missing.length === 2, JSON.stringify(h3.missing));
    const c3 = await req(port3, 'POST', '/v1/chat/completions', {
      token: 'anything', body: { model: 'deepseek-v4.1-flash', messages: [{ role: 'user', content: 'x' }] },
    });
    check('no client tokens -> 401 fail closed', c3.status === 401, `status=${c3.status}`);
  } finally { bare.kill('SIGTERM'); up.srv.close(); fs.rmSync(tmp, { recursive: true, force: true }); }

  const failed = results.filter((x) => !x.ok);
  console.log(`\n${results.length - failed.length}/${results.length} PASS`);
  process.exit(failed.length ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(1); });
