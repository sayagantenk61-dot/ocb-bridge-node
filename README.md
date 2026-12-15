# ocb-bridge-node

Token-gated Node.js gateway between an [OI]-compatible client (ARTEX) and the
OpenCrabs inference API (`https://inference.opencrabs.com`).

```
client ──Bearer <BRIDGE_CLIENT_TOKENS>──▶ ocb-bridge ──Bearer <OPENCRABS_API_KEY>──▶ inference.opencrabs.com
```

Zero dependencies — `node:http` / `node:https` / `node:fs` / `node:crypto` only.
Designed to run in a 1 GB container: streaming pipes, capped request body,
`--max-old-space-size=128`, typical RSS ~50 MB.

## Features

| Feature | Behaviour |
|---|---|
| **tokengate** | every `/v1/*` and `/usage` call needs `Authorization: Bearer <BRIDGE_CLIENT_TOKENS>`. Missing/wrong → `401` + `WWW-Authenticate`. Fails closed when no token is configured. Constant-time compare. A missing secret never kills the process: `/health` answers `200` with `ok:false` + `missing:[…]`, gated calls stay `401`, chat is `503 configuration_error`. |
| **token budget** | rolling-window spend cap measured on **weighted** tokens (`BRIDGE_TOKEN_BUDGET` per `BRIDGE_BUDGET_WINDOW_MS`). Weighted = fresh prompt + completion + cache_write×1.25 + cache_read×0.1, so a cache-heavy agent loop is not billed like fresh tokens; the provider's raw `total_tokens` is kept as `raw_used`. `BRIDGE_BUDGET_MODE=soft` (default) keeps serving past the cap and flags the response; `hard` answers `429 token_budget_exceeded` + `Retry-After`. State persisted to `BRIDGE_STATE_FILE`. |
| **rate limit** | optional `BRIDGE_RPM` requests/minute → `429 rate_limited`. |
| **concurrency** | upstream slot semaphore (`BRIDGE_MAX_CONCURRENCY`) with bounded wait queue (`BRIDGE_QUEUE_MAX`) → `429 bridge_busy`. |
| **retry** | `429`/`5xx`/transport errors retried `BRIDGE_MAX_RETRIES` times with exponential backoff, honouring `Retry-After` (clamped 0.5–30 s). Upstream `429` gets `BRIDGE_RETRIES_429` extra attempts (wait hint from the header *or* the JSON body: `error.retry_after_s` / `quota.reset_in_s`), each wait capped by `BRIDGE_RETRY_WAIT_CAP_MS` so a short quota window is ridden out instead of failing the task. Retries happen before the response starts; a started stream is never replayed. |
| **model pin** | requests for any other model are rewritten to `BRIDGE_MODEL` (`BRIDGE_FORCE_MODEL=0` disables). |
| **streaming** | SSE passthrough with backpressure, usage parsed from the stream. |

## Endpoints

| Method | Path | Auth | Notes |
|---|---|---|---|
| GET | `/health` | no | `ok`/`ready` + `missing` config keys, model, rss_mb, inflight, budget snapshot |
| GET | `/v1/models` | yes | local list (no upstream call) |
| GET | `/v1/models/:id` | yes | 404 unless `id == BRIDGE_MODEL` |
| POST | `/v1/chat/completions` | yes | stream + non-stream |
| GET | `/usage` | yes | budget snapshot + counters |
| * | `/api/v1/*` | yes | alias of `/v1/*` |

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `BRIDGE_PORT` | `PORT` or `8080` | listen port |
| `BRIDGE_HOST` | `::` | bind host (dual-stack: IPv6 private network + IPv4 localhost) |
| `BRIDGE_UPSTREAM` | `https://inference.opencrabs.com` | upstream base URL |
| `OPENCRABS_API_KEY` | — (required) | upstream bearer token |
| `OPENCRABS_CLIENT_VERSION` | `0.3.82` | `User-Agent: OpenCrabs/<version>` |
| `BRIDGE_MODEL` | `deepseek-v4.1-flash` | model id served and forced |
| `BRIDGE_CONTEXT` | `200000` | context length advertised by `/v1/models` |
| `BRIDGE_CLIENT_TOKENS` | — (required) | comma-separated client bearer tokens |
| `BRIDGE_TOKEN_BUDGET` | `20000000` | **weighted** tokens per window |
| `BRIDGE_BUDGET_WINDOW_MS` | `3600000` | rolling window length |
| `BRIDGE_BUDGET_MODE` | `soft` | `soft` = serve past the cap and flag it (never kills a running task); `hard` = `429 token_budget_exceeded` |
| `BRIDGE_CACHE_READ_WEIGHT` | `0.1` | price multiplier for cache-read tokens in the weighted counter |
| `BRIDGE_CACHE_WRITE_WEIGHT` | `1.25` | price multiplier for cache-write tokens in the weighted counter |
| `BRIDGE_COST_BUDGET_USD` | `0` (off) | real-money cap per window, in USD, from upstream `usage.cost` |
| `BRIDGE_RPM` | `0` (off) | requests per minute cap |
| `BRIDGE_MAX_CONCURRENCY` | `4` | upstream slots |
| `BRIDGE_QUEUE_MAX` | `32` | max queued requests |
| `BRIDGE_MAX_RETRIES` | `3` | retries on 429/5xx |
| `BRIDGE_RETRIES_429` | `5` | extra attempts reserved for upstream `429` |
| `BRIDGE_RETRY_WAIT_CAP_MS` | `120000` | cap for a single upstream-429 wait |
| `BRIDGE_MAX_BODY_BYTES` | `16777216` | request body cap (413 above) |
| `BRIDGE_STATE_FILE` | `""` | budget persistence path |
| `BRIDGE_LOG_FILE` | `""` | optional log file (rotates at `BRIDGE_LOG_MAX_BYTES`) |
| `BRIDGE_REQUEST_TIMEOUT_MS` | `600000` | upstream socket timeout |
| `BRIDGE_FORCE_MODEL` | `1` | `0` keeps the client-supplied model |

## Run

```bash
npm test                                  # 28 self-checks, fake upstream, no network
BRIDGE_PORT=8091 BRIDGE_HOST=127.0.0.1 \
OPENCRABS_API_KEY=... BRIDGE_CLIENT_TOKENS=... node bridge.js
```

## Docker

```bash
docker build -t ocb-bridge-node .
docker run -p 8080:8080 -e OPENCRABS_API_KEY=... -e BRIDGE_CLIENT_TOKENS=... ocb-bridge-node
```

## Wire to ARTEX

Set on the ARTEX service:

```
ARTEX_LLM_BASE_URL=http://ocb-bridge.railway.internal:8080/v1
ARTEX_LLM_MODEL=deepseek-v4.1-flash
ARTEX_LLM_API_KEY=<one of BRIDGE_CLIENT_TOKENS>
```

## Cost accounting (real money, not token guesses)

OpenCrabs reports the actual charge for every call in `usage.cost` (USD):

```json
"usage": { "prompt_tokens": 15813, "completion_tokens": 16,
           "prompt_tokens_details": { "cached_tokens": 15744 },
           "cost": 1.972047e-05 }
```

The bridge records that value verbatim (`cost_usd` in `/usage`,
`x-bridge-cost-usd` on the response) and can cap it with
`BRIDGE_COST_BUDGET_USD`. Measured rates for `deepseek-v4.1-flash`:

| Token class | Rate |
|---|---|
| fresh prompt | ~$0.0103 / 1M |
| cache read | ~$0.0000 / 1M (effectively free) |
| completion | ~$1.25 / 1M |

Cache reads dominate an agent loop (the whole context is re-sent every turn) yet
cost almost nothing — that is exactly why a raw `total_tokens` cap reports
"exhausted" while the wallet barely moved.
