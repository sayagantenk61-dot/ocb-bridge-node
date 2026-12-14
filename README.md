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
| **token budget** | rolling-window spend cap (`BRIDGE_TOKEN_BUDGET` tokens per `BRIDGE_BUDGET_WINDOW_MS`). Usage is read from the upstream `usage.total_tokens` (non-stream) or the final SSE chunk (stream — `stream_options.include_usage` is added automatically). Over budget → `429 token_budget_exceeded` + `Retry-After` seconds until the window frees up. State persisted to `BRIDGE_STATE_FILE`. |
| **rate limit** | optional `BRIDGE_RPM` requests/minute → `429 rate_limited`. |
| **concurrency** | upstream slot semaphore (`BRIDGE_MAX_CONCURRENCY`) with bounded wait queue (`BRIDGE_QUEUE_MAX`) → `429 bridge_busy`. |
| **retry** | `429`/`5xx`/transport errors retried `BRIDGE_MAX_RETRIES` times with exponential backoff, honouring `Retry-After` (clamped 0.5–30 s). Retries happen before the response starts; a started stream is never replayed. |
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
| `BRIDGE_TOKEN_BUDGET` | `1000000` | tokens per window |
| `BRIDGE_BUDGET_WINDOW_MS` | `3600000` | rolling window length |
| `BRIDGE_RPM` | `0` (off) | requests per minute cap |
| `BRIDGE_MAX_CONCURRENCY` | `4` | upstream slots |
| `BRIDGE_QUEUE_MAX` | `32` | max queued requests |
| `BRIDGE_MAX_RETRIES` | `3` | retries on 429/5xx |
| `BRIDGE_MAX_BODY_BYTES` | `16777216` | request body cap (413 above) |
| `BRIDGE_STATE_FILE` | `""` | budget persistence path |
| `BRIDGE_LOG_FILE` | `""` | optional log file (rotates at `BRIDGE_LOG_MAX_BYTES`) |
| `BRIDGE_REQUEST_TIMEOUT_MS` | `600000` | upstream socket timeout |
| `BRIDGE_FORCE_MODEL` | `1` | `0` keeps the client-supplied model |

## Run

```bash
npm test                                  # 16 self-checks, fake upstream, no network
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
