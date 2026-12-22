---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: records

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). What the gateway writes down: client and upstream traffic with redaction, the outcome log and the serve log.

## L2 Modules

| Unit | Parent | Purpose | Marks |
|---|---|---|---|
| `src/traffic/` | records | Traffic capture, redaction, assembly, storage and retention | ★ 2/0 |

```mermaid
flowchart TD
  src_subscriptions_anthropic_["src/subscriptions/anthropic/"] -->|calls, imports| src_traffic_["src/traffic/"]
  src_subscriptions_antigravity_["src/subscriptions/antigravity/"] -->|calls, imports| src_traffic_["src/traffic/"]
```

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| `src/subscriptions/anthropic/` | `src/traffic/` | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:475` | CONFIRMED |  |
| `src/subscriptions/antigravity/` | `src/traffic/` | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:733` | CONFIRMED |  |

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/traffic/mod.rs` | src/traffic/ | `TrafficLog`: bounded channel, writer task, restricted folder, retention | 838 | tested by 2 + inline | ⟳ Y4, ? |
| `src/traffic/capture.rs` | src/traffic/ | Captures the client request and reply around the chat handler | 562 | — | ⟳ Y3, ? |
| `src/traffic/http.rs` | src/traffic/ | Captures each upstream HTTP attempt | 566 | tested by 1 | ⟳ Y4, ? |
| `src/traffic/assemble.rs` | src/traffic/ | Assembles SSE streams into a reply and caps record size | 972 | — + inline | ⟳ Y4, ? |
| `src/traffic/redact.rs` | src/traffic/ | Redacts secrets and replaces base64 media | 1,080 | — + inline | ? |
| `src/outcome.rs` | records | Outcome log: one JSON line per finished turn, no content | 530 | tested by 2 + inline | ? |
| `src/serve_log.rs` | records | `serve` log: `tracing` events to rolling daily files | 530 | tested by 2 + inline | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| serve_log.rs | outcome.rs | calls, imports | 2 | `src/serve_log.rs:493` | CONFIRMED |  |
| traffic/assemble.rs | api/sse.rs | calls, imports | 2 | `src/traffic/assemble.rs:76` | CONFIRMED |  |
| traffic/assemble.rs | keying.rs | calls, imports | 2 | `src/traffic/assemble.rs:457` | CONFIRMED |  |
| traffic/assemble.rs | traffic/mod.rs | imports | 1 | `src/traffic/assemble.rs:13` | CONFIRMED | ⟳ Y4 |
| traffic/assemble.rs | traffic/redact.rs | calls, imports | 2 | `src/traffic/assemble.rs:160` | CONFIRMED |  |
| traffic/capture.rs | api/auth.rs | imports | 1 | `src/traffic/capture.rs:20` | CONFIRMED | ⟳ Y3 |
| traffic/capture.rs | keying.rs | calls, imports | 2 | `src/traffic/capture.rs:82` | CONFIRMED |  |
| traffic/capture.rs | secret.rs | imports | 1 | `src/traffic/capture.rs:22` | CONFIRMED |  |
| traffic/capture.rs | traffic/assemble.rs | calls, imports | 2 | `src/traffic/capture.rs:496` | CONFIRMED |  |
| traffic/capture.rs | traffic/mod.rs | calls, imports | 2 | `src/traffic/capture.rs:105` | CONFIRMED |  |
| traffic/capture.rs | traffic/redact.rs | calls, imports | 2 | `src/traffic/capture.rs:93` | CONFIRMED |  |
| traffic/http.rs | dashboard/live.rs | imports | 1 | `src/traffic/http.rs:17` | CONFIRMED |  |
| traffic/http.rs | secret.rs | calls, imports | 2 | `src/traffic/http.rs:72` | CONFIRMED |  |
| traffic/http.rs | traffic/assemble.rs | calls, imports | 2 | `src/traffic/http.rs:280` | CONFIRMED | ⟳ Y4 |
| traffic/http.rs | traffic/mod.rs | calls, imports | 2 | `src/traffic/http.rs:71` | CONFIRMED | ⟳ Y4 |
| traffic/http.rs | traffic/redact.rs | calls, imports | 2 | `src/traffic/http.rs:108` | CONFIRMED |  |
| traffic/mod.rs | config.rs | imports | 1 | `src/traffic/mod.rs:28` | CONFIRMED |  |
| traffic/mod.rs | outcome.rs | calls, imports | 2 | `src/traffic/mod.rs:277` | CONFIRMED |  |
| traffic/mod.rs | serve_log.rs | calls, imports | 2 | `src/traffic/mod.rs:796` | CONFIRMED |  |
| traffic/mod.rs | subscriptions/oauth.rs | calls, imports | 2 | `src/traffic/mod.rs:656` | CONFIRMED | ⟳ Y4 |
| traffic/mod.rs | traffic/assemble.rs | calls, imports | 2 | `src/traffic/mod.rs:316` | CONFIRMED | ⟳ Y4 |
| traffic/redact.rs | keying.rs | calls, imports | 2 | `src/traffic/redact.rs:179` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| outcome.rs | conversations.rs, dashboard/live.rs, dashboard/mod.rs, subscriptions/mod.rs |
| serve_log.rs | dashboard/api.rs, main.rs |
| traffic/capture.rs | api/chat.rs |
| traffic/http.rs | api/chat.rs, passthrough.rs, subscriptions/anthropic/mod.rs, subscriptions/antigravity/mod.rs, subscriptions/mod.rs |
| traffic/mod.rs | api/mod.rs, conversations.rs, dashboard/api.rs, dashboard/index.rs, main.rs, passthrough.rs |
| traffic/redact.rs | conversations.rs, dashboard/api.rs, dashboard/live.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| outcome.rs | X4 `<data>/logs/outcomes-YYYY-MM-DD.jsonl` | writes | `src/outcome.rs:347` |
| serve_log.rs | X5 `<data>/logs/gateway-YYYY-MM-DD.log` | writes | `src/serve_log.rs:331` |
| traffic/mod.rs | X6 `<data>/traffic/YYYY-MM-DD.jsonl` | writes | `src/traffic/mod.rs:438` |
