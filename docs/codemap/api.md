---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: api

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). HTTP surface: routes, bearer authentication, request validation and dispatch, model list, and the OpenAI wire types, errors and SSE framing.

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/api/mod.rs` | api | `AppState`, adapter registration and router construction (production and test constructors) | 388 | tested by 15 | ★ 6/19, ⟳ Y3 |
| `src/api/auth.rs` | api | Bearer-token middleware, constant-time match of every profile | 103 | tested by 1 | ⟳ Y3, ? |
| `src/api/chat.rs` | api | `POST /v1/chat/completions`: dispatch to chain, passthrough, subscription, else an agent turn | 588 | — | ★ 2/13, ⟳ Y3 |
| `src/api/models.rs` | api | `GET /v1/models`: gateway model ids, aliases, upstream and subscription ids | 170 | — | ⟳ Y3, ? |
| `src/api/errors.rs` | api | OpenAI-compatible error responses | 182 | — | ? |
| `src/api/sse.rs` | api | SSE formatting and frame decoding, stream size limits, token estimate helpers | 603 | tested by 4 + inline | ? |
| `src/api/types.rs` | api | OpenAI wire types for requests, responses and chunks | 223 | tested by 1 | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| api/auth.rs | api/errors.rs | calls, imports | 2 | `src/api/auth.rs:99` | CONFIRMED |  |
| api/auth.rs | api/mod.rs | imports | 1 | `src/api/auth.rs:79` | CONFIRMED | ⟳ Y3 |
| api/auth.rs | config.rs | imports | 1 | `src/api/auth.rs:18` | CONFIRMED |  |
| api/chat.rs | adapters/mod.rs | imports | 1 | `src/api/chat.rs:24` | CONFIRMED |  |
| api/chat.rs | api/auth.rs | imports | 1 | `src/api/chat.rs:26` | CONFIRMED | ⟳ Y3 |
| api/chat.rs | api/errors.rs | calls, imports | 2 | `src/api/chat.rs:73` | CONFIRMED |  |
| api/chat.rs | api/mod.rs | imports | 1 | `src/api/chat.rs:25` | CONFIRMED | ⟳ Y3 |
| api/chat.rs | api/types.rs | imports | 1 | `src/api/chat.rs:28` | CONFIRMED |  |
| api/chat.rs | conversations.rs | calls, imports | 2 | `src/api/chat.rs:380` | CONFIRMED |  |
| api/chat.rs | dashboard/live.rs | calls, imports | 2 | `src/api/chat.rs:188` | CONFIRMED |  |
| api/chat.rs | keying.rs | calls, imports | 2 | `src/api/chat.rs:343` | CONFIRMED |  |
| api/chat.rs | passthrough.rs | calls, imports | 2 | `src/api/chat.rs:438` | CONFIRMED |  |
| api/chat.rs | policy.rs | calls, imports | 2 | `src/api/chat.rs:318` | CONFIRMED |  |
| api/chat.rs | subscriptions/mod.rs | calls | 1 | `src/api/chat.rs:293` | CONFIRMED |  |
| api/chat.rs | traffic/capture.rs | calls, imports | 2 | `src/api/chat.rs:194` | CONFIRMED | ⟳ Y3 |
| api/chat.rs | traffic/http.rs | calls, imports | 2 | `src/api/chat.rs:262` | CONFIRMED |  |
| api/mod.rs | adapters/agy_acp.rs | calls, configures, imports | 3 | `src/api/mod.rs:99` | CONFIRMED |  |
| api/mod.rs | adapters/claude.rs | calls, configures, imports | 3 | `src/api/mod.rs:110` | CONFIRMED |  |
| api/mod.rs | adapters/fake.rs | calls, configures, imports | 3 | `src/api/mod.rs:86` | CONFIRMED |  |
| api/mod.rs | adapters/mod.rs | imports | 1 | `src/api/mod.rs:23` | CONFIRMED |  |
| api/mod.rs | adapters/pi.rs | calls, configures, imports | 3 | `src/api/mod.rs:89` | CONFIRMED |  |
| api/mod.rs | api/auth.rs | configures, imports | 2 | `src/api/mod.rs:374` | CONFIRMED | ⟳ Y3 |
| api/mod.rs | api/chat.rs | configures, imports | 2 | `src/api/mod.rs:368` | CONFIRMED | ⟳ Y3 |
| api/mod.rs | api/errors.rs | calls, imports | 2 | `src/api/mod.rs:56` | CONFIRMED |  |
| api/mod.rs | api/models.rs | configures, imports | 2 | `src/api/mod.rs:366` | CONFIRMED | ⟳ Y3 |
| api/mod.rs | config.rs | imports | 1 | `src/api/mod.rs:25` | CONFIRMED |  |
| api/mod.rs | conversations.rs | calls, imports | 2 | `src/api/mod.rs:115` | CONFIRMED |  |
| api/mod.rs | dashboard/api.rs | calls, imports | 2 | `src/api/mod.rs:381` | CONFIRMED | ⟳ Y3 |
| api/mod.rs | dashboard/mod.rs | calls, imports | 2 | `src/api/mod.rs:350` | CONFIRMED | ⟳ Y3 |
| api/mod.rs | keys.rs | calls, imports | 2 | `src/api/mod.rs:83` | CONFIRMED |  |
| api/mod.rs | passthrough.rs | calls, imports | 2 | `src/api/mod.rs:125` | CONFIRMED |  |
| api/mod.rs | secret.rs | calls, imports | 2 | `src/api/mod.rs:286` | CONFIRMED |  |
| api/mod.rs | subscriptions/mod.rs | calls, imports | 2 | `src/api/mod.rs:116` | CONFIRMED |  |
| api/mod.rs | supervisor/mod.rs | calls, imports | 2 | `src/api/mod.rs:114` | CONFIRMED |  |
| api/mod.rs | traffic/mod.rs | calls, imports | 2 | `src/api/mod.rs:341` | CONFIRMED |  |
| api/models.rs | api/auth.rs | imports | 1 | `src/api/models.rs:20` | CONFIRMED | ⟳ Y3 |
| api/models.rs | api/mod.rs | imports | 1 | `src/api/models.rs:19` | CONFIRMED | ⟳ Y3 |
| api/models.rs | api/types.rs | imports | 1 | `src/api/models.rs:21` | CONFIRMED |  |
| api/models.rs | config.rs | imports | 1 | `src/api/models.rs:147` | CONFIRMED |  |
| api/models.rs | passthrough.rs | calls | 1 | `src/api/models.rs:83` | CONFIRMED |  |
| api/models.rs | subscriptions/mod.rs | calls | 1 | `src/api/models.rs:112` | CONFIRMED |  |
| api/sse.rs | api/types.rs | calls, imports | 2 | `src/api/sse.rs:332` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| api/auth.rs | traffic/capture.rs |
| api/chat.rs | main.rs |
| api/errors.rs | conversations.rs, passthrough.rs, subscriptions/anthropic/mod.rs, subscriptions/antigravity/mod.rs, subscriptions/mod.rs |
| api/mod.rs | dashboard/access.rs, dashboard/api.rs, lib.rs |
| api/sse.rs | adapters/mod.rs, conversations.rs, subscriptions/anthropic/mod.rs, subscriptions/anthropic/translate.rs, subscriptions/antigravity/mod.rs, subscriptions/antigravity/translate.rs, toolcall.rs, traffic/assemble.rs |
| api/types.rs | conversations.rs, main.rs, subscriptions/anthropic/translate.rs, subscriptions/antigravity/translate.rs |
