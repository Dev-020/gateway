---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: upstreams

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). The raw-model passthrough tier: `[models.*]` upstreams and `[chains.*]` fallback chains.

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/passthrough.rs` | upstreams | Raw-byte relay to an upstream, key rotation, fallback chains and cooldowns, upstream model lists; also adds `allows_model`/`allows_subscription` to `ProfileConfig` | 1,190 | tested by 5 + inline | ⟳ Y4 |
| `src/tool_ids.rs` | upstreams | Shortens or rewrites tool-call ids sent to a provider | 70 | tested by 1 + inline | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| passthrough.rs | api/errors.rs | calls, imports | 2 | `src/passthrough.rs:401` | CONFIRMED |  |
| passthrough.rs | config.rs | calls, imports | 2 | `src/passthrough.rs:283` | CONFIRMED |  |
| passthrough.rs | keys.rs | calls, imports | 2 | `src/passthrough.rs:515` | CONFIRMED |  |
| passthrough.rs | secret.rs | imports | 1 | `src/passthrough.rs:30` | CONFIRMED |  |
| passthrough.rs | subscriptions/mod.rs | calls, imports | 2 | `src/passthrough.rs:770` | CONFIRMED | ⟳ Y4 |
| passthrough.rs | tool_ids.rs | calls, imports | 2 | `src/passthrough.rs:239` | CONFIRMED |  |
| passthrough.rs | traffic/http.rs | calls, imports | 2 | `src/passthrough.rs:421` | CONFIRMED | ⟳ Y4 |
| passthrough.rs | traffic/mod.rs | imports | 1 | `src/passthrough.rs:33` | CONFIRMED | ⟳ Y4 |
| tool_ids.rs | keying.rs | calls, imports | 2 | `src/tool_ids.rs:26` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| passthrough.rs | api/chat.rs, api/mod.rs, api/models.rs, dashboard/api.rs, subscriptions/anthropic/mod.rs, subscriptions/antigravity/mod.rs |
| tool_ids.rs | subscriptions/anthropic/translate.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| passthrough.rs | X19 configured OpenAI-compatible upstreams (`/chat/completions`, `/models`) | sends | `src/passthrough.rs:843` |
