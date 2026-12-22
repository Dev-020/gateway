---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: turns

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). The agent tier's turn engine: conversations and branches, agent routing and cooldowns, history rendering and the client tool-call protocol.

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/conversations.rs` | turns | One actor task per conversation: branches, queueing, cancellation, the turn run with escalation and reply streaming | 3,594 | tested by 7 + inline | ★ 3/21 |
| `src/router.rs` | turns | Pure agent choice, plus `HealthCache` (health and persisted cooldowns) | 1,437 | tested by 3 |  |
| `src/handoff.rs` | turns | Renders history for an agent: delta, full or focused rebuild | 405 | tested by 2 | ? |
| `src/keying.rs` | turns | Conversation keys and branch identity (port of the TypeScript bridge) | 350 | tested by 11 | ⟳ Y5, ? |
| `src/toolcall.rs` | turns | JSON tool-call protocol: prompt, offer, reply parsing and validation | 433 | tested by 3 | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| conversations.rs | adapters/agy_acp.rs | calls | 1 | `src/conversations.rs:2731` | ? INFERRED |  |
| conversations.rs | adapters/claude.rs | calls | 1 | `src/conversations.rs:2731` | ? INFERRED |  |
| conversations.rs | adapters/fake.rs | calls | 1 | `src/conversations.rs:2731` | ? INFERRED |  |
| conversations.rs | adapters/mod.rs | calls, imports | 2 | `src/conversations.rs:2731` | CONFIRMED |  |
| conversations.rs | adapters/pi.rs | calls | 1 | `src/conversations.rs:2731` | ? INFERRED |  |
| conversations.rs | api/errors.rs | calls, imports | 2 | `src/conversations.rs:636` | CONFIRMED |  |
| conversations.rs | api/sse.rs | calls, imports | 2 | `src/conversations.rs:166` | CONFIRMED |  |
| conversations.rs | api/types.rs | calls, imports | 2 | `src/conversations.rs:3265` | CONFIRMED |  |
| conversations.rs | config.rs | imports | 1 | `src/conversations.rs:52` | CONFIRMED |  |
| conversations.rs | dashboard/live.rs | imports | 1 | `src/conversations.rs:53` | CONFIRMED |  |
| conversations.rs | handoff.rs | calls, imports | 2 | `src/conversations.rs:2410` | CONFIRMED |  |
| conversations.rs | keying.rs | calls, imports | 2 | `src/conversations.rs:876` | CONFIRMED |  |
| conversations.rs | outcome.rs | calls, imports | 2 | `src/conversations.rs:393` | CONFIRMED |  |
| conversations.rs | policy.rs | imports | 1 | `src/conversations.rs:57` | CONFIRMED |  |
| conversations.rs | router.rs | calls, imports | 2 | `src/conversations.rs:1061` | CONFIRMED |  |
| conversations.rs | secret.rs | imports | 1 | `src/conversations.rs:62` | CONFIRMED |  |
| conversations.rs | supervisor/mod.rs | calls, imports | 2 | `src/conversations.rs:2434` | CONFIRMED |  |
| conversations.rs | toolcall.rs | calls, imports | 2 | `src/conversations.rs:1036` | CONFIRMED |  |
| conversations.rs | traffic/mod.rs | calls, imports | 2 | `src/conversations.rs:1682` | CONFIRMED |  |
| conversations.rs | traffic/redact.rs | calls, imports | 2 | `src/conversations.rs:1689` | CONFIRMED |  |
| conversations.rs | workspace.rs | calls, imports | 2 | `src/conversations.rs:1328` | CONFIRMED |  |
| handoff.rs | toolcall.rs | calls, imports | 2 | `src/handoff.rs:208` | CONFIRMED |  |
| keying.rs | config.rs | imports | 1 | `src/keying.rs:19` | CONFIRMED | ⟳ Y5 |
| keying.rs | policy.rs | imports | 1 | `src/keying.rs:20` | CONFIRMED |  |
| router.rs | adapters/mod.rs | calls, imports | 2 | `src/router.rs:217` | CONFIRMED |  |
| router.rs | subscriptions/oauth.rs | imports | 1 | `src/router.rs:20` | CONFIRMED |  |
| toolcall.rs | api/sse.rs | imports | 1 | `src/toolcall.rs:14` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| conversations.rs | api/chat.rs, api/mod.rs, dashboard/api.rs |
| keying.rs | adapters/mod.rs, api/chat.rs, supervisor/mod.rs, tool_ids.rs, traffic/assemble.rs, traffic/capture.rs, traffic/redact.rs |
| router.rs | dashboard/api.rs, main.rs |
| toolcall.rs | supervisor/mod.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| conversations.rs | X2 data folder: `gateway.lock` and `work/` private folders | writes | `src/conversations.rs:1344` |
| router.rs | X3 `<data>/agent-cooldowns.json` | writes | `src/router.rs:717` |
