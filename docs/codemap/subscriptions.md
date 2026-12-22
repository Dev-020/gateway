---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: subscriptions

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). The raw-model subscription tier (`[subscriptions.*]`): OAuth login and token store, usage, and wire translation for Anthropic and Antigravity.

## L2 Modules

| Unit | Parent | Purpose | Marks |
|---|---|---|---|
| `src/subscriptions/anthropic/` | subscriptions | Anthropic subscription client and wire translation | ★ 0/1 |
| `src/subscriptions/antigravity/` | subscriptions | Antigravity (Cloud Code Assist) subscription client and wire translation | ★ 0/1 |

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
| `src/subscriptions/mod.rs` | subscriptions | `SubscriptionProvider` trait, registry, usage report formatting | 499 | tested by 9 | ★ 9/8, ⟳ Y4 |
| `src/subscriptions/oauth.rs` | subscriptions | Token store with cross-process lock and refresh, folder ACL helpers, browser opener | 1,548 | tested by 9 | ⟳ Y4, ? |
| `src/subscriptions/anthropic/mod.rs` | src/subscriptions/anthropic/ | Anthropic login, usage, model cache and `/v1/messages` client | 1,243 | tested by 7 | ⟳ Y4, ? |
| `src/subscriptions/anthropic/translate.rs` | src/subscriptions/anthropic/ | Pure OpenAI <-> Anthropic Messages translation | 1,577 | tested by 1 | ? |
| `src/subscriptions/antigravity/mod.rs` | src/subscriptions/antigravity/ | Antigravity login, project discovery, usage, catalog and request client | 2,254 | tested by 4 | ⟳ Y4, ? |
| `src/subscriptions/antigravity/translate.rs` | src/subscriptions/antigravity/ | Pure OpenAI <-> Gemini-format translation | 1,832 | tested by 1 | ⟳ Y4, ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| subscriptions/anthropic/mod.rs | api/errors.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:1016` | CONFIRMED |  |
| subscriptions/anthropic/mod.rs | api/sse.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:764` | CONFIRMED |  |
| subscriptions/anthropic/mod.rs | config.rs | imports | 1 | `src/subscriptions/anthropic/mod.rs:34` | CONFIRMED |  |
| subscriptions/anthropic/mod.rs | passthrough.rs | imports | 1 | `src/subscriptions/anthropic/mod.rs:35` | CONFIRMED | ⟳ Y4 |
| subscriptions/anthropic/mod.rs | secret.rs | imports | 1 | `src/subscriptions/anthropic/mod.rs:36` | CONFIRMED |  |
| subscriptions/anthropic/mod.rs | subscriptions/anthropic/translate.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:391` | CONFIRMED |  |
| subscriptions/anthropic/mod.rs | subscriptions/mod.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:292` | CONFIRMED | ⟳ Y4 |
| subscriptions/anthropic/mod.rs | subscriptions/oauth.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:132` | CONFIRMED | ⟳ Y4 |
| subscriptions/anthropic/mod.rs | traffic/http.rs | calls, imports | 2 | `src/subscriptions/anthropic/mod.rs:475` | CONFIRMED | ⟳ Y4 |
| subscriptions/anthropic/translate.rs | api/sse.rs | calls, imports | 2 | `src/subscriptions/anthropic/translate.rs:1160` | CONFIRMED |  |
| subscriptions/anthropic/translate.rs | api/types.rs | calls, imports | 2 | `src/subscriptions/anthropic/translate.rs:1457` | CONFIRMED |  |
| subscriptions/anthropic/translate.rs | config.rs | imports | 1 | `src/subscriptions/anthropic/translate.rs:18` | CONFIRMED |  |
| subscriptions/anthropic/translate.rs | tool_ids.rs | calls, imports | 2 | `src/subscriptions/anthropic/translate.rs:590` | CONFIRMED |  |
| subscriptions/antigravity/mod.rs | api/errors.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:1918` | CONFIRMED |  |
| subscriptions/antigravity/mod.rs | api/sse.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:1710` | CONFIRMED |  |
| subscriptions/antigravity/mod.rs | config.rs | imports | 1 | `src/subscriptions/antigravity/mod.rs:34` | CONFIRMED |  |
| subscriptions/antigravity/mod.rs | passthrough.rs | imports | 1 | `src/subscriptions/antigravity/mod.rs:35` | CONFIRMED | ⟳ Y4 |
| subscriptions/antigravity/mod.rs | secret.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:310` | CONFIRMED |  |
| subscriptions/antigravity/mod.rs | subscriptions/antigravity/translate.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:1074` | CONFIRMED | ⟳ Y4 |
| subscriptions/antigravity/mod.rs | subscriptions/mod.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:1276` | CONFIRMED | ⟳ Y4 |
| subscriptions/antigravity/mod.rs | subscriptions/oauth.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:232` | CONFIRMED | ⟳ Y4 |
| subscriptions/antigravity/mod.rs | traffic/http.rs | calls, imports | 2 | `src/subscriptions/antigravity/mod.rs:733` | CONFIRMED | ⟳ Y4 |
| subscriptions/antigravity/translate.rs | api/sse.rs | calls, imports | 2 | `src/subscriptions/antigravity/translate.rs:1495` | CONFIRMED |  |
| subscriptions/antigravity/translate.rs | api/types.rs | calls, imports | 2 | `src/subscriptions/antigravity/translate.rs:1583` | CONFIRMED |  |
| subscriptions/antigravity/translate.rs | config.rs | imports | 1 | `src/subscriptions/antigravity/translate.rs:19` | CONFIRMED |  |
| subscriptions/antigravity/translate.rs | subscriptions/antigravity/mod.rs | imports | 1 | `src/subscriptions/antigravity/translate.rs:21` | CONFIRMED | ⟳ Y4 |
| subscriptions/mod.rs | api/errors.rs | calls, imports | 2 | `src/subscriptions/mod.rs:293` | CONFIRMED |  |
| subscriptions/mod.rs | config.rs | imports | 1 | `src/subscriptions/mod.rs:19` | CONFIRMED |  |
| subscriptions/mod.rs | outcome.rs | calls, imports | 2 | `src/subscriptions/mod.rs:405` | CONFIRMED |  |
| subscriptions/mod.rs | secret.rs | imports | 1 | `src/subscriptions/mod.rs:20` | CONFIRMED |  |
| subscriptions/mod.rs | subscriptions/anthropic/mod.rs | calls, imports | 2 | `src/subscriptions/mod.rs:199` | CONFIRMED | ⟳ Y4 |
| subscriptions/mod.rs | subscriptions/antigravity/mod.rs | calls, imports | 2 | `src/subscriptions/mod.rs:209` | CONFIRMED | ⟳ Y4 |
| subscriptions/mod.rs | subscriptions/oauth.rs | imports | 1 | `src/subscriptions/mod.rs:340` | CONFIRMED | ⟳ Y4 |
| subscriptions/mod.rs | traffic/http.rs | calls, imports | 2 | `src/subscriptions/mod.rs:277` | CONFIRMED | ⟳ Y4 |
| subscriptions/oauth.rs | secret.rs | calls, imports | 2 | `src/subscriptions/oauth.rs:701` | CONFIRMED |  |
| subscriptions/oauth.rs | subscriptions/mod.rs | imports | 1 | `src/subscriptions/oauth.rs:22` | CONFIRMED | ⟳ Y4 |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| subscriptions/anthropic/mod.rs | main.rs |
| subscriptions/antigravity/mod.rs | main.rs |
| subscriptions/mod.rs | api/chat.rs, api/mod.rs, api/models.rs, dashboard/api.rs, main.rs, passthrough.rs |
| subscriptions/oauth.rs | dashboard/api.rs, dashboard/mod.rs, main.rs, router.rs, traffic/mod.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| subscriptions/oauth.rs | X8 `<data>/subscriptions/<name>.json`, `.lock`, `.usage.json` (OAuth tokens and usage cache) | writes | `src/subscriptions/oauth.rs:317` |
| subscriptions/oauth.rs | X14 Windows `whoami.exe` and `icacls.exe` (folder ACLs) | calls | `src/subscriptions/oauth.rs:176` |
| subscriptions/oauth.rs | X15 browser opener (`rundll32.exe`, `open`, `xdg-open`) | calls | `src/subscriptions/oauth.rs:1081` |
| subscriptions/anthropic/mod.rs | X17 Anthropic OAuth, usage, models and messages endpoints | sends | `src/subscriptions/anthropic/mod.rs:43` |
| subscriptions/antigravity/mod.rs | X18 Google OAuth and Cloud Code Assist endpoints | sends | `src/subscriptions/antigravity/mod.rs:43` |
