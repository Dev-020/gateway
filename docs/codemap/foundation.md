---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: foundation

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). Shared base: configuration load and validation, secrets, key sources, and directory rules.

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/config.rs` | foundation | Config types, load, validation, `init`, default paths | 1,618 | tested by 34 | ★ 26/5, ⟳ Y5, ? |
| `src/secret.rs` | foundation | `Secret` (redacted on print) and `SecretVault` | 180 | tested by 17 + inline | ★ 13/0, ? |
| `src/keys.rs` | foundation | Resolves `!command`, `env:` and `dotenv:` key sources | 365 | tested by 3 + inline |  |
| `src/workspace.rs` | foundation | Path canonicalisation and containment rules | 300 | tested by 5 + inline | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| config.rs | adapters/mod.rs | imports | 1 | `src/config.rs:17` | CONFIRMED | ⟳ Y5 |
| config.rs | keys.rs | calls, imports | 2 | `src/config.rs:228` | CONFIRMED |  |
| config.rs | policy.rs | calls, imports | 2 | `src/config.rs:656` | CONFIRMED |  |
| config.rs | secret.rs | calls, imports | 2 | `src/config.rs:649` | CONFIRMED |  |
| config.rs | workspace.rs | calls, imports | 2 | `src/config.rs:1116` | CONFIRMED |  |
| keys.rs | process.rs | calls, imports | 2 | `src/keys.rs:233` | CONFIRMED |  |
| keys.rs | secret.rs | calls, imports | 2 | `src/keys.rs:153` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| config.rs | adapters/agy_acp.rs, adapters/claude.rs, adapters/pi.rs, api/auth.rs, api/mod.rs, api/models.rs, config_edit/agents.rs, config_edit/chains.rs, config_edit/mod.rs, config_edit/subscriptions.rs, config_edit/upstreams.rs, conversations.rs, dashboard/access.rs, dashboard/mod.rs, keying.rs, lib.rs, main.rs, passthrough.rs, profiles.rs, subscriptions/anthropic/mod.rs, subscriptions/anthropic/translate.rs, subscriptions/antigravity/mod.rs, subscriptions/antigravity/translate.rs, subscriptions/mod.rs, supervisor/mod.rs, traffic/mod.rs |
| keys.rs | adapters/pi.rs, api/mod.rs, config_edit/mod.rs, dashboard/api.rs, main.rs, passthrough.rs |
| secret.rs | api/mod.rs, conversations.rs, dashboard/access.rs, dashboard/mod.rs, passthrough.rs, subscriptions/anthropic/mod.rs, subscriptions/antigravity/mod.rs, subscriptions/mod.rs, subscriptions/oauth.rs, traffic/capture.rs, traffic/http.rs |
| workspace.rs | conversations.rs, policy.rs, profiles.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| config.rs | X1 `gateway.toml` (`%APPDATA%/gateway/` by default) | reads | `src/config.rs:1450` |
| config.rs | X9 agent profile folders (`<data>/engines/<agent>` or `profile_dir`) | configures | `src/config.rs:318` |
| keys.rs | X13 user-configured key commands (`!<command>`) | calls | `src/keys.rs:235` |
| config.rs | X20 `LOCALAPPDATA`, `APPDATA`, `USERPROFILE`, `HOME` (default paths) | reads | `src/config.rs:309` |
| keys.rs | X22 key sources `env:<NAME>` and `dotenv:<path>#<NAME>` | reads | `src/keys.rs:222` |
