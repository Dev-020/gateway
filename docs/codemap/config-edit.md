---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: config-edit

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). In-place editing of `gateway.toml` behind the `profile`, `agent`, `upstream`, `chain` and `sub` commands.

## L2 Modules

| Unit | Parent | Purpose | Marks |
|---|---|---|---|
| `src/config_edit/` | config-edit | Shared TOML editing core and one editor per table |  |

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/profiles.rs` | config-edit | Edits `[profiles.*]` tables | 854 | — + inline | ? |
| `src/config_edit/mod.rs` | src/config_edit/ | Validated, atomic, comment-preserving edit of `gateway.toml` | 615 | — + inline | ? |
| `src/config_edit/agents.rs` | src/config_edit/ | Edits `[agents.*]` | 345 | — + inline | ? |
| `src/config_edit/chains.rs` | src/config_edit/ | Edits `[chains.*]` | 367 | — + inline | ? |
| `src/config_edit/subscriptions.rs` | src/config_edit/ | Edits `[subscriptions.*]` | 142 | — + inline | ? |
| `src/config_edit/upstreams.rs` | src/config_edit/ | Edits `[models.*]` | 243 | — + inline | ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| config_edit/agents.rs | config.rs | calls, imports | 2 | `src/config_edit/agents.rs:68` | CONFIRMED |  |
| config_edit/agents.rs | config_edit/mod.rs | calls, imports | 2 | `src/config_edit/agents.rs:74` | CONFIRMED |  |
| config_edit/chains.rs | config.rs | calls, imports | 2 | `src/config_edit/chains.rs:52` | CONFIRMED |  |
| config_edit/chains.rs | config_edit/mod.rs | calls, imports | 2 | `src/config_edit/chains.rs:66` | CONFIRMED |  |
| config_edit/mod.rs | config.rs | calls, imports | 2 | `src/config_edit/mod.rs:64` | CONFIRMED |  |
| config_edit/mod.rs | keys.rs | calls, imports | 2 | `src/config_edit/mod.rs:204` | CONFIRMED |  |
| config_edit/subscriptions.rs | config.rs | calls, imports | 2 | `src/config_edit/subscriptions.rs:23` | CONFIRMED |  |
| config_edit/subscriptions.rs | config_edit/mod.rs | calls, imports | 2 | `src/config_edit/subscriptions.rs:20` | CONFIRMED |  |
| config_edit/subscriptions.rs | config_edit/upstreams.rs | calls, imports | 2 | `src/config_edit/subscriptions.rs:72` | CONFIRMED |  |
| config_edit/upstreams.rs | config.rs | calls, imports | 2 | `src/config_edit/upstreams.rs:78` | CONFIRMED |  |
| config_edit/upstreams.rs | config_edit/mod.rs | calls, imports | 2 | `src/config_edit/upstreams.rs:85` | CONFIRMED |  |
| profiles.rs | config.rs | calls, imports | 2 | `src/profiles.rs:253` | CONFIRMED |  |
| profiles.rs | config_edit/mod.rs | calls, imports | 2 | `src/profiles.rs:219` | CONFIRMED |  |
| profiles.rs | policy.rs | imports | 1 | `src/profiles.rs:18` | CONFIRMED |  |
| profiles.rs | workspace.rs | calls, imports | 2 | `src/profiles.rs:384` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| config_edit/agents.rs | main.rs |
| config_edit/chains.rs | main.rs |
| config_edit/mod.rs | main.rs |
| config_edit/subscriptions.rs | main.rs |
| config_edit/upstreams.rs | main.rs |
| profiles.rs | main.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| config_edit/mod.rs | X1 `gateway.toml` (`%APPDATA%/gateway/` by default) | writes | `src/config_edit/mod.rs:489` |
