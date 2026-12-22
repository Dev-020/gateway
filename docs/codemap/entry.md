---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: entry

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). The `gateway` executable: CLI parsing and commands, and the server bootstrap (data-folder lock, startup sweep, shutdown).

## L2 Modules

No module units in this subsystem.

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/main.rs` | entry | CLI (`clap`): serve, init, token, profile, agent, upstream, chain, sub, usage, traffic, dashboard, check, ask | 1,637 | — | ★ 0/25 |
| `src/lib.rs` | entry | Crate root: data-folder lock, work-folder sweep, `serve*` functions that bind the router | 226 | tested by 6 |  |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| lib.rs | api/mod.rs | calls, imports | 2 | `src/lib.rs:221` | CONFIRMED |  |
| lib.rs | config.rs | imports | 1 | `src/lib.rs:144` | CONFIRMED |  |
| lib.rs | supervisor/job.rs | calls, imports | 2 | `src/lib.rs:75` | CONFIRMED |  |
| main.rs | adapters/agy_acp.rs | calls, imports | 2 | `src/main.rs:707` | CONFIRMED |  |
| main.rs | adapters/claude.rs | calls, imports | 2 | `src/main.rs:734` | CONFIRMED |  |
| main.rs | adapters/mod.rs | calls, imports | 2 | `src/main.rs:712` | CONFIRMED |  |
| main.rs | adapters/pi.rs | calls, imports | 2 | `src/main.rs:689` | CONFIRMED |  |
| main.rs | api/chat.rs | sends | 1 | `src/main.rs:1478` | CONFIRMED |  |
| main.rs | api/types.rs | imports | 1 | `src/main.rs:1509` | CONFIRMED |  |
| main.rs | config.rs | calls, imports | 2 | `src/main.rs:432` | CONFIRMED |  |
| main.rs | config_edit/agents.rs | calls, imports | 2 | `src/main.rs:1248` | CONFIRMED |  |
| main.rs | config_edit/chains.rs | calls, imports | 2 | `src/main.rs:1346` | CONFIRMED |  |
| main.rs | config_edit/mod.rs | calls, imports | 2 | `src/main.rs:898` | CONFIRMED |  |
| main.rs | config_edit/subscriptions.rs | calls, imports | 2 | `src/main.rs:900` | CONFIRMED |  |
| main.rs | config_edit/upstreams.rs | calls, imports | 2 | `src/main.rs:1301` | CONFIRMED |  |
| main.rs | dashboard/mod.rs | calls, imports | 2 | `src/main.rs:1101` | CONFIRMED |  |
| main.rs | keys.rs | calls, imports | 2 | `src/main.rs:688` | CONFIRMED |  |
| main.rs | lib.rs | calls, imports | 2 | `src/main.rs:553` | CONFIRMED |  |
| main.rs | policy.rs | imports | 1 | `src/main.rs:747` | CONFIRMED |  |
| main.rs | profiles.rs | calls, imports | 2 | `src/main.rs:1154` | CONFIRMED |  |
| main.rs | router.rs | calls, imports | 2 | `src/main.rs:792` | CONFIRMED |  |
| main.rs | serve_log.rs | calls, imports | 2 | `src/main.rs:507` | CONFIRMED |  |
| main.rs | subscriptions/anthropic/mod.rs | calls, imports | 2 | `src/main.rs:950` | CONFIRMED |  |
| main.rs | subscriptions/antigravity/mod.rs | calls, imports | 2 | `src/main.rs:966` | CONFIRMED |  |
| main.rs | subscriptions/mod.rs | calls, imports | 2 | `src/main.rs:880` | CONFIRMED |  |
| main.rs | subscriptions/oauth.rs | calls, imports | 2 | `src/main.rs:879` | CONFIRMED |  |
| main.rs | supervisor/job.rs | calls, imports | 2 | `src/main.rs:565` | CONFIRMED |  |
| main.rs | traffic/mod.rs | calls, imports | 2 | `src/main.rs:1074` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

None.

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| main.rs | X1 `gateway.toml` (`%APPDATA%/gateway/` by default) | reads | `src/main.rs:530` |
| lib.rs | X2 data folder: `gateway.lock` and `work/` private folders | writes | `src/lib.rs:44` |
| main.rs | X3 `<data>/agent-cooldowns.json` | reads | `src/main.rs:792` |
| main.rs | X9 agent profile folders (`<data>/engines/<agent>` or `profile_dir`) | reads | `src/main.rs:722` |
| main.rs | X16 `clip.exe`, `where`/`which` | calls | `src/main.rs:454` |
