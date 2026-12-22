---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap: agents

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Part of [the code map](../CODEMAP.md). Runs the AI agents: the adapters for Claude Code, AGY and Pi, the session supervisor, process spawning, launch table and permission policy.

## L2 Modules

| Unit | Parent | Purpose | Marks |
|---|---|---|---|
| `src/adapters/` | agents | The adapter trait and one implementation per agent (plus a fake) | ★ 1/1, ⟳ Y2 |
| `src/supervisor/` | agents | Agent session ownership, and the Windows job object / process checks | ★ 1/1, ⟳ Y2 |

```mermaid
flowchart TD
  src_adapters_["src/adapters/"] -.->|calls, imports| src_supervisor_["src/supervisor/"]
  src_supervisor_["src/supervisor/"] -.->|calls, imports| src_adapters_["src/adapters/"]
```

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| `src/adapters/` | `src/supervisor/` | calls, imports | 6 | `src/adapters/agy_acp.rs:710` | CONFIRMED | ⟳ Y2 |
| `src/supervisor/` | `src/adapters/` | calls, imports | 7 | `src/supervisor/mod.rs:241` | CONFIRMED | ⟳ Y2 |

## L3 Files

| Unit | Parent | Purpose | Lines | Tests | Marks |
|---|---|---|---|---|---|
| `src/adapters/mod.rs` | src/adapters/ | The `Adapter` trait, `AgentKind`, session, turn and event types | 244 | tested by 10 | ★ 12/3, ⟳ Y5 |
| `src/adapters/claude.rs` | src/adapters/ | Claude Code adapter: `claude -p` stream-json with an isolated profile | 583 | tested by 1 |  |
| `src/adapters/agy_acp.rs` | src/adapters/ | AGY adapter: `agy acp` with an isolated profile and private work folder | 801 | tested by 2 |  |
| `src/adapters/pi.rs` | src/adapters/ | Pi adapter: rpc mode over stdio; writes Pi profile files | 806 | tested by 2 + inline |  |
| `src/adapters/acp.rs` | src/adapters/ | Small ACP (JSON-RPC over stdio) client used by the AGY adapter | 217 | — | ? |
| `src/adapters/fake.rs` | src/adapters/ | In-process fake adapter; the production router registers it too | 543 | tested by 11 | ? |
| `src/supervisor/mod.rs` | src/supervisor/ | Owns every agent session: acquire, evict, recycle, stop, within the resident cap | 1,105 | tested by 10 |  |
| `src/supervisor/job.rs` | src/supervisor/ | Windows job object, process liveness and memory (the only `unsafe` code) | 387 | tested by 6 | ? |
| `src/process.rs` | agents | Spawns agent processes with a wiped environment, line-framed stdio and stop | 494 | tested by 2 |  |
| `src/launch.rs` | agents | Tool policy to agent flag table (`launch_plan`) | 149 | tested by 3 | ? |
| `src/policy.rs` | agents | The one policy engine: narrow a level, decide a permission request | 359 | tested by 15 | ★ 11/1, ? |

**Uses** (from a file here; paths without `src/`)

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| adapters/acp.rs | process.rs | calls, imports | 2 | `src/adapters/acp.rs:64` | CONFIRMED |  |
| adapters/agy_acp.rs | adapters/acp.rs | calls, imports | 2 | `src/adapters/agy_acp.rs:123` | CONFIRMED |  |
| adapters/agy_acp.rs | adapters/mod.rs | imports | 1 | `src/adapters/agy_acp.rs:23` | CONFIRMED |  |
| adapters/agy_acp.rs | config.rs | imports | 1 | `src/adapters/agy_acp.rs:25` | CONFIRMED |  |
| adapters/agy_acp.rs | launch.rs | calls, imports | 2 | `src/adapters/agy_acp.rs:343` | CONFIRMED |  |
| adapters/agy_acp.rs | policy.rs | calls, imports | 2 | `src/adapters/agy_acp.rs:274` | CONFIRMED |  |
| adapters/agy_acp.rs | process.rs | calls, imports | 2 | `src/adapters/agy_acp.rs:429` | CONFIRMED |  |
| adapters/agy_acp.rs | supervisor/job.rs | calls, imports | 2 | `src/adapters/agy_acp.rs:710` | CONFIRMED |  |
| adapters/claude.rs | adapters/mod.rs | imports | 1 | `src/adapters/claude.rs:26` | CONFIRMED |  |
| adapters/claude.rs | config.rs | imports | 1 | `src/adapters/claude.rs:28` | CONFIRMED |  |
| adapters/claude.rs | launch.rs | calls, imports | 2 | `src/adapters/claude.rs:121` | CONFIRMED |  |
| adapters/claude.rs | policy.rs | calls, imports | 2 | `src/adapters/claude.rs:231` | CONFIRMED |  |
| adapters/claude.rs | process.rs | calls, imports | 2 | `src/adapters/claude.rs:255` | CONFIRMED |  |
| adapters/claude.rs | supervisor/job.rs | calls, imports | 2 | `src/adapters/claude.rs:395` | CONFIRMED |  |
| adapters/fake.rs | adapters/mod.rs | imports | 1 | `src/adapters/fake.rs:11` | CONFIRMED |  |
| adapters/mod.rs | api/sse.rs | imports | 1 | `src/adapters/mod.rs:206` | CONFIRMED |  |
| adapters/mod.rs | keying.rs | imports | 1 | `src/adapters/mod.rs:65` | CONFIRMED | ⟳ Y5 |
| adapters/mod.rs | policy.rs | imports | 1 | `src/adapters/mod.rs:63` | CONFIRMED |  |
| adapters/pi.rs | adapters/mod.rs | imports | 1 | `src/adapters/pi.rs:13` | CONFIRMED |  |
| adapters/pi.rs | config.rs | imports | 1 | `src/adapters/pi.rs:15` | CONFIRMED |  |
| adapters/pi.rs | keys.rs | imports | 1 | `src/adapters/pi.rs:16` | CONFIRMED |  |
| adapters/pi.rs | launch.rs | calls, imports | 2 | `src/adapters/pi.rs:269` | CONFIRMED |  |
| adapters/pi.rs | process.rs | calls, imports | 2 | `src/adapters/pi.rs:232` | CONFIRMED |  |
| adapters/pi.rs | supervisor/job.rs | calls, imports | 2 | `src/adapters/pi.rs:573` | CONFIRMED |  |
| launch.rs | policy.rs | imports | 1 | `src/launch.rs:9` | CONFIRMED |  |
| policy.rs | workspace.rs | calls, imports | 2 | `src/policy.rs:279` | CONFIRMED |  |
| process.rs | supervisor/job.rs | calls, imports | 2 | `src/process.rs:473` | CONFIRMED |  |
| supervisor/mod.rs | adapters/agy_acp.rs | calls, imports | 2 | `src/supervisor/mod.rs:241` | CONFIRMED |  |
| supervisor/mod.rs | adapters/claude.rs | calls | 1 | `src/supervisor/mod.rs:689` | ? INFERRED |  |
| supervisor/mod.rs | adapters/fake.rs | calls | 1 | `src/supervisor/mod.rs:689` | ? INFERRED |  |
| supervisor/mod.rs | adapters/mod.rs | calls, imports | 2 | `src/supervisor/mod.rs:312` | CONFIRMED |  |
| supervisor/mod.rs | adapters/pi.rs | calls | 1 | `src/supervisor/mod.rs:689` | ? INFERRED |  |
| supervisor/mod.rs | config.rs | imports | 1 | `src/supervisor/mod.rs:28` | CONFIRMED |  |
| supervisor/mod.rs | keying.rs | calls, imports | 2 | `src/supervisor/mod.rs:871` | CONFIRMED |  |
| supervisor/mod.rs | launch.rs | calls, imports | 2 | `src/supervisor/mod.rs:236` | CONFIRMED |  |
| supervisor/mod.rs | policy.rs | imports | 1 | `src/supervisor/mod.rs:230` | CONFIRMED |  |
| supervisor/mod.rs | toolcall.rs | calls, imports | 2 | `src/supervisor/mod.rs:244` | CONFIRMED |  |

**Used from other subsystems** (details in the caller's page)

| File here | Used by |
|---|---|
| adapters/agy_acp.rs | api/mod.rs, conversations.rs, main.rs |
| adapters/claude.rs | api/mod.rs, conversations.rs, main.rs |
| adapters/fake.rs | api/mod.rs, conversations.rs |
| adapters/mod.rs | api/chat.rs, api/mod.rs, config.rs, conversations.rs, dashboard/api.rs, main.rs, router.rs |
| adapters/pi.rs | api/mod.rs, conversations.rs, main.rs |
| policy.rs | api/chat.rs, config.rs, conversations.rs, keying.rs, main.rs, profiles.rs |
| process.rs | keys.rs |
| supervisor/job.rs | dashboard/api.rs, dashboard/mod.rs, lib.rs, main.rs |
| supervisor/mod.rs | api/mod.rs, conversations.rs, dashboard/api.rs |

**Outside things**

| From | Outside | Type | Evidence |
|---|---|---|---|
| adapters/claude.rs | X2 data folder: `gateway.lock` and `work/` private folders | writes | `src/adapters/claude.rs:263` |
| adapters/agy_acp.rs | X2 data folder: `gateway.lock` and `work/` private folders | writes | `src/adapters/agy_acp.rs:447` |
| adapters/pi.rs | X9 agent profile folders (`<data>/engines/<agent>` or `profile_dir`) | writes | `src/adapters/pi.rs:150` |
| adapters/claude.rs | X9 agent profile folders (`<data>/engines/<agent>` or `profile_dir`) | reads | `src/adapters/claude.rs:435` |
| adapters/claude.rs | X10 Claude Code CLI (`claude`), child process | calls | `src/adapters/claude.rs:279` |
| adapters/acp.rs | X11 AGY CLI (`agy acp`), child process | calls | `src/adapters/acp.rs:64` |
| adapters/pi.rs | X12 Pi CLI (`pi`, run with `node`), child process | calls | `src/adapters/pi.rs:301` |
| process.rs | X12 Pi CLI (`pi`, run with `node`), child process | calls | `src/process.rs:196` |
| process.rs | X21 inherited allowlist for child processes (`PATH`, `SystemRoot`, ...) | reads | `src/process.rs:17` |
| adapters/claude.rs | X23 set for agents: `CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `GATEWAY_PROVIDER_KEY`, AGY's `USERPROFILE`/`HOME` | writes | `src/adapters/claude.rs:88` |
| adapters/pi.rs | X23 set for agents: `CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `GATEWAY_PROVIDER_KEY`, AGY's `USERPROFILE`/`HOME` | writes | `src/adapters/pi.rs:284` |
| adapters/agy_acp.rs | X23 set for agents: `CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `GATEWAY_PROVIDER_KEY`, AGY's `USERPROFILE`/`HOME` | writes | `src/adapters/agy_acp.rs:90` |
