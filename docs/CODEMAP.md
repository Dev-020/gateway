---
type: codemap
audit-id: 2026-12-19-e79823f
commit: e79823f
date: 2026-12-19
depth: file
built-by: "Claude Code (claude-sonnet-5-5), with a throwaway script (kept outside the repository) that renders the audit record"
---

# gateway codemap

Built from audit 2026-12-19-e79823f at commit e79823f. To check freshness:
`git diff --name-only e79823f..HEAD -- src tests Cargo.toml`

Read this before searching the code: it says where a change belongs and what it touches.

**Marks:** ★ central unit (fan-in/fan-out: distinct units using it / used by it) · ⟳ Y*n* part of a dependency cycle · ? inferred, not confirmed · ⧉ B*n* inside a boundary.

## L0 System

**gateway**: Local OpenAI-compatible gateway that routes runs to AI agents (Orion), with separate raw-model tiers. Entry: `src/main.rs:495` (`serve`: `src/lib.rs:205`, chat: `src/api/chat.rs:174`).

```mermaid
flowchart TD
  subgraph system["gateway"]
    s_entry["entry"]
    s_turns["turns"]
    s_agents["agents"]
    s_upstreams["upstreams"]
    s_subscriptions["subscriptions"]
    s_records["records"]
    s_dashboard["dashboard"]
    s_config_edit["config-edit"]
    s_foundation["foundation"]
  end
  X1["X1 gateway.toml (%APPDATA%/gateway/ by default)"]
  s_foundation -->|reads| X1
  s_config_edit -->|writes| X1
  s_entry -->|reads| X1
  X2["X2 data folder: gateway.lock and work/ private folders"]
  s_entry -->|writes| X2
  s_turns -->|writes| X2
  s_agents -->|writes| X2
  s_dashboard -->|reads| X2
  X3["X3 &lt;data&gt;/agent-cooldowns.json"]
  s_turns -->|writes| X3
  s_entry -->|reads| X3
  X4["X4 &lt;data&gt;/logs/outcomes-YYYY-MM-DD.jsonl"]
  s_records -->|writes| X4
  X5["X5 &lt;data&gt;/logs/gateway-YYYY-MM-DD.log"]
  s_records -->|writes| X5
  X6["X6 &lt;data&gt;/traffic/YYYY-MM-DD.jsonl"]
  s_records -->|writes| X6
  s_dashboard -->|reads| X6
  X7["X7 &lt;data&gt;/dashboard/token"]
  s_dashboard -->|writes| X7
  X8["X8 &lt;data&gt;/subscriptions/&lt;name&gt;.json, .lock, .usage.json (OAuth tokens and usage cache)"]
  s_subscriptions -->|writes| X8
  X9["X9 agent profile folders (&lt;data&gt;/engines/&lt;agent&gt; or profile_dir)"]
  s_foundation -->|configures| X9
  s_agents -->|reads, writes| X9
  s_entry -->|reads| X9
  X10["X10 Claude Code CLI (claude), child process"]
  s_agents -->|calls| X10
  X11["X11 AGY CLI (agy acp), child process"]
  s_agents -->|calls| X11
  X12["X12 Pi CLI (pi, run with node), child process"]
  s_agents -->|calls| X12
  X13["X13 user-configured key commands (!&lt;command&gt;)"]
  s_foundation -->|calls| X13
  X14["X14 Windows whoami.exe and icacls.exe (folder ACLs)"]
  s_subscriptions -->|calls| X14
  X15["X15 browser opener (rundll32.exe, open, xdg-open)"]
  s_subscriptions -->|calls| X15
  X16["X16 clip.exe, where/which"]
  s_entry -->|calls| X16
  X17["X17 Anthropic OAuth, usage, models and messages endpoints"]
  s_subscriptions -->|sends| X17
  X18["X18 Google OAuth and Cloud Code Assist endpoints"]
  s_subscriptions -->|sends| X18
  X19["X19 configured OpenAI-compatible upstreams (/chat/completions, /models)"]
  s_upstreams -->|sends| X19
  X20["X20 LOCALAPPDATA, APPDATA, USERPROFILE, HOME (default paths)"]
  s_foundation -->|reads| X20
  X21["X21 inherited allowlist for child processes (PATH, SystemRoot, ...)"]
  s_agents -->|reads| X21
  X22["X22 key sources env:&lt;NAME&gt; and dotenv:&lt;path&gt;#&lt;NAME&gt;"]
  s_foundation -->|reads| X22
  X23["X23 set for agents: CLAUDE_CONFIG_DIR, PI_CODING_AGENT_DIR, GATEWAY_PROVIDER_KEY, AGY's USERPROFILE/HOME"]
  s_agents -->|writes| X23
```

| Outside | Kind | Used by | Type | Evidence | Confidence |
|---|---|---|---|---|---|
| X1 `gateway.toml` (`%APPDATA%/gateway/` by default) | config | foundation, config-edit, entry | reads, writes | `src/config.rs:1450` | CONFIRMED |
| X2 data folder: `gateway.lock` and `work/` private folders | data-store | entry, turns, agents, dashboard | reads, writes | `src/lib.rs:44` | CONFIRMED |
| X3 `<data>/agent-cooldowns.json` | file | turns, entry | reads, writes | `src/router.rs:717` | CONFIRMED |
| X4 `<data>/logs/outcomes-YYYY-MM-DD.jsonl` | data-store | records | writes | `src/outcome.rs:347` | CONFIRMED |
| X5 `<data>/logs/gateway-YYYY-MM-DD.log` | data-store | records | writes | `src/serve_log.rs:331` | CONFIRMED |
| X6 `<data>/traffic/YYYY-MM-DD.jsonl` | data-store | records, dashboard | reads, writes | `src/traffic/mod.rs:438` | CONFIRMED |
| X7 `<data>/dashboard/token` | file | dashboard | writes | `src/dashboard/mod.rs:92` | CONFIRMED |
| X8 `<data>/subscriptions/<name>.json`, `.lock`, `.usage.json` (OAuth tokens and usage cache) | data-store | subscriptions | writes | `src/subscriptions/oauth.rs:317` | CONFIRMED |
| X9 agent profile folders (`<data>/engines/<agent>` or `profile_dir`) | data-store | foundation, agents, entry | configures, reads, writes | `src/config.rs:318` | CONFIRMED |
| X10 Claude Code CLI (`claude`), child process | tool | agents | calls | `src/adapters/claude.rs:279` | CONFIRMED |
| X11 AGY CLI (`agy acp`), child process | tool | agents | calls | `src/adapters/acp.rs:64` | CONFIRMED |
| X12 Pi CLI (`pi`, run with `node`), child process | tool | agents | calls | `src/adapters/pi.rs:301` | CONFIRMED |
| X13 user-configured key commands (`!<command>`) | tool | foundation | calls | `src/keys.rs:235` | CONFIRMED |
| X14 Windows `whoami.exe` and `icacls.exe` (folder ACLs) | tool | subscriptions | calls | `src/subscriptions/oauth.rs:176` | CONFIRMED |
| X15 browser opener (`rundll32.exe`, `open`, `xdg-open`) | tool | subscriptions | calls | `src/subscriptions/oauth.rs:1081` | CONFIRMED |
| X16 `clip.exe`, `where`/`which` | tool | entry | calls | `src/main.rs:454` | CONFIRMED |
| X17 Anthropic OAuth, usage, models and messages endpoints | service | subscriptions | sends | `src/subscriptions/anthropic/mod.rs:43` | CONFIRMED |
| X18 Google OAuth and Cloud Code Assist endpoints | service | subscriptions | sends | `src/subscriptions/antigravity/mod.rs:43` | CONFIRMED |
| X19 configured OpenAI-compatible upstreams (`/chat/completions`, `/models`) | service | upstreams | sends | `src/passthrough.rs:843` | CONFIRMED |
| X20 `LOCALAPPDATA`, `APPDATA`, `USERPROFILE`, `HOME` (default paths) | env-var | foundation | reads | `src/config.rs:309` | CONFIRMED |
| X21 inherited allowlist for child processes (`PATH`, `SystemRoot`, ...) | env-var | agents | reads | `src/process.rs:17` | CONFIRMED |
| X22 key sources `env:<NAME>` and `dotenv:<path>#<NAME>` | env-var | foundation | reads | `src/keys.rs:222` | CONFIRMED |
| X23 set for agents: `CLAUDE_CONFIG_DIR`, `PI_CODING_AGENT_DIR`, `GATEWAY_PROVIDER_KEY`, AGY's `USERPROFILE`/`HOME` | env-var | agents | writes | `src/adapters/claude.rs:88` | CONFIRMED |

**Libraries** (versions from `Cargo.toml`; users per file are in the record):

| Library | Version | Used by | Evidence |
|---|---|---|---|
| X24 `tokio` | 1.54 | all but config-edit | `src/main.rs:494` |
| X25 `axum` | 0.8.9 | all but agents, config-edit | `src/lib.rs:222` |
| X26 `tower` | 0.5.3 | **none in `src/`** | `Cargo.toml:11` |
| X27 `tower-http` | 0.7.1 | **none in `src/`** | `Cargo.toml:12` |
| X28 `serde` | 1.0.229 | all but entry, config-edit | `src/api/chat.rs:397` |
| X29 `serde_json` | 1.0.154 | all but config-edit, foundation | `src/main.rs:1041` |
| X30 `toml` | 1.2 | entry, foundation, config-edit | `src/main.rs:912` |
| X31 `toml_edit` | 0.25 | config-edit | `src/profiles.rs:11` |
| X32 `clap` | 4.6 | entry | `src/main.rs:6` |
| X33 `tracing` | 0.1.44 | all but api, config-edit, foundation | `src/main.rs:561` |
| X34 `tracing-subscriber` | 0.3.23 | entry, records | `src/main.rs:496` |
| X35 `subtle` | 2.6 | foundation | `src/secret.rs:8` |
| X36 `rand` | 0.10 | all but upstreams | `src/lib.rs:49` |
| X37 `bytes` | 1.12 | turns, upstreams, subscriptions, records, dashboard | `src/conversations.rs:76` |
| X38 `futures` | 0.3.34 | all but agents, config-edit, foundation | `src/main.rs:1540` |
| X39 `thiserror` | 2.0 | api, turns, agents, subscriptions, foundation | `src/api/auth.rs:28` |
| X40 `async-trait` | 0.1 | agents, subscriptions | `src/adapters/mod.rs:9` |
| X41 `reqwest` | 0.13 | all but api, turns, agents | `src/main.rs:839` |
| X42 `sha2` | 0.11 | turns, subscriptions, dashboard | `src/keying.rs:17` |
| X43 `base64` | 0.23 | subscriptions, records, dashboard | `src/subscriptions/oauth.rs:16` |
| X44 `jsonschema` | 0.60 | turns | `src/toolcall.rs:23` |
| X45 `windows-sys` | 0.61 | agents | `src/supervisor/job.rs:22` |

## L1 Subsystems

Layers are inferred from the direction of the relations and not confirmed (**?**). Dotted edges point against the inferred layers; cycle membership is in the Marks column. The diagram shows only edges with a `calls`, `configures`, `sends`, `reads` or `writes` relation; the table has all of them.

```mermaid
flowchart TD
  subgraph L_entry["entry (rank 1) ?"]
    entry["entry"]
  end
  subgraph L_surface["surface (rank 2) ?"]
    api["api"]
    dashboard["dashboard"]
    config_edit["config-edit"]
  end
  subgraph L_tiers["tiers (rank 3) ?"]
    turns["turns"]
    upstreams["upstreams"]
    subscriptions["subscriptions"]
  end
  subgraph L_agent_runtime["agent-runtime (rank 4) ?"]
    agents["agents"]
  end
  subgraph L_records["records (rank 5) ?"]
    records["records"]
  end
  subgraph L_foundation["foundation (rank 6) ?"]
    foundation["foundation"]
  end
  agents -->|calls| foundation
  agents -.->|calls| turns
  api -->|calls, configures| agents
  api -->|calls| dashboard
  api -->|calls| foundation
  api -->|calls| records
  api -->|calls| subscriptions
  api -->|calls| turns
  api -->|calls| upstreams
  config_edit -->|calls| foundation
  dashboard -->|calls| agents
  dashboard -->|calls| foundation
  dashboard -->|calls| records
  dashboard -->|calls| subscriptions
  dashboard -->|calls| turns
  dashboard -->|calls| upstreams
  entry -->|calls| agents
  entry -->|calls, sends| api
  entry -->|calls| config_edit
  entry -->|calls| dashboard
  entry -->|calls| foundation
  entry -->|calls| records
  entry -->|calls| subscriptions
  entry -->|calls| turns
  foundation -.->|calls| agents
  records -.->|calls| api
  records -->|calls| foundation
  records -.->|calls| subscriptions
  records -.->|calls| turns
  subscriptions -.->|calls| api
  subscriptions -->|calls| foundation
  subscriptions -->|calls| records
  subscriptions -->|calls| upstreams
  turns -->|calls| agents
  turns -.->|calls| api
  turns -->|calls| foundation
  turns -->|calls| records
  upstreams -.->|calls| api
  upstreams -->|calls| foundation
  upstreams -->|calls| records
  upstreams -->|calls| subscriptions
  upstreams -->|calls| turns
```

| Layer | Unit | Purpose | Lines | Marks |
|---|---|---|---|---|
| 1 entry ? | [entry](codemap/entry.md) | The `gateway` executable: CLI parsing and commands, and the server bootstrap (data-folder lock, startup sweep, shutdown) | 1,863 | ★ 0/8 |
| 2 surface ? | [api](codemap/api.md) | HTTP surface: routes, bearer authentication, request validation and dispatch, model list, and the OpenAI wire types, errors and SSE framing | 2,257 | ★ 7/7, ⟳ Y1 |
| 2 surface ? | [dashboard](codemap/dashboard.md) | Optional read-only monitoring page and JSON APIs with their own token | 4,282 | ★ 4/7, ⟳ Y1 |
| 2 surface ? | [config-edit](codemap/config-edit.md) | In-place editing of `gateway.toml` behind the `profile`, `agent`, `upstream`, `chain` and `sub` commands | 2,566 |  |
| 3 tiers ? | [turns](codemap/turns.md) | The agent tier's turn engine: conversations and branches, agent routing and cooldowns, history rendering and the client tool-call protocol | 6,219 | ★ 6/6, ⟳ Y1 |
| 3 tiers ? | [upstreams](codemap/upstreams.md) | The raw-model passthrough tier: `[models.*]` upstreams and `[chains.*]` fallback chains | 1,260 | ⟳ Y1 |
| 3 tiers ? | [subscriptions](codemap/subscriptions.md) | The raw-model subscription tier (`[subscriptions.*]`): OAuth login and token store, usage, and wire translation for Anthropic and Antigravity | 8,953 | ★ 6/4, ⟳ Y1 |
| 4 agent-runtime ? | [agents](codemap/agents.md) | Runs the AI agents: the adapters for Claude Code, AGY and Pi, the session supervisor, process spawning, launch table and permission policy | 5,688 | ⟳ Y1 |
| 5 records ? | [records](codemap/records.md) | What the gateway writes down: client and upstream traffic with redaction, the outcome log and the serve log | 5,078 | ★ 6/5, ⟳ Y1 |
| 6 foundation ? | [foundation](codemap/foundation.md) | Shared base: configuration load and validation, secrets, key sources, and directory rules | 2,463 | ★ 9/1, ⟳ Y1 |

| From | To | Types | Count | Evidence | Confidence | Marks |
|---|---|---|---|---|---|---|
| agents | api | imports | 1 | `src/adapters/mod.rs:206` | CONFIRMED | ⟳ Y1 |
| agents | foundation | calls, imports | 7 | `src/policy.rs:279` | CONFIRMED | ⟳ Y1 |
| agents | turns | calls, imports | 5 | `src/supervisor/mod.rs:871` | CONFIRMED | ⟳ Y1 |
| api | agents | calls, configures, imports | 18 | `src/api/mod.rs:110` | CONFIRMED | ⟳ Y1 |
| api | dashboard | calls, imports | 6 | `src/api/chat.rs:188` | CONFIRMED | ⟳ Y1 |
| api | foundation | calls, imports | 7 | `src/api/mod.rs:83` | CONFIRMED | ⟳ Y1 |
| api | records | calls, imports | 6 | `src/api/chat.rs:194` | CONFIRMED | ⟳ Y1 |
| api | subscriptions | calls, imports | 4 | `src/api/chat.rs:293` | CONFIRMED | ⟳ Y1 |
| api | turns | calls, imports | 6 | `src/api/chat.rs:380` | CONFIRMED | ⟳ Y1 |
| api | upstreams | calls, imports | 5 | `src/api/models.rs:83` | CONFIRMED | ⟳ Y1 |
| config-edit | agents | imports | 1 | `src/profiles.rs:18` | CONFIRMED |  |
| config-edit | foundation | calls, imports | 16 | `src/config_edit/agents.rs:68` | CONFIRMED |  |
| dashboard | agents | calls, imports | 6 | `src/dashboard/api.rs:299` | CONFIRMED | ⟳ Y1 |
| dashboard | api | imports | 2 | `src/dashboard/access.rs:12` | CONFIRMED | ⟳ Y1 |
| dashboard | foundation | calls, imports | 9 | `src/dashboard/access.rs:40` | CONFIRMED | ⟳ Y1 |
| dashboard | records | calls, imports | 12 | `src/dashboard/api.rs:431` | CONFIRMED | ⟳ Y1 |
| dashboard | subscriptions | calls, imports | 5 | `src/dashboard/api.rs:214` | CONFIRMED | ⟳ Y1 |
| dashboard | turns | calls | 2 | `src/dashboard/api.rs:110` | CONFIRMED | ⟳ Y1 |
| dashboard | upstreams | calls | 1 | `src/dashboard/api.rs:281` | CONFIRMED | ⟳ Y1 |
| entry | agents | calls, imports | 13 | `src/lib.rs:75` | CONFIRMED |  |
| entry | api | calls, imports, sends | 4 | `src/lib.rs:221` | CONFIRMED |  |
| entry | config-edit | calls, imports | 12 | `src/main.rs:1248` | CONFIRMED |  |
| entry | dashboard | calls, imports | 2 | `src/main.rs:1101` | CONFIRMED |  |
| entry | foundation | calls, imports | 5 | `src/main.rs:432` | CONFIRMED |  |
| entry | records | calls, imports | 4 | `src/main.rs:507` | CONFIRMED |  |
| entry | subscriptions | calls, imports | 8 | `src/main.rs:950` | CONFIRMED |  |
| entry | turns | calls, imports | 2 | `src/main.rs:792` | CONFIRMED |  |
| foundation | agents | calls, imports | 5 | `src/config.rs:656` | CONFIRMED | ⟳ Y1 |
| records | api | calls, imports | 3 | `src/traffic/assemble.rs:76` | CONFIRMED | ⟳ Y1 |
| records | dashboard | imports | 1 | `src/traffic/http.rs:17` | CONFIRMED | ⟳ Y1 |
| records | foundation | calls, imports | 4 | `src/traffic/http.rs:72` | CONFIRMED | ⟳ Y1 |
| records | subscriptions | calls, imports | 2 | `src/traffic/mod.rs:656` | CONFIRMED | ⟳ Y1 |
| records | turns | calls, imports | 6 | `src/traffic/assemble.rs:457` | CONFIRMED | ⟳ Y1 |
| subscriptions | api | calls, imports | 18 | `src/subscriptions/anthropic/mod.rs:1016` | CONFIRMED | ⟳ Y1 |
| subscriptions | foundation | calls, imports | 11 | `src/subscriptions/antigravity/mod.rs:310` | CONFIRMED | ⟳ Y1 |
| subscriptions | records | calls, imports | 8 | `src/subscriptions/anthropic/mod.rs:475` | CONFIRMED | ⟳ Y1 |
| subscriptions | upstreams | calls, imports | 4 | `src/subscriptions/anthropic/translate.rs:590` | CONFIRMED | ⟳ Y1 |
| turns | agents | calls, imports | 12 | `src/conversations.rs:2434` | CONFIRMED | ⟳ Y1 |
| turns | api | calls, imports | 7 | `src/conversations.rs:636` | CONFIRMED | ⟳ Y1 |
| turns | dashboard | imports | 1 | `src/conversations.rs:53` | CONFIRMED | ⟳ Y1 |
| turns | foundation | calls, imports | 5 | `src/conversations.rs:1328` | CONFIRMED | ⟳ Y1 |
| turns | records | calls, imports | 6 | `src/conversations.rs:393` | CONFIRMED | ⟳ Y1 |
| turns | subscriptions | imports | 1 | `src/router.rs:20` | CONFIRMED | ⟳ Y1 |
| upstreams | api | calls, imports | 2 | `src/passthrough.rs:401` | CONFIRMED | ⟳ Y1 |
| upstreams | foundation | calls, imports | 5 | `src/passthrough.rs:283` | CONFIRMED | ⟳ Y1 |
| upstreams | records | calls, imports | 3 | `src/passthrough.rs:421` | CONFIRMED | ⟳ Y1 |
| upstreams | subscriptions | calls, imports | 2 | `src/passthrough.rs:770` | CONFIRMED | ⟳ Y1 |
| upstreams | turns | calls, imports | 2 | `src/tool_ids.rs:26` | CONFIRMED | ⟳ Y1 |

**Boundaries**

| id | kind | name | units |
|---|---|---|---|
| B1 | process | browser | src/dashboard/dashboard.html |

**Cycles:** Y1 (subsystem, 8 units). Y2 (module, 2 units). Y3 (file, 10 units). Y4 (file, 9 units). Y5 (file, 3 units).

## L2 Modules, L3 Files

One file per subsystem: [entry](codemap/entry.md), [api](codemap/api.md), [turns](codemap/turns.md), [agents](codemap/agents.md), [upstreams](codemap/upstreams.md), [subscriptions](codemap/subscriptions.md), [records](codemap/records.md), [dashboard](codemap/dashboard.md), [config-edit](codemap/config-edit.md), [foundation](codemap/foundation.md).

Most central files (fan-in/fan-out):

| File | Purpose | Fan-in | Fan-out |
|---|---|---|---|
| `src/config.rs` | Config types, load, validation, `init`, default paths | 26 | 5 |
| `src/secret.rs` | `Secret` (redacted on print) and `SecretVault` | 13 | 0 |
| `src/adapters/mod.rs` | The `Adapter` trait, `AgentKind`, session, turn and event types | 12 | 3 |
| `src/policy.rs` | The one policy engine: narrow a level, decide a permission request | 11 | 1 |
| `src/subscriptions/mod.rs` | `SubscriptionProvider` trait, registry, usage report formatting | 9 | 8 |
| `src/main.rs` | CLI (`clap`): serve, init, token, profile, agent, upstream, chain, sub, usage, traffic, dashboard, check, ask | 0 | 25 |
| `src/conversations.rs` | One actor task per conversation: branches, queueing, cancellation, the turn run with escalation and reply streaming | 3 | 21 |
| `src/api/mod.rs` | `AppState`, adapter registration and router construction (production and test constructors) | 6 | 19 |
| `src/dashboard/api.rs` | `/dashboard/api/{now,health,traffic}` read-only JSON | 3 | 18 |
| `src/api/chat.rs` | `POST /v1/chat/completions`: dispatch to chain, passthrough, subscription, else an agent turn | 2 | 13 |

## L4 Symbols

No symbol units in the record.

## Not shown

- G1 calls through values and trait objects: The extractor sees paths and imports, not method calls; the request path, agent, subscription and dashboard calls were traced by hand. Other method-call relations between files that already import each other are not marked `calls`.
- G2 `tracing` events: Reach serve_log.rs through a global subscriber. No relation from the emitting files to serve_log.rs.
- G3 tests/: 49 integration test files, counted only; `tested-by` counts direct `gateway::` references. Tests that drive the binary or HTTP are not attributed to the files they exercise.
- G4 scripts/generate_models_doc.rs, testing/fake_agent/: Outside the scope (src/). Not in the units.
- G5 src/dashboard/dashboard.html: Only its fetch calls were read. Page internals are not mapped.
- G6 non-Windows `cfg` branches: Not distinguished from Windows ones. Relations and tools cover both.
- G7 symbols: Depth is `file`. No L4.
- G8 agent wire protocols (ACP, stream-json, Pi rpc): Message contents were not mapped. The map shows only which process each adapter runs.
- Lens: layers are unconfirmed, so no layering (S2) findings; relations marked INFERRED are dynamic dispatch.
- `tests` relations appear only as the "tested by" counts.
