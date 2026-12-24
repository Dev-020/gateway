# Architecture

The shape of the gateway at `v0.18.0`. File-by-file detail is in [`docs/CODEMAP.md`](docs/CODEMAP.md);
how to use it is in [`docs/USAGE.md`](docs/USAGE.md).

One Rust process, loopback only, with no sidecars. It starts the agent CLIs as child processes and
pushes turns to them.

## The request path

```
client ── POST /v1/chat/completions, Authorization: Bearer <profile token>
  │
  ▼  api/        auth (token → profile), body limit, traffic capture, live view
  │
  ▼  api/chat.rs  which tier is the model id? (after the profile's aliases), tried in this order:
  │
  ├─ a chain name ───────────▶ passthrough.rs   entries in order (upstreams and subscriptions)
  ├─ <upstream>/<id> ────────▶ passthrough.rs   raw bytes to the provider and back
  ├─ <subscription>/<model> ─▶ subscriptions/   translate, call with the gateway's sign-in
  │
  └─ orion, orion/<agent> ───▶ the agent path:
        validate, narrow the tool policy, key the conversation   (policy.rs, keying.rs)
        conversations.rs   one actor per conversation, up to 4 branches
        router.rs          override ▶ pinned agent ▶ filter (health, cooldown, media,
                           context size) ▶ default agent ▶ first that passes
        handoff.rs         new messages only, or a rebuilt history for a new session
        supervisor/        session pool: start, slots, eviction, idle stop, job objects
        adapters/          claude (stream-json), agy_acp (ACP), pi (rpc), fake
        toolcall.rs        client tool calls, parsed from the agent's text and checked
        outcome.rs         one log line per turn
```

If an agent fails to start, or fails before any text reached the client, the turn runs once more on
the next agent. A request that named its agent is not moved. Passthrough and chains likewise fall
back only before the first reply byte.

## The tiers

| Tier | State | Credentials | Tool policy |
|---|---|---|---|
| Agents | conversations, pins, resident processes, cooldowns | the agent CLI's own login, or `[agents.pi] key` | enforced per profile |
| Passthrough and chains | key rotation, chain cooldowns, model-list cache | `[models.*] keys` | does not apply |
| Subscriptions | token files under the data folder | the gateway's own OAuth sign-in | does not apply |

The separation is a rule: an agent is never reduced to a model call, an agent's subscription login is
never used to call a provider, and the subscription tier never answers an `orion` request.

## Tool policy

A profile sets the ceiling and a request may only narrow it. It is enforced twice: by the flags an
agent is launched with (`launch.rs`) and by answering its permission requests (`policy.rs`,
`workspace.rs`). Pi gets no tools below `unrestricted`, because it cannot be confined to folders.

## Where things are kept

| What | Where |
|---|---|
| Config | `%APPDATA%/gateway/gateway.toml`, read at start |
| Data folder | `%LOCALAPPDATA%/gateway/`: `engines/` (agent profiles), `work/`, `logs/`, `subscriptions/`, `traffic/`, `dashboard/`, `agent-cooldowns.json`, `gateway.lock` |

Conversations live in memory only. Every request carries its full history, so a restart loses
nothing a client cannot send again.

## Where to change what

| To change | Look at |
|---|---|
| A config setting or its validation | `src/config.rs` |
| A CLI command or flag | `src/main.rs` |
| A command that edits `gateway.toml` | `src/config_edit/`, `src/profiles.rs` |
| Request validation, endpoints, error bodies | `src/api/` |
| Which agent answers, cooldowns | `src/router.rs` |
| Conversations, fallback, streaming of agent turns | `src/conversations.rs` |
| Agent launch flags | `src/launch.rs` |
| One agent's protocol | `src/adapters/` (a new agent also needs `AgentKind` and registration in `src/api/mod.rs`) |
| Permission decisions, folder rules | `src/policy.rs`, `src/workspace.rs` |
| Process spawn, environment, job objects (the only `unsafe`) | `src/process.rs`, `src/supervisor/job.rs` |
| Providers by API key, chains | `src/passthrough.rs`, `src/keys.rs` |
| A subscription provider or its wire translation | `src/subscriptions/` |
| Dashboard | `src/dashboard/` (the page is `dashboard.html`) |
| Traffic capture and redaction | `src/traffic/` |
| Logs | `src/serve_log.rs`, `src/outcome.rs` |

Tests are in `tests/`; `testing/fake_agent/` is a stand-in agent process. Before a change is done:
`cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`.
