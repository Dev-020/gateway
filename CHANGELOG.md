# Changelog

> Versions follow `Cargo.toml` `[package] version`. Each release has an annotated tag `v<version>`.

## [Unreleased]

## [0.19.0] - 2026-12-25
Choose how hard a subscription model thinks, in its id or from your app. The gateway now sets the AGY agent's permission
mode itself.

### Added
- **Reasoning effort for Claude subscriptions:** set effort via top-level
  `reasoning_effort` (`low`, `medium`, `high`, `xhigh`, `max`; `none`, `minimal`, `off` map to
  `low`) or by naming level ids such as `anthropic/claude-opus-5-5-high` in a profile's
  `subscriptions` list. The app's field wins over a level in the model id; unsupported levels step
  down using the provider's model capabilities.
- **Dashboard & traffic log:** provider attempts now record optional `effort`,
  `effort_from`, `effort_asked`, and `effort_in_id` fields and show a single `Effort: ...` line in
  the request view.

### Changed
- **Antigravity level ids follow `reasoning_effort`:** when `reasoning_effort` is set on an
  Antigravity id ending in `-low`, `-medium`, `-high`, `-xhigh`, or `-max`, the gateway selects the
  nearest allowed sibling id in the provider's catalog.

### Fixed
- **AGY agent mode:** the AGY adapter now sends `session/set_mode {"modeId": "default"}`
  after every `session/new` (at start and new context) and fails if rejected or timed out, instead
  of relying on AGY's own default.

## [0.18.0] - 2026-12-25
You can sign in on the dashboard's locked page, so it can stay pinned in your browser.

### Added
- **Sign in on the locked page:** paste the address from `gateway dashboard --show`, or only its token, and press
  **Sign in**. The field is masked and cleared as soon as it is read, and what you typed is never shown back.
- **Remember on this browser**, off by default: new tabs and a reopened browser stay signed in. Anyone using that browser
  profile can then open the dashboard.
- **Sign out**, at the right end of the header: clears the token from the browser and locks every dashboard tab in it. The
  gateway's token itself does not change.

## [0.17.0] - 2026-12-24
A **Refresh** button on the dashboard asks your subscriptions for their quota figures now.

### Added
- **Dashboard Refresh:** the **Refresh** button on **Health**, **Subscriptions and quota windows**, asks each signed-in
  subscription for its quota figures, instead of waiting for the next reply. It may renew an expired sign-in first. One run at
  a time, at least 60 seconds apart. A subscription that could not be updated shows a warning line and keeps its earlier bars.
  The route is `POST /dashboard/api/usage/refresh`, with the dashboard's token.

### Changed
- The dashboard's header no longer says "read only": the button is its first action. Viewing still changes nothing.
- Live Claude subscription figures are now saved, so the dashboard shows what **Refresh** or `gateway usage` last fetched.
  Some of Claude's extra weekly rows can disappear after the next Claude reply.

### Fixed
- An empty quota answer from Antigravity no longer erases the figures saved before it.

## [0.16.4] - 2026-12-23
Small fixes: the dashboard's memory figures, switching to a Gemini model in the middle of a tool turn, config commands that
change nothing, and `localhost` binds.

### Fixed
- **The dashboard's memory figures on Windows:** "Gateway memory" included every running agent, and "Agent processes
  memory" counted agents more than once. Each now counts only its own processes, so both read much lower.
- **Switching to an Antigravity Gemini model in the middle of a tool turn:** a request whose tool calls were made by
  another model, for example a Claude one, no longer fails with `missing a thought_signature`. The gateway sends Google's
  placeholder signature with such calls.
- **A config command that changes nothing** now prints `Nothing changed.` and writes neither `gateway.toml` nor its
  `.bak`, so the previous change can still be undone from the backup.
- **`serve` with `bind = "localhost"` or `"[::1]"`** starts instead of failing with `invalid bind IP`.
- **`gateway token` on Linux and macOS** no longer says it copied the token; it fails and points to `--show`.
- The help text of `gateway sub login --headless` covers Antigravity, and that of `gateway traffic` no longer says it
  clears only client-side traffic.

## [0.16.3] - 2026-12-22
Documentation only. No change to the gateway's code.

### Changed
- The README says that the project was built with Google's Gemini and Anthropic's Claude models.

### Fixed
- `README.md`, `ARCHITECTURE.md` and `docs/USAGE.md` named an older version.

## [0.16.2] - 2026-12-19
Gemini Helium is documented and the model list reference is regenerated. No change to the gateway's code.

### Changed
- `docs/MODELS.md` is regenerated: Gemini Helium (low, medium, high, xhigh), Claude Haiku 5.5 and subscription model ids.
- To offer Helium to clients, add `gemini-helium-*` to `[subscriptions.antigravity] models` and
  `antigravity/gemini-helium-*` to each profile's `subscriptions`, then restart `serve`.

### Fixed
- The `docs/MODELS.md` generator no longer writes a `models/*` Ollama route that does not exist.

## [0.16.1] - 2026-12-19
A conversation can move from an Antigravity model to a Claude subscription model after using tools.

### Fixed
- **Tool call ids after a model switch:** a conversation with tool calls made by an Antigravity model no longer fails on a
  Claude subscription model. An id longer than 40 characters is sent to Claude subscriptions, passthrough models and chain steps
  as a short id made from it (to Claude also one with characters other than letters, digits, `_` and `-`). The client's ids do
  not change.

## [0.16.0] - 2026-12-19
An agent that fails now cools down, for longer each time it keeps failing, instead of being tried first again 30 seconds later.

### Added
- **Agent cooldown:** an agent that fails is moved to the back for a time that depends on the failure and doubles if it
  keeps failing, then gets one trial request. It never refuses a request by itself. Kept across restarts; shown in **Now**
  and by `gateway check`. New settings `[gateway] agent_cooldown` (default on) and `agent_cooldown_max_seconds` (7200).
- The dashboard's **Recent failures** shows the agent of each failure, and the **Health** Agents card marks a cooling agent.

### Fixed
- An expired Claude login is classed as an authentication failure.

## [0.15.0] - 2026-12-18
The dashboard now shows what the gateway sent to each agent and provider and what came back, including failed tries and takeovers.

### Added
- **Upstream capture:** each try at an agent, passthrough model, chain step or subscription is recorded and shown in **Traffic**
  beside the client's side, with a takeover timeline; skipped candidates and tries still running are listed too. New setting
  `[dashboard] capture_upstream`, **on by default wherever `capture = true`**. At most 512 KB per try, within the same 3 days and
  200 MB. System prompts are stored as a size and hash, header values are never stored, and secrets are redacted.
- **Dashboard Health:** each subscription shows when its quota figures were last refreshed.

### Changed
- **AGY:** a turn that would have ended empty after a refused tool request now says that the tool policy refused it.

### Fixed
- **Redaction:** a key written right after an escaped newline or tab (for example in tool-call arguments) was stored unredacted, and a
  secret cut at a size cap could be half stored. Traffic files from 0.14.x may hold such a key: run `gateway traffic clear` once after
  upgrading.
- **Dashboard:** non-streaming passthrough requests were shown as cancelled although they had been answered.
- **Smaller fixes:** a `1//` token in a URL path is redacted; subscription streams have a 4 MiB line and event limit; the
  "older requests not indexed" notice clears after old files are removed; a `127.0.0.2` bind works with the dashboard; long agent
  messages on Health no longer squeeze the agent's name.

## [0.14.1] - 2026-12-18
Dashboard: a subscription that is only idle no longer looks broken.

### Changed
- **Dashboard Health:** a subscription whose access token has run out but has a refresh token shows a neutral "refreshes on next use"
  chip and a normal dot instead of a red "expired" (the next request renews it, as before). Each subscription shows when its quota
  figures were taken ("quota as of HH:MM UTC"), and a quota window whose reset time has passed shows "reset (data from …)" with a
  greyed bar instead of "resets in 0s".

## [0.14.0] - 2026-12-17
A read-only monitoring dashboard with optional traffic capture.

### Added
- **Monitoring dashboard:** `gateway dashboard` opens a read-only page served by the gateway itself: **Now** (requests in
  flight, agent sessions, queues, chain cooldowns), **Traffic** (each request as received and the reply as sent, with filters,
  Formatted / Raw JSON / Copy and a mark for repeated tool calls) and **Health**. Loopback only, with its own token.
- **Traffic capture:** off unless `[dashboard] capture = true`. Stored in `<data-dir>/traffic/`, 3 days and at most 200 MB by default,
  images and files as placeholders, gateway secrets and common key shapes redacted. `gateway traffic clear` deletes it. Other programs
  running as the same Windows user can read it.

## [0.13.0] - 2026-12-17
Config commands change `gateway.toml` without hand-editing it.

### Added
- **Config commands:** change `gateway.toml` without hand-editing it: `gateway profile show` and `profile set` (policy, agents,
  workspaces, models, subscriptions, aliases, keying, deadline), `gateway agent list|set|remove`, `gateway upstream list|add|remove`,
  `gateway chain list|set|remove` (`--allow <profile>` adds what a profile needs), and `gateway sub add|remove`. Comments and layout are
  kept, the result is checked by the real loader before the file is replaced, a failed command leaves it untouched, removing something
  still in use is refused and names every user, each widening of a profile is printed, and no token or key is shown.
- Every config change, `profile add|remove|rotate` included, keeps the previous file as `gateway.toml.bak`.

### Changed
- A chain entry whose model id is only whitespace is now refused when the config loads.

## [0.12.0] - 2026-12-13
Antigravity subscription models (Gemini and Claude through a Google sign-in) are served through the gateway.

### Added
- **Antigravity models:** `[subscriptions.<name>]` with `type = "antigravity"` serves the catalog's models (Gemini and Claude through
  Antigravity) as `<name>/<model>`: chat streaming and not, tool calls (the thought signature travels in the tool-call id after `~`),
  images, `reasoning_content` for Gemini thinking (`thinking = "omit"` hides it), `/v1/models` listing and filter, profile `subscriptions`
  allowlists and mixed chains. A 429 gives `retry-after` and the chain cooldown follows the reset time (capped at 1 hour); an account Google has not
  verified answers `subscription_not_eligible` and chains move on. Sign-in: `gateway sub login <name>` (browser, or `--headless`), `sub status`,
  `sub logout`, `gateway check`, `gateway usage`. **Any number of entries of any type** can coexist.

### Changed
- The shared sign-in code now supports Google's form-encoded, non-rotating token refresh beside Claude's; Claude's
  login and refresh behave as before.

## [0.11.0] - 2026-12-12
Claude subscription models are served through the gateway.

### Added
- Claude subscription models: with `[subscriptions.<name>]` and a profile's `subscriptions = [...]`,
  `<name>/<model>` (for example `anthropic/claude-sonnet-5-5`) answers `POST /v1/chat/completions`
  (streaming or not, tool calls, thinking exposed as `reasoning_content` or omitted) and appears in
  `GET /v1/models`. `temperature` and `top_p` are not sent to these models; the serve log warns once
  per request that carried them. Each reply records the subscription's usage windows for `gateway
  usage`.
- `[chains.*]` entries may be subscription models, mixed with `[models.*]` entries: the same
  fallback rules and cooldowns, and a subscription that is not logged in falls through to the next
  entry. A profile reaches a chain by its name in `models`, and each entry through its own list.
- A profile alias named like the gateway's model (`orion`) cannot point at a subscription model or
  a chain that has one.

## [0.10.0] - 2026-12-12
The serve log is kept on disk, and the Claude subscription login arrives.

### Added
- `[subscriptions.<name>]` (`type = "anthropic"`) and a per-profile `subscriptions = [...]` list in
  `gateway.toml`, and the commands `gateway sub login <name> [--headless]`, `sub status`, `sub logout
  <name>` and `gateway usage [--json]`: a gateway-owned Claude subscription login (stored under
  `<data-dir>/subscriptions/`) and its usage windows. `gateway check` reports each login's state.
  Nothing serves requests through a subscription yet (next phases).
- `gateway serve` also writes its log to `<data-dir>/logs/gateway-YYYY-MM-DD.log`, the same lines
  the window shows, so warnings are kept. A new file each UTC day and at 10 MB; files older than 14
  days, and the oldest beyond 50 MB in total, are deleted. `[gateway] log_file = false` turns it off.

## [0.9.0] - 2026-12-12
The gateway now records why an agent failed.

### Added
- The outcome log records why a turn's first failed agent attempt failed, in a new `failure` field
  holding a fixed code (`rate_limit`, `auth`, `process_exited`, …), never the agent's or provider's
  text. The serve log warns with the same code.

## [0.8.2] - 2026-11-13
A fix found by the P7 live gate.

### Fixed
- The router could pick the `fake` test agent on its own: a failed Pi turn escalated to it, the
  conversation stayed pinned to it, and a new conversation could get it as "first available".
  `fake` is now used only when a request names it (`orion/fake`) or it is the profile's only
  allowed agent.

## [0.8.1] - 2026-11-12
A fix found by the P4a live check.

### Fixed
- AGY was told "YOUR tools: you have none in this session" under every policy, so it often refused
  reads the policy allows. The protocol prompt now names AGY's own tools by policy (`read-only`:
  file reading, file search, web search; `all` adds file editing; `unrestricted` adds commands).

## [0.8.0] - 2026-11-12
The models passthrough (Phase P5): any OpenAI-compatible provider behind the gateway, with
key rotation and a fallback chain. Tested live against Mistral, Gemini and OpenRouter.

### Added
- `[models.<name>]` upstreams (`base_url`, `keys`, optional fixed `models`). A request for
  `<name>/<id>` goes to that provider's `/chat/completions` with the body unchanged except the
  model name, and the reply streams back unchanged (status, body, headers minus hop-by-hop ones).
- Key sources `!command`, `env:NAME` and `dotenv:<path>#NAME`, resolved on every request. On a
  401, 403 or 429 before any byte, one retry with the next key.
- `[chains.<name>]`: a list of passthrough models tried in order. It moves on after a 401, 402,
  403, 404, 408, 429, a 5xx or an unreachable provider, never after a byte was relayed. A provider
  that returned 429 or 402 is skipped for `cooldown_seconds` (default 60).
- Every passthrough reply carries `x-gateway-upstream: <upstream>/<id>`.
- A profile's `models` allowlist (`<name>/*`, an exact id, or a chain name). Anything else gets the
  usual unknown-model 404.
- `/models` lists the allowed upstream models and chains, cached for 5 minutes per provider. The
  fetch is shared, and a failed fetch isn't retried for 30 s.
- Pi on a built-in provider (`mistral`, `google`, `openrouter`, …) with `[agents.pi] key`.
- `check` lists the upstreams and resolves each key without printing it. `init`'s template has
  commented examples for Mistral, Gemini, OpenRouter, Ollama cloud and Ollama local.
- HTTPS upstreams (reqwest's `native-tls`, Windows SChannel).

### Security
- Only `content-type`, `accept` and the provider's own key are sent upstream, never the gateway
  token. Keys never appear in logs, errors, `Debug` output or `check`.
- Upstream redirects are relayed, not followed. Plain `http` is refused off loopback.
- A body with `model` twice is refused.

## [0.7.0] - 2026-11-12
The outcome log (Phase P6): one JSON line per turn, so routing can later be tuned from
evidence. Clients see no change.

### Added
- `<data-dir>/logs/outcomes-YYYY-MM-DD.jsonl` (UTC date): one record for each turn that reached
  routing. Each record holds the time, the profile, a hashed conversation id, the branch and turn,
  the route (agent, reason, moved pin, override), the fallback agent, the agent that answered and
  its generation, delta or rebuilt history, latency and time to first byte, usage, the result
  (`text`, `tool_calls`, `error`, `cancelled`, `superseded`) with the gateway's error code, whether
  a repair turn ran, the tool-call count, streaming, and the request's media kinds.
- `[gateway] outcome_log` (default `true`).
- One writer task appends every record. A full queue or an I/O error drops the record and warns
  once, and never fails or slows a turn. A torn last line from a crash is trimmed before the next
  write, and a removed `logs/` folder is recreated.

### Security
- The log never stores message content, tool names or arguments, the system prompt, the raw
  conversation key or header value, permission paths, agent error text, tokens or keys.

### Known limits
- `turn` restarts when an idle conversation expires; records still queued at shutdown are lost.

## [0.6.0] - 2026-11-12
Profile commands: client profiles can be added, listed, removed and given a new token from
the command line, instead of by hand-editing `gateway.toml`.

### Added
- `gateway profile add <name>`, with `--from <profile>` (copies everything but the token),
  `--policy`, `--agents`, `--default-agent`, `--workspace` (repeatable) and `--conversation-key`.
  It creates a new random token, which it never prints; `gateway token <name>` gets it.
- `gateway profile list`: each profile's policy, agents, default agent, conversation keying and
  workspace count. Never tokens.
- `gateway profile remove <name>` (refuses to remove the last profile).
- `gateway profile rotate <name>`: a new token for that profile.
- Every edit is checked by the config loader (and, for `--workspace`, by `serve`'s overlap check)
  before the file is replaced through a temp file and a rename. A refused edit leaves the file
  unchanged. Comments, layout, CRLF line endings and a UTF-8 BOM are kept. `serve` reads the
  config only at start, so each command reminds you to restart it.
- `gateway init` mentions `gateway profile add` in its next steps (on stderr).

### Changed
- New dependency: `toml_edit` (its own dependencies were already in the tree).

## [0.5.0] - 2026-11-12
Claude Code, the third real agent (Phase P4b). `orion/claude` answers through the Claude Code
harness over stream-json, and the router and the fallback agent pick it like the others.

### Added
- The Claude adapter (`transport = "claude-stream-json"`), which runs `claude -p` over stream-json.
  `[agents.claude]` has `command` (default `claude`), `profile_dir` (default
  `<data-dir>/engines/claude`, logged in once by the user), `model` (passed as `--model`),
  `capabilities` (default `input = ["text", "image", "file"]`, `context_tokens = 200000`) and
  `recycle_after_turns` (default 20). `serve` registers it, `gateway check` reports its health (the
  login file must exist; it is never read), and `gateway init`'s example has an `[agents.claude]`
  block.
- Images and PDF `file` parts in the newest user message reach Claude as image and document
  blocks. A `file` part must be a base64 `data:` URL of a PDF, or it is a 400 `unsupported_content`.
- A Claude reply marked `is_error` is an agent error: none of its text reaches the client, so it
  can fall back to another agent.

### Security
- Every Claude permission prompt is answered through the policy engine, by tool, with the paths
  from its input. Writes to `.claude/` and `.mcp.json` are refused under `all`. Unknown tools and
  requests that can't be read are denied.
- Claude runs with `--restricted` under `none`, `read-only` and `all`, so a workspace's
  `.claude/settings.json` hooks, permissions and MCP servers never load and `CLAUDE.md` is ignored.
  Under `none` this flag was missing from the launch plan. Claude wasn't wired in before this
  release, so no released version was affected.
- Each agent process (Pi, AGY and Claude) now runs in its own Windows job object, so stopping or
  killing an agent also ends every process it started.
- A sub-agent's streamed text is never passed to the client as Claude's reply.

### Known limits
- Whether Claude is logged in shows only on the first turn, which then falls back to another agent.
- A clean context for Claude means a restart.

## [0.4.0] - 2026-11-12
The router and the second real agent: AGY, over its ACP mode (Phase P4a). The gateway now
picks the agent for each turn, refuses media an agent can't take, and falls back to another agent
when the first fails before any text reached the client. The Claude adapter comes in P4b.

### Added
- The router: an `orion/<agent>` override wins; otherwise the pinned agent is kept while it is
  allowed, healthy, takes the request's media and has room for it (`context_tokens`, estimated as
  characters / 4); then `default_agent`, then the first allowed agent that passes. Health is cached
  per agent for 30 s. With no agent left the reply is 503 `no_agent_available` with each agent's
  reason. A profile with one usable agent behaves as before.
- Input modalities: `capabilities.input` in `[agents.<name>]`, a list of `text`, `image`, `audio`
  and `file` (defaults: AGY `["text", "image"]`, Pi `["text"]`). `vision = true` stays accepted as
  shorthand for adding `image`; setting both is a config error. `gateway check` prints each agent's
  list.
- Requests accept OpenAI's `input_audio` and `file` content parts. An image, audio or file part
  that the named agent, or every allowed agent, can't take answers 400 `unsupported_content`, naming
  the agents that can.
- The fallback agent: a failed start, or an agent error before the first content byte, marks the
  agent unhealthy and runs the turn once on the next agent the router picks, with the history
  rebuilt; the pin moves to it. Never for an override, a client error, cancel, a superseded turn,
  the deadline or a full cap (`no_agent_slot`). Logged at `info`.
- The AGY adapter (`transport = "agy-acp"`), a hand-written ACP (JSON-RPC) client over `agy acp`.
  `[agents.agy]`: `command` (default `agy`), `profile_dir` (default `<data-dir>/engines/agy`),
  `model` (an AGY model id, applied with `session/set_model`), `capabilities` (`context_tokens`
  default 1,000,000) and `recycle_after_turns` (default 20). `serve` registers it, `gateway check`
  reports its health, and `gateway init`'s example has an `[agents.agy]` block.
- Images in the newest user message reach AGY as image blocks (`data:` URLs only).

### Security
- Under `none`, `read-only` and `all`, AGY runs in an empty private folder
  (`<data-dir>/work/agy-<id>/`, removed at stop, even after a stalled start), so it loads no
  workspace rules files and every file access is a permission request that the policy engine
  answers, by the option's kind. Paths that are relative, missing or disagree are refused. The
  workspace is AGY's folder only under `unrestricted`, which also passes
  `--dangerously-skip-permissions`. One AGY process never serves two policies or directory sets.
- A failed AGY model call (a `⚠` notice, or a turn that ends without `usage`) is an agent error;
  none of its text reaches the client.

### Changed
- A remote `http(s)` image URL answers 400 `unsupported_content` (the gateway doesn't fetch URLs).
- An unknown content part `type` answers 400 `unsupported_content` naming the type.

### Known limits
- AGY's web search can't be blocked, even under `none` (AGY never asks permission for it).
- A failed AGY login can't be detected by `gateway check` (AGY's login is tied to the Windows user).

## [0.3.3] - 2026-11-11
A fix for Pi failing to start when an extension is both installed in its profile and named in the
config.

### Fixed
- With `[agents.pi] load_profile_extensions = true`, an `npm:` extension that is already installed
  in Pi's profile (`<profile_dir>/npm/node_modules/<package>`) is no longer also passed with `-e`.
  Pi used to load both copies and exit at start with a tool-registration conflict. Names that
  don't follow npm's name rules are passed to Pi unchanged.

## [0.3.2] - 2026-11-10
Compatibility patch for modern OpenAI client applications that send
system instructions using OpenAI's `developer` role.

### Added
- OpenAI `developer` role support across `/v1/chat/completions`:
  - Request validation whitelists `developer` alongside `system`, `user`, `assistant`, and `tool`.
  - System prompt extraction resolves instructions from `system` or `developer` role messages.
  - Conversation keying treats `developer` role text as system prompt in conversation hash calculation.
  - History delivery and handoff prompt rendering treat `developer` messages as system instructions rather than user/assistant turns.
- Contract test coverage in `tests/chat.rs`, `tests/keying.rs`, and `tests/handoff.rs`.

## [0.3.1] - 2026-11-10
Pi extensions and multi-provider preservation (Phase P3b). Allows Pi sessions to load
custom or default extensions (such as `pi-antigravity`) and preserves non-Ollama / extension-managed
OAuth and API credentials in `models.json`.

### Added
- Extension loading configuration:
  - `load_profile_extensions: bool` in `[agents.pi]` (Option A, defaults to `false`). When `true`,
    Pi launches with `--no-approve` to enable profile extensions in headless mode while omitting
    `--no-extensions`.
  - `extensions: Vec<String>` in `[agents.pi]` (Option B, defaults to `[]`). Explicit extension
    specifiers passed as `-e <ext>` to Pi.
  - `pi_extensions: Vec<String>` in `[profiles.<name>]` (Option B, defaults to `[]`). Threaded
    through `Supervisor::register_profile_extensions` and `SessionSpec.extensions`, appending
    profile-specific `-e <ext>` flags when Pi sessions start.
- Multi-provider preservation: `write_profile_files` writes `"providers": {}` when `provider != "ollama"`
  and `!has_key`, preserving extension-provided or built-in OAuth providers (such as `antigravity`)
  from being overwritten by an Ollama baseUrl.
- Live integration test `test_live_antigravity_extension_if_configured` in `tests/pi_live.rs`.
- Flag deduplication: `PiAdapter::start` deduplicates `-e` flags while preserving first-seen order.

### Fixed
- Hardened credential file preservation tests in `tests/pi_adapter.rs` to assert `antigravity-accounts.json`
  and `models-store.json` remain unchanged alongside `auth.json`.
- `get_live_antigravity_agent_dir` checks `%LOCALAPPDATA%/gateway/engines/pi` before user home.

## [0.3.0] - 2026-11-09
Real agent processes, starting with Pi over its rpc mode. `orion/pi` now answers through the Pi
harness. Claude and AGY come in P4; until then the gateway has no router and Pi gets no tools of
its own unless the policy is `unrestricted`.

### Added
- The Pi adapter (`transport = "pi-rpc"`). The gateway starts Pi with `--mode rpc`, waits for
  `get_state`, sends each turn as one `prompt`, streams its text, and ends the turn at
  `agent_settled`. It cancels with Pi's `abort`, gives a session a clean context with
  `new_session` (restarting the process if that is refused or times out), and stops Pi by closing
  stdin, killing it after 2 s.
- `[agents.<name>]` config: `command`, `transport`, `profile_dir`, `provider`, `model`,
  `key_command`, `capabilities`, `confines_paths` and `recycle_after_turns`. Every agent in a
  profile's `allowed_agents` except `fake` needs an entry with a known transport, or the config
  fails to load.
- Pi's profile: at each start the gateway writes `models.json` and an empty `mcp.json` into
  `profile_dir` (default `<data-dir>/engines/pi`) and leaves every other file there alone.
- `key_command`: the gateway runs it once per Pi start, one at a time, with a 30 s timeout, and
  passes the key to Pi in `GATEWAY_PROVIDER_KEY`. A `.js` command runs with `node`; empty output
  is an error.
- `gateway check` reports Pi's health (`node`, Pi's `cli.js`, the profile folder, the key
  command), and reports Pi unhealthy when there is no `[agents.pi]`.
- `gateway init` adds a commented `[agents.pi]` example.
- `info` logs for each session's start and stop (agent, generation, PID, time taken).

### Changed
- A turn that fails inside the agent (Pi's `stopReason: "error"`, or a line that isn't JSON)
  now fails the request: a 5xx `agent_error`, or an `error` chunk then `[DONE]` when streaming.
- `serve` takes `<data-dir>/gateway.lock` before it binds the port. A second gateway on the same
  data folder refuses to start and names the PID that holds it; a stale lock is taken over.
- At start, `serve` deletes the folders under `<data-dir>/work/` left by a crash, without
  following links or junctions.

### Security
- Agents start from an environment allowlist (`PATH`, `SystemRoot`, `SystemDrive`, `COMSPEC`,
  `PATHEXT`, `TEMP`, `TMP`, `NUMBER_OF_PROCESSORS`, plus the agent's own variables), never from
  the gateway's environment.
- `serve` puts itself in a Windows job object that kills every agent when the gateway exits,
  even after a crash.
- Keys are never logged, and neither are prompts, replies, rpc payloads or agent stderr text.

## [0.2.0] - 2026-11-08
Conversations, per-client tool policy, tool calls and the agent supervisor, still answered by the
built-in fake agent. Real agent processes come in P3.

### Added
- Conversations: each request gets a conversation key, either a hash of the system prompt, the first
  user message, the tool names and `max_tokens`, or a client header (`conversation_key`). Up to 4
  branches per conversation. A resident session gets only the new messages (a delta). A new or
  rewritten branch gets a rebuilt handoff instead: focused by default, within 40% of the agent's
  context, and the full transcript only when it is small.
- Busy branches: a client retry cancels the turn in flight and is served after it drains; a
  message that extends the turn in flight queues behind it; a fifth branch while all four are busy
  answers 503 `conversation_busy`. A turn replaced by a retry ends with a `superseded` error (an
  error chunk and `[DONE]` when streaming, 409 otherwise).
- Tool policy per profile (`tool_policy`: `none`, `read-only`, `all`, `unrestricted`), narrowed
  per request with the `X-Gateway-Tool-Policy` header (it can never widen the profile's policy);
  `workspace_dirs` and `default_workspace`, with work folders under `<data-dir>/work/`.
- Client tool calls through a protocol prompt: replies are checked against each tool's JSON Schema,
  with one repair turn. Invalid `tools` or `tool_choice` answer 400.
- The supervisor: a cap on resident agents (`max_resident_agents`), a slot wait, idle eviction and
  unload, a start timeout and a cancel grace (`slot_wait_seconds`, `evict_prefer_idle_seconds`,
  `idle_stop_seconds`, `conversation_idle_seconds`, `start_timeout_seconds`,
  `cancel_grace_seconds`), and a deadline per request (`deadline_seconds`).
- `[gateway] model_name`, which sets the model name clients see (default `orion`).
- `default_agent` per profile.
- `gateway serve --data-dir`.
- `gateway ask --model` and `gateway ask --policy`.

### Changed
- A streaming request gets its headers and keepalives at once, even while it is queued or waiting
  for an agent slot. An error after that point (for example `no_agent_slot`) arrives as an error
  chunk, then `[DONE]`.

### Security
- Workspace paths are canonicalised. The policy engine rejects anything outside the allowed
  folders: relative paths, `..`, device, UNC and ADS paths, junctions that lead out, and names with
  a trailing dot or space. Folders are named by a hash of the conversation key, never by client
  text.

## [0.1.0] - 2026-11-07
First release: the OpenAI-compatible API layer, answered by a built-in fake agent. No real agents,
conversations, routing or tool policy yet (later phases).

### Added
- `gateway init`: writes a config file with two profiles, `zephium` and `cli`, each with its own
  random token. It never overwrites an existing file and prints no token.
- `gateway token <profile>`: copies a profile's token to the clipboard; `--show` prints it.
- `gateway serve`: serves on a loopback address only (`127.0.0.1`, `::1` or `localhost`).
- `gateway ask`: a built-in test client that sends one prompt and prints the reply. Flags include
  `--no-stream`, `--json` and `--client-tool`. It exits 1 when the reply carries an error.
- `GET /v1/models` (and `/models`): lists `orion`, `orion/<agent>` and the profile's aliases.
- `POST /v1/chat/completions` (and `/chat/completions`), streaming and non-streaming: text is
  streamed as the agent produces it, client tool calls come back in OpenAI format, and every stream
  ends with a `finish_reason` chunk, then `[DONE]`. Keepalive comments run until the end.
- The usage chunk, sent only when the request sets `stream_options.include_usage`.
- Per-profile settings: `allowed_agents`, `aliases`, `keepalive_seconds` (or `keepalive_ms`),
  `stream_default`; server settings `bind`, `port`, `body_limit_mb`.
- Limits: 64 tool calls, 2 MiB of tool-call arguments in total per turn, 2 MiB of text.
- Request validation: roles `system`, `user`, `assistant` and `tool` only; a `tool` message needs a
  `tool_call_id`; content parts `text` and `image_url` only.
- A client disconnect cancels the agent's turn and stops it.

### Security
- Bearer-token auth per profile, compared in constant time; the `Bearer` scheme is matched in any
  case. Every path, including unknown ones, answers 401 before 404 or 405.
- Tokens never appear in logs, `Debug` output or error messages; a malformed config file reports
  only the line and column, never the line's text.
