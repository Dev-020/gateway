# Using the gateway

Setup, then every feature and setting, for `v0.19.0`. Every command is Git Bash. What the gateway
is: [`README.md`](../README.md). How it works inside: [`ARCHITECTURE.md`](../ARCHITECTURE.md).

Contents: [Build](#1-build) · [First run](#2-first-run) · [Agents](#3-agents) ·
[Clients and profiles](#4-clients-and-profiles) · [Config commands](#5-config-commands) ·
[Routing](#6-routing-fallback-and-cooldowns) · [Passthrough](#7-passthrough-models-and-chains) ·
[Subscriptions](#8-subscriptions) · [Dashboard](#9-dashboard-and-traffic-capture) ·
[Logs](#10-logs) · [API](#11-api) · [Settings](#12-settings) · [Commands](#13-command-reference) ·
[Troubleshooting](#14-troubleshooting)

## 1. Build

In a checkout of this repository:

```bash
cargo build --release
G=./target/release/gateway.exe    # or put target/release on PATH and use `gateway`
$G --version
```

The examples below use `$G`. Set it again in each new terminal.

## 2. First run

```bash
$G init                 # writes %APPDATA%/gateway/gateway.toml with profiles `cli` and `zephium`
$G check                # validates the config, prints upstreams, subscriptions and agent health
$G serve                # http://127.0.0.1:8791 ; leave it running
```

In a second terminal:

```bash
$G ask --model orion/fake "hello"      # echo: hello
```

- `init` never overwrites an existing file and prints no token. Both profiles start with only the
  `fake` test agent; `cli` has `tool_policy = "all"`, `zephium` is `read-only`.
- `serve` reads the config only at start. **Restart it after any change.**
- Stop `serve` with Ctrl-C. Stopping it also ends every agent process.
- One `serve` per data folder: a second one refuses to start and names the first one's PID.

## 3. Agents

`check` shows each agent's health. An agent answers only when it has an `[agents.<name>]` entry and
a profile lists it in `allowed_agents`. The gateway gives each agent its own profile folder under
`<data-dir>/engines/`, so your own agent settings, rules and extensions are not loaded.

The data folder is `%LOCALAPPDATA%/gateway` unless you set `data_dir` or pass `--data-dir`.

### Claude Code

Needs `claude` on `PATH`. Log in once inside the gateway's profile folder:

```bash
CLAUDE_CONFIG_DIR="$LOCALAPPDATA/gateway/engines/claude" claude    # type /login, then exit
$G agent set claude --model claude-sonnet-5-5     # creates [agents.claude]
$G profile set cli --agents claude --default-agent claude
```

Takes text, images and PDF files. `check` reports it unhealthy until that folder holds a login.

### AGY (Antigravity CLI)

Needs `agy` on `PATH`, logged in as you normally do: AGY's login belongs to your Windows user, not
to its profile folder, so `check` cannot tell whether it is logged in.

```bash
$G agent set agy --model gemini-3.8-flash-medium  # creates [agents.agy]
$G profile set cli --agents claude,agy --default-agent agy   # name only agents you configured
```

Takes text and images (`data:` URLs only).

### Pi

Needs Pi installed with npm (`npm i -g @earendil-works/pi-coding-agent`) and `node`. It also needs a
model provider and, usually, a key:

```bash
$G agent set pi --provider openrouter --model openrouter/free --key env:OPENROUTER_API_KEY
$G profile set cli --agents claude,agy,pi        # name only agents you configured
```

- `--key` takes `env:<NAME>`, `dotenv:<path>#<NAME>` or `!<program>` ([key sources](#key-sources)).
- With no `provider`, Pi uses `ollama`, which means **Ollama Cloud** (`https://ollama.com/v1`), with
  model `gemma4:31b-cloud`. Any other provider needs `model`.
- The gateway writes `models.json` and `mcp.json` in Pi's profile folder at each start and leaves
  every other file alone. Your `~/.pi` is not used.
- Extensions are off unless you set `load_profile_extensions = true` or list them in `extensions`
  (in `[agents.pi]`) or `pi_extensions` (in a profile).
- Takes text only; set `capabilities.input` if your model takes more.

### What an agent may do (tool policy)

A profile's `tool_policy` is the ceiling. Paths are limited to the profile's
[folders](#folders).

| Policy | Claude | AGY | Pi |
|---|---|---|---|
| `none` (default) | no tools | every request refused (web search cannot be blocked) | no tools |
| `read-only` | read and search files, web search and fetch | the same | no tools |
| `all` | the above plus edit and write; no shell | the above plus edit, delete, move; no shell | no tools |
| `unrestricted` | every tool, any path, no permission checks | the same | every tool |

Pi gets no tools below `unrestricted` because it cannot be confined to folders (leave
`confines_paths` at `false`). Under `all`, changes under `.git`, `.claude`, `.gemini`, `.pi`,
`.agents`, `.vscode` or `.idea`, and to `.mcp.json`, `.gitmodules` or `.gitattributes`, are refused.

**Client tools** (the `tools` in your request) work with every agent at every policy: the agent
answers with `tool_calls` and the client runs them.

## 4. Clients and profiles

Any tool that takes an OpenAI base URL works:

- **Base URL:** `http://127.0.0.1:8791/v1`
- **API key:** the profile's token (`$G token <profile>` copies it to the clipboard)
- **Model:** `orion` (the gateway picks the agent), `orion/claude`, `orion/agy` or `orion/pi` to
  name one, or a passthrough, subscription, chain or alias name

Each profile is one client. Its token picks the profile, and the profile sets what the client may
reach, the tool policy, folders, deadline, keepalives and how conversations are told apart.

```bash
$G profile add editor --policy read-only --agents claude,agy --default-agent claude
$G profile add editor2 --from editor --workspace C:/path/to/project
$G profile list                  # name, policy, agents, default agent, keying, workspace count
$G profile show editor           # all settings, never the token
$G profile set editor --policy all --add-model 'openrouter/*' --alias fast=openrouter/openrouter/free
$G token editor --show           # print the token (`add` never prints it)
$G profile rotate editor         # a new token; the old one gets 401 after a restart
$G profile remove editor2        # the last profile can't be removed
```

(The `openrouter` upstream must exist first: [section 7](#7-passthrough-models-and-chains).)

- Profile names are `[a-z0-9][a-z0-9_-]{0,31}`.
- `set` prints one line for each thing a change newly lets the profile reach.

### Smoke tests

```bash
$G ask "What is 2 + 2? Reply with just the number."               # streams: 4
$G ask --no-stream --client-tool get_weather "Weather in Manila? Use the tool."
# {"id":"call_...","type":"function","function":{"name":"get_weather","arguments":"{}"}}

TOKEN=$($G token cli --show)
curl -s http://127.0.0.1:8791/v1/chat/completions \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"model":"orion","stream":false,"messages":[{"role":"user","content":"Say hi"}]}'
```

`ask` sends one message and authenticates as profile `cli` unless you pass `--profile`. It is a
one-shot prompt, not a chat.

### Folders

`workspace_dirs` lists the folders a profile's agents may use; the first is where they work. With
none, `default_workspace = "empty"` (the default) gives each conversation an empty folder under
`<data-dir>/work/`, and `"gateway"` uses the folder `serve` was started in. A folder that overlaps
the data folder, `%APPDATA%/gateway` or the config's folder is refused.

AGY under `none`, `read-only` and `all` starts in an empty private folder and asks permission for
each file, so it does not load rules files from your project.

### Conversations

The client sends the whole history with each request, as usual. The gateway keeps each conversation
on the same agent and sends a resident session only the new messages. `conversation_key` decides
what counts as the same conversation:

- `hash` (default): the system prompt, first user message, tool names and `max_tokens`
- `user-field`: the request's `user` field
- `header:<name>`: the value of that request header

Conversations are kept in memory and expire after 30 idle minutes. After a restart or an expiry the
agent gets the history rebuilt from the request.

## 5. Config commands

These edit `gateway.toml` for you. Each keeps your comments and layout, checks the result with the
real loader before replacing the file, keeps the previous file as `gateway.toml.bak`, and never
prints a token or key. A refused command leaves the file unchanged, and one that changes nothing
prints `Nothing changed.` and writes neither file.

```bash
$G agent list
$G agent set claude --model claude-sonnet-5-5   # creates the table for claude, agy or pi
$G agent remove claude                          # refused while a profile or alias uses it

$G upstream add openrouter --base-url https://openrouter.ai/api/v1 --key env:OPENROUTER_API_KEY
$G upstream add mistral --base-url https://api.mistral.ai/v1 --key env:MISTRAL_API_KEY
$G upstream list
$G upstream remove openrouter                   # refused while a chain, profile or alias uses it

$G chain set free openrouter/openrouter/free mistral/ministral-8b-latest --cooldown 60 --allow cli
$G chain list
$G chain remove free                            # refused while a profile or alias uses it

$G sub add anthropic --type anthropic
$G sub remove anthropic                         # refused while in use or logged in
```

- `agent set` takes `--provider`, `--model`, `--key`, `--profile-dir` and
  `--load-profile-extensions true|false`.
- A literal key is refused without being echoed, and so is a `base_url` with a user name or
  password in it.
- Removing something still in use is refused and names every user.

No command edits `[server]`, `[gateway]` or `[dashboard]`, or a profile's `keepalive_seconds`,
`stream_default`, `default_workspace` or `pi_extensions`: edit the file for those.

## 6. Routing, fallback and cooldowns

For `orion`, the gateway picks an agent in this order:

1. A named agent (`orion/<agent>`) wins.
2. Otherwise the conversation stays on its current agent while that agent is allowed, healthy, not
   cooling down, takes the request's media and has room for its size.
3. Otherwise `default_agent`, then the first of `allowed_agents` that passes the same checks.

The `fake` test agent is used only when named or when it is the profile's only agent.

**Fallback.** If an agent fails to start, or fails before any text reached the client, the turn runs
once on the next agent with the history rebuilt. A named agent is never swapped.

**Cooldown.** In a profile with two or more real agents, a failed agent is set aside for a time that
depends on the failure and doubles each time it keeps failing:

| Failure | First | Longest |
|---|---|---|
| `quota` | 15 min | 2 h |
| `auth` | 5 min | 1 h |
| `rate_limit` | 1 min | 30 min |
| `provider_error`, `network`, `process_exited`, `start_failed`, `start_timeout` | 1 min | 10 min |
| `other` | 1 min | 5 min |

`context_length` and `tool_call_malformed` do not cool. When a cooldown ends, one trial request
tries the agent; one success clears it. A cooldown never refuses a request by itself: if every agent
is cooling, the one ending soonest is tried, and `orion/<agent>` is never blocked. Cooldowns survive
restarts (`<data-dir>/agent-cooldowns.json`; delete it to clear them) and `check` lists them.

`[gateway] agent_cooldown = false` replaces this with a fixed 30 s mark.
`agent_cooldown_max_seconds` (7200) caps every cooldown.

## 7. Passthrough models and chains

Any OpenAI-compatible provider can sit behind the gateway. A request for `<upstream>/<id>` goes to
that provider with only the model name changed, and the reply comes back unchanged. No agent is
involved and the tool policy does not apply.

```toml
[models.openrouter]
base_url = "https://openrouter.ai/api/v1"
keys = ["dotenv:C:/path/to/.env#OPENROUTER_0", "dotenv:C:/path/to/.env#OPENROUTER_1"]

[models.mistral]
base_url = "https://api.mistral.ai/v1"
keys = ["dotenv:C:/path/to/.env#MISTRAL_0"]

[chains.free]                       # tried in order
models = ["openrouter/openrouter/free", "mistral/ministral-8b-latest"]
cooldown_seconds = 60               # skip a provider this long after a 429 or 402

[profiles.cli]
models = ["openrouter/*", "mistral/*", "free"]   # add to your profile: what it may reach
```

- `base_url` must be `https`, or `http` on a loopback address.
- A profile lists exact ids, `<upstream>/*` or chain names. A chain also needs each of its entries
  allowed. Anything else answers 404 `model_not_found`.
- A fixed `models = [...]` on an upstream replaces asking it for its list.
- On a 401, 403 or 429 before any reply byte, the next key is tried once. Free tiers usually count
  per account, so more keys help only if they are from different accounts.
- A chain moves on after a 401, 402, 403, 404, 408, 429, a 5xx, an unreachable provider or a key
  that cannot be resolved, never after a reply byte was sent. A 400, 413 or 422 is returned as is.
- The reply header `x-gateway-upstream` says which provider and model answered.
- A conversation holding Gemini tool calls may fail on another provider in a chain.

Aliases give a model another name, for example `$G profile set cli --alias gpt-4o=free`.

### Key sources

Used by `[models.*] keys` and `[agents.pi] key`. Read each time they are needed, so a changed file or
program output needs no restart.

| Form | Meaning |
|---|---|
| `env:<NAME>` | a variable in the environment of `serve` |
| `dotenv:<path>#<NAME>` | a `NAME=value` line in a file |
| `!<program>` | run a program or `.js` script (with `node`) and use what it prints |

`!<program>` takes **no arguments**: the whole text after `!` is the program's name or path. It runs
with a minimal environment (`PATH`, `SystemRoot`, `SystemDrive`, `COMSPEC`, `PATHEXT`, `TEMP`,
`TMP`, `NUMBER_OF_PROCESSORS`; no `APPDATA` or `USERPROFILE`), with a 30 s limit.

`check` says whether each upstream key resolves, without printing it.

## 8. Subscriptions

A subscription entry calls a Claude or Antigravity (Google) subscription directly, with the
gateway's own sign-in. It is separate from the agents and never answers an `orion` request. Any
number of entries of either type may exist; each has its own login.

```toml
[subscriptions.anthropic]
type = "anthropic"
thinking = "expose"       # "expose" (default: reasoning_content) or "omit"

[subscriptions.antigravity]
type = "antigravity"
models = ["gemini-3-flash"]     # optional: narrow the listed models

[profiles.cli]
subscriptions = ["anthropic/*", "antigravity/*"]
```

```bash
$G sub add anthropic --type anthropic     # or write the table as above
$G profile set cli --add-subscription 'anthropic/*'
$G sub login anthropic                    # opens the browser
$G sub status
$G usage                                  # quota windows; --json for JSON
$G sub logout anthropic
```

Restart `serve`, then ask for `<name>/<model>`; `GET /v1/models` lists them.

- **Names** are `[a-z0-9][a-z0-9-]*`, not a Windows device name, and unlike every upstream, chain,
  agent and the gateway's model name.
- **Login** listens on `http://localhost:53692/callback` (Anthropic) or
  `http://localhost:51121/oauth-callback` (Antigravity), or another port if busy.
- **`--headless`** prints the sign-in URL for a browser elsewhere. For Anthropic, paste the
  `code#state` shown. For Antigravity, paste the full redirected URL from the address bar, or its
  `code` value.
- **Tokens** are kept in `<data-dir>/subscriptions/`, restricted to your user. An agent running as
  you with `all` or `unrestricted` could still read them: the gateway's own path checks refuse the
  folder, the operating system does not.
- **Unverified Google account:** login prints a verification link once, and `sub status` shows
  `not eligible: verification required`. Verify with Google, then log in again.
- **`temperature` and `top_p`** are not sent to Anthropic models (the serve log warns). Antigravity
  gets both.
- **Antigravity images** must be `data:` URLs.
- **Antigravity tool call ids** are long and carry a signature after `~`. Send `tool_calls[].id`
  back unchanged. When a conversation then moves to another provider, the gateway shortens them on
  the way out.

### Reasoning effort

On Claude subscription models, effort can be set in two ways:

1. **The app's `reasoning_effort` field** in the chat completion request. Accepted values (exact
   lower case): `low`, `medium`, `high`, `xhigh`, `max`, plus `none`, `minimal` and `off` (all sent
   as `low`). Absent, `null` or `""` counts as not set. Any other value returns HTTP 400.
2. **A level id** (`<subscription>/<model>-<low|medium|high|xhigh|max>`), added as an exact entry
   in the profile's `subscriptions` list:

   ```toml
   [profiles.cli]
   subscriptions = ["anthropic/*", "anthropic/claude-opus-5-5-high", "anthropic/claude-opus-5-5-low"]
   ```

   Wildcards such as `anthropic/*` list plain model ids only, so `/v1/models` stays short. Exact
   level ids are listed right after the subscription's plain ids in the profile's order. A real model
   id from the provider always wins over a level-id split. A level the model lacks steps down to the
   highest supported level not above it (or the lowest above if none). On a model with no effort
   setting, a level id returns 404.

**Which wins:** the app's `reasoning_effort` always wins over a level in the model id. Listing only
`-low` in a profile does **not** cap what an app may ask for on Claude subscriptions: an app can
still send `reasoning_effort: "max"` to it.

**Apps with a reasoning switch:** once you mark a model as a reasoning model in some apps, they send
`reasoning_effort: "medium"` by default even when you did not pick a level. That overrides `-high`
or `-max` in the model id. Leave that switch off for level ids you want to fix at a specific level.

On Antigravity models whose ids already carry a level (`-low`, `-medium`, `-high`, `-xhigh`,
`-max`), sending `reasoning_effort` switches to the nearest matching sibling id that is both in the
provider's model list and allowed by the profile (stepping down first, then up). So on Antigravity
the profile's allowlist does cap the reachable level.

The traffic log and the dashboard's request view show the effort sent and where it came from (for
example `Effort: medium, from the app (the model id said high)`).

### Subscription errors

The body is the OpenAI error shape, with `x-gateway-upstream: <name>/<model>`.

| Condition | Status | `error.code` |
|---|---|---|
| Not logged in, or the login was revoked | 502 | `subscription_not_logged_in` |
| Account not eligible (Antigravity) | 502 | `subscription_not_eligible` |
| The provider refuses the token | 502 | `upstream_auth` |
| Unknown model, or not allowed by the profile | 404 | `model_not_found` |
| Rate limit (with `retry-after`) | 429 | `rate_limit_exceeded` |
| Network failure or timeout | 502 | `upstream_unavailable` |
| Antigravity rejects the request | 400 | `upstream_bad_request` |
| Other provider errors | the provider's | its error type, or `upstream_error` |

### Mixed chains

A chain's entries may be passthrough models, subscription models or both:

```toml
[chains.smart]
models = ["antigravity/gemini-3-flash", "anthropic/claude-sonnet-5-5", "openrouter/openrouter/free"]

[profiles.cli]
models = ["smart", "openrouter/*"]
subscriptions = ["antigravity/*", "anthropic/*"]
```

A subscription that is not logged in or not eligible is skipped. After a 429 or 402, a subscription
entry is skipped for the longer of `cooldown_seconds` and the provider's reset time, up to 1 hour.

An alias named `orion` or `orion/...` cannot point at a subscription model or at a chain that has
one.

## 9. Dashboard and traffic capture

A local monitoring web page on loopback, off by default.

```toml
[dashboard]
enabled = true           # serve /dashboard (default false)
capture = false          # store requests and replies under <data-dir>/traffic/ (default false)
capture_upstream = true  # also store what went to each agent and provider, when capture is on
keep_days = 3            # UTC days of traffic kept
max_mb = 200             # size limit of the traffic folder
```

Restart `serve`, then:

```bash
$G dashboard          # opens the browser, already signed in
$G dashboard --show   # prints the signed-in URL instead; it holds the dashboard's token
```

- **Views:** **Now** (requests in flight, agent sessions, queues, cooldowns), **Traffic** (needs
  `capture = true`: each request and reply, each try at an agent or provider, with filters) and
  **Health** (version, agents, subscription quota, upstreams, recent failures, disk and memory). It
  refreshes every 2 seconds. Polling reads local state only and changes nothing.
- **Quota Refresh:** the **Refresh** button on **Health** (**Subscriptions and quota windows**,
  hidden when no subscription is configured) calls `POST /dashboard/api/usage/refresh`. It asks
  each logged-in subscription provider for live quota figures and saves them; asking a provider may
  renew an expired sign-in token. Only one run is allowed at a time, and starts are spaced at least
  60 seconds apart (`409` while a run is active, `429` with `Retry-After` during the wait). Each
  subscription reports `updated`, `cached`, `skipped` (not logged in), or `failed`; `cached` and
  `failed` show a warning line and keep any earlier bars. Extra weekly rows of a Claude
  subscription can disappear after the next Claude reply.
- **Access rules:** every dashboard route requires a loopback `Host` and sends no CORS headers;
  responses are `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`. The read APIs allow
  `GET` with the dashboard token; `POST /dashboard/api/usage/refresh` allows `POST` with the
  dashboard token and, when an `Origin` header is present, requires a single value matching
  `http://<Host>`.
- **Sign-in:** the dashboard has its own token (`<data-dir>/dashboard/token`), separate from
  profile tokens. You can open it directly with `$G dashboard`, or pin `/dashboard` and paste the
  output of `$G dashboard --show | clip` (or the 64-character token itself) into the locked page.
  The field is masked and cleared as soon as it is read; the token is sent only in the
  `Authorization` header. The clipboard keeps the token until you copy something else
  (`printf cleared | clip` replaces it; with clipboard history on, `Win+V`, delete the entry there too).
- **Remember on this browser:** off by default. When left off, the token stays in `sessionStorage`
  for that tab only (and any previously remembered token is cleared). When ticked, the token is
  stored in `localStorage` so new tabs and restarts of that browser profile stay signed in. Anyone
  using that browser profile can then open the dashboard, including stored requests and replies
  when capture is on. If a remembered token is refused (`401`), it is removed; while the gateway is
  unreachable, the tab stays signed in and retries.
- **Sign out:** the **Sign out** button at the right end of the header clears the token from both
  browser stores, unticks **Remember on this browser**, and locks every dashboard tab in that browser (including tabs that were asleep or
  navigated away, once they check again). It does not change `<data-dir>/dashboard/token`: anyone
  who still has the token can sign in again.
- **What capture stores:** authenticated chat requests and their replies or errors, and with
  `capture_upstream` each upstream try. Images, audio and files become placeholders, system prompts
  of upstream tries become a size and hash, header values are never stored, and profile tokens,
  provider keys and common key shapes are replaced with `[redacted]`. A secret with no recognised
  shape that you paste into a prompt is stored as typed.
- **Limits:** 2 MB per request record and 512 KB per upstream try.
- **Who can read it:** any program running as your Windows user, including an agent whose policy
  lets it run commands.
- **Delete it:** `$G traffic clear`.

## 10. Logs

In `<data-dir>/logs/`. Neither log holds prompts, replies, keys or tokens.

**Serve log** (`gateway-YYYY-MM-DD.log`, UTC): the same lines the `serve` terminal shows. Set
`RUST_LOG` to change the level (default `gateway=debug`). Rolls at 10 MB, keeps 14 days and at most
50 MB. Off with `[gateway] log_file = false`.

**Outcome log** (`outcomes-YYYY-MM-DD.jsonl`): one JSON line for each agent turn that reached
routing, with the profile, a hashed conversation id, the route taken, the agent that answered,
latency, token usage, the result, the gateway's error code and, after an agent failure, a `failure`
code (`quota`, `auth`, `rate_limit`, `context_length`, `start_timeout`, `start_failed`,
`process_exited`, `tool_call_malformed`, `provider_error`, `network`, `other`; read from the error's
wording, so treat it as a hint). These files are never deleted automatically. Off with
`[gateway] outcome_log = false`.

## 11. API

| Endpoint | |
|---|---|
| `POST /v1/chat/completions` (or `/chat/completions`) | streaming and non-streaming |
| `GET /v1/models` (or `/models`) | what this profile may use; provider lists are cached 5 minutes |

All need `Authorization: Bearer <token>`. The dashboard's routes are separate.

For agents:

- Roles `system`, `developer`, `user`, `assistant`, `tool`. Content parts `text`, `image_url`,
  `input_audio`, `file` (base64 `data:` URLs; remote URLs are refused). Which of these an agent
  takes is its `capabilities.input`.
- `X-Gateway-Tool-Policy: none|read-only|all` narrows the profile's policy for one request.
- Token usage comes with `stream_options.include_usage`.

Errors use the OpenAI shape:

| Status | `error.code` or cause |
|---|---|
| 400 | `invalid_json`, `unsupported_content`, or a malformed request |
| 401 | missing or unknown token |
| 403 | `policy_not_allowed` (the header asks for more than the profile has) |
| 404 | unknown or not allowed model |
| 409 | `superseded` (a retry replaced this turn) |
| 413 | `payload_too_large` (`body_limit_mb`) |
| 5xx | `agent_error` |
| 503 | `no_agent_slot`, `no_agent_available`, `conversation_busy`, `conversation_expired` |
| 504 | `deadline_exceeded` (`deadline_seconds`) |

A streaming request gets its headers at once, so later errors arrive as an error chunk, then
`[DONE]`.

## 12. Settings

The file is `%APPDATA%/gateway/gateway.toml`. **Unknown keys are ignored without a warning** (except
in `[subscriptions.*]`), so check spelling.

**Top level:** `data_dir` (also accepted as `[server] data_dir`).

**`[server]`**

| Key | Default | Meaning |
|---|---|---|
| `bind` | `127.0.0.1` | loopback only: a loopback IP address or `localhost` |
| `port` | `8791` | |
| `body_limit_mb` | `32` | largest request body |
| `max_resident_agents` | `5` | agent sessions kept running (1 to 32) |
| `slot_wait_seconds` | `60` | wait for a free slot |
| `evict_prefer_idle_seconds` | `120` | prefer to evict sessions idle this long |
| `idle_stop_seconds` | `1800` | stop an idle session |
| `conversation_idle_seconds` | `1800` | forget an idle conversation |
| `start_timeout_seconds` | `60` | agent start limit |
| `cancel_grace_seconds` | `5` | wait after a cancel before stopping the session |

**`[gateway]`**

| Key | Default | Meaning |
|---|---|---|
| `model_name` | `orion` | the model name clients see |
| `outcome_log` | `true` | [outcome log](#10-logs) |
| `log_file` | `true` | [serve log](#10-logs) |
| `agent_cooldown` | `true` | [cooldowns](#6-routing-fallback-and-cooldowns) |
| `agent_cooldown_max_seconds` | `7200` | cap on a cooldown |

**`[profiles.<name>]`**

| Key | Default | Meaning |
|---|---|---|
| `token` | required | at least 32 bytes, unique |
| `allowed_agents` | `["fake"]` | |
| `default_agent` | first allowed | |
| `tool_policy` | `none` | `none`, `read-only`, `all`, `unrestricted` |
| `workspace_dirs` | `[]` | existing folders; the first is where agents work |
| `default_workspace` | `empty` | `empty` or `gateway`, when `workspace_dirs` is empty |
| `conversation_key` | `hash` | `hash`, `user-field`, `header:<name>` |
| `deadline_seconds` | `1140` | limit for one request |
| `keepalive_seconds` | `20` | stream keepalive interval (`keepalive_ms` overrides it) |
| `stream_default` | `true` | stream when the request does not say |
| `aliases` | `{}` | other names for models |
| `models` | `[]` | passthrough patterns and chain names |
| `subscriptions` | `[]` | subscription patterns |
| `pi_extensions` | `[]` | extra Pi extensions for this profile |

**`[agents.<name>]`** (`claude`, `agy`, `pi`)

| Key | Default | Meaning |
|---|---|---|
| `command` | the agent's name | the CLI to run |
| `transport` | by agent | `claude-stream-json`, `agy-acp`, `pi-rpc` |
| `profile_dir` | `<data-dir>/engines/<name>` | the agent's own config folder |
| `model` | the CLI's own; Pi: `gemma4:31b-cloud` | |
| `capabilities.input` | Claude: text, image, file; AGY: text, image; Pi: text | from `text`, `image`, `audio`, `file` (`vision = true` is shorthand for adding `image`) |
| `capabilities.context_tokens` | Claude 200000, AGY 1000000, Pi 128000 | used to route large requests |
| `recycle_after_turns` | Claude and AGY 20, Pi 10 | restart a session's context after this many turns |
| `provider` | `ollama` | Pi only |
| `key` or `key_command` | none | Pi only; `key_command = "x"` means `key = "!x"` |
| `load_profile_extensions`, `extensions` | `false`, `[]` | Pi only |
| `confines_paths` | `false` | Pi only; leave it `false`. Always `true` for Claude |

**`[models.<name>]`**: `base_url`, `keys` (`[]`), `models` (optional fixed list).
**`[chains.<name>]`**: `models` (1 to 8), `cooldown_seconds` (`60`).
**`[subscriptions.<name>]`**: `type` (`anthropic`, `antigravity`), `models` (optional),
`thinking` (`expose`, or `omit`).
**`[dashboard]`**: see [section 9](#9-dashboard-and-traffic-capture).

## 13. Command reference

Every command takes `--config <path>` (default `%APPDATA%/gateway/gateway.toml`). `--data-dir <dir>`
is where marked (default `%LOCALAPPDATA%/gateway`).

| Command | Other arguments and flags |
|---|---|
| `gateway serve` | `--port <n>`, `--data-dir` |
| `gateway init` | |
| `gateway check` | `--data-dir` |
| `gateway token <profile>` | `--show` (print instead of copying) |
| `gateway ask <prompt>` | `--model <name>`, `--policy none\|read-only\|all`, `--client-tool <name>` (repeatable), `--no-stream`, `--json`, `--profile <name>` (default `cli`), `--url <base>` |
| `gateway profile add <name>` | `--from`, `--policy`, `--agents a,b`, `--default-agent`, `--workspace` (repeatable), `--conversation-key` |
| `gateway profile list` | |
| `gateway profile show <name>` | |
| `gateway profile set <name>` | `--policy`, `--agents`, `--default-agent`, `--add-workspace`, `--remove-workspace`, `--add-model`, `--remove-model`, `--add-subscription`, `--remove-subscription`, `--alias k=v`, `--unalias k`, `--conversation-key`, `--deadline <seconds>` |
| `gateway profile remove <name>` | |
| `gateway profile rotate <name>` | |
| `gateway agent list` | |
| `gateway agent set <name>` | `--provider`, `--model`, `--key`, `--profile-dir`, `--load-profile-extensions true\|false` |
| `gateway agent remove <name>` | |
| `gateway upstream list` | |
| `gateway upstream add <name>` | `--base-url <url>`, `--key <source>` (repeatable), `--model <id>` (repeatable) |
| `gateway upstream remove <name>` | |
| `gateway chain list` | |
| `gateway chain set <name> <entry>...` | `--cooldown <seconds>`, `--allow <profile>` (repeatable) |
| `gateway chain remove <name>` | |
| `gateway sub add <name>` | `--type anthropic\|antigravity`, `--model <id>` (repeatable), `--data-dir` |
| `gateway sub remove <name>` | `--data-dir` |
| `gateway sub login <name>` | `--headless`, `--data-dir` |
| `gateway sub status` | `--data-dir` |
| `gateway sub logout <name>` | `--data-dir` |
| `gateway usage` | `--json`, `--data-dir` |
| `gateway traffic clear` | `--data-dir` |
| `gateway dashboard` | `--show`, `--port <n>`, `--data-dir` |

Every command has `--help`.

## 14. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `agent '<name>': unhealthy (no [agents.<name>] section)` | `$G agent set <name> --model <id>`. |
| `agent 'claude': unhealthy (Claude is not logged in ...)` | Log in inside its profile folder ([Claude Code](#claude-code)). |
| Another `agent ...: unhealthy (...)` | The message names the missing command, file or folder. |
| `serve`: another gateway instance (PID N) is running | Stop it, or use `--data-dir`. A lock left by a crash is taken over. |
| Config fails to load, naming a profile and an agent | Each agent in `allowed_agents` needs an `[agents.<name>]` entry (`fake` and `pi` load without one, but `pi` then cannot run). |
| A change has no effect | Restart `serve`. Check the key's spelling. |
| 404 for a model you configured | The profile must allow it (`models` or `subscriptions`). |
| 503 `no_agent_slot` | All `max_resident_agents` sessions are busy. |
| `gateway dashboard` says the dashboard is off | Set `[dashboard] enabled = true` and restart `serve`. |
