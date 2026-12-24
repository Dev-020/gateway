# gateway

> **Disclaimer: built with AI.** Most of the code in this project was not written by hand. It was built using Google's Gemini and
> Anthropic's Claude models, with me directing the work and making the decisions.

A local server, written in Rust, that looks like an OpenAI-compatible model endpoint to any tool
that accepts an OpenAI base URL. Behind it are full AI **agents** (Claude Code, AGY, Pi), each with
its own harness and tools. Tools see one model name, `orion`, and the gateway decides which agent
answers. A request can still name one, as in `orion/claude`.

Version `0.18.0`. Built and used on Windows; the commands below are for Git Bash. Other platforms
have not been tried.

## What it serves

| Tier | Model ids | What answers |
|---|---|---|
| **Agents** | `orion`, `orion/<agent>` | An agent process with its own harness and tools, never a raw model call |
| **Passthrough models and chains** | `<upstream>/<id>`, `<chain>` | Any OpenAI-compatible provider, with your API keys; a chain falls back to the next entry |
| **Subscriptions** | `<name>/<model>` | A Claude or Antigravity (Google) subscription, called directly with the gateway's own sign-in |

The other two tiers never answer an `orion` request. Each client gets its own **profile**: a token,
the agents and models it may use, a tool policy (`none`, `read-only`, `all`, `unrestricted`), and
the folders its agents may work in.

For the agents, the gateway also keeps conversations on the same agent, hands over to another one
when an agent fails (with a cooldown for the failing one), passes the client's own tools through as
`tool_calls`, and writes a content-free log of every turn.

## Install

You need a current stable Rust toolchain and at least one agent CLI, or a provider key or
subscription.

```bash
cargo build --release
G=./target/release/gateway.exe    # or put target/release on PATH and use `gateway`
$G --version
```

## First run

Start with the built-in `fake` agent, which only echoes. It needs no account.

```bash
$G init                                    # writes %APPDATA%/gateway/gateway.toml
$G check                                   # validates the config
$G serve                                   # http://127.0.0.1:8791 ; leave it running
```

In a second terminal (from the same folder, with `G` set again):

```bash
$G ask --model orion/fake "hello"          # echo: hello
```

Then add a real agent. For Claude Code, log in once inside the gateway's own profile folder (your
`~/.claude` is not used), then configure it:

```bash
CLAUDE_CONFIG_DIR="$LOCALAPPDATA/gateway/engines/claude" claude    # type /login, then exit
$G agent set claude --model claude-sonnet-5-5
$G profile set cli --agents claude --default-agent claude
# restart `serve`, then:
$G check
$G ask "What is 2 + 2? Reply with just the number."
```

AGY and Pi, passthrough models and subscriptions are set up the same way: see
[`docs/USAGE.md`](docs/USAGE.md).

## Connect a client

- **Base URL:** `http://127.0.0.1:8791/v1`
- **API key:** the profile's token (`$G token <profile>` copies it to the clipboard)
- **Model:** `orion`, `orion/<agent>`, a passthrough or subscription id, a chain or an alias

`init` creates two profiles, `cli` and `zephium` (read-only). Add your own with
`$G profile add <name>`.

The gateway listens on loopback only. A profile with `tool_policy = "all"` lets an agent change
files in its folders, and `unrestricted` lets it run anything as your user.

## Dashboard

An optional web page on your own machine shows requests in flight, past traffic and the gateway's health.
Viewing changes nothing; its one action, **Refresh**, asks your subscriptions for their quota figures. A locked tab (after a restart of
the browser, say) signs in on the page itself, so the dashboard can stay pinned. It
is off by default. Turn it on in `gateway.toml`:

```toml
[dashboard]
enabled = true
capture = false    # true also stores requests and replies on disk, secrets redacted
```

Restart `serve`, then run `$G dashboard`.

## More

- [`docs/USAGE.md`](docs/USAGE.md): every command and setting
- [`ARCHITECTURE.md`](ARCHITECTURE.md): how a request travels through the code
- [`docs/CODEMAP.md`](docs/CODEMAP.md): what each source file does
- [`docs/MODELS.md`](docs/MODELS.md): model ids per agent (a dated list)
- [`CHANGELOG.md`](CHANGELOG.md): releases
