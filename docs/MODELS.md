# Supported AI Models by Engine Harness

_Auto-generated reference document._  
_Regenerate anytime by compiling and running: `rustc scripts/generate_models_doc.rs -o scripts/generate_models_doc.exe && ./scripts/generate_models_doc.exe`._

---

## Overview

The Gateway acts as a unified OpenAI-compatible endpoint (`orion`), routing requests to full agent backends. Each agent backend ("engine") can be configured with specific underlying foundation models.

| Engine | Gateway Route | Primary Harness | Model Discovery Command |
|---|---|---|---|
| **Pi** | `orion/pi` | Pi coding agent (RPC) | `pi --list-models [provider]` |
| **Antigravity (AGY)** | `orion/agy` | Antigravity CLI (ACP) | `agy models` |
| **Claude Code** | `orion/claude` | Claude CLI (`stream-json`) | `claude --help` |
| **Passthrough** | `<upstream>/<id>` | none (one `[models.<name>]` per upstream) | `GET /v1/models` |
| **Subscriptions** | `<name>/<model>` | none (raw model, `[subscriptions.<name>]`) | `GET /v1/models` |

---

## 1. Pi Engine (`orion/pi`)

Configured under `[agents.pi]` in `%APPDATA%/gateway/gateway.toml`.

### A. Antigravity Extension Models (`provider = "antigravity"`)

Available when using `load_profile_extensions = true` with `pi-antigravity`. Authenticated via Google OAuth credentials stored in `auth.json` / `antigravity-accounts.json`.

| Model ID | Context Window | Max Output | Thinking Support | Vision / Images |
|---|---|---|---|---|
| `claude-opus-5-5` | 1M | 128K | yes | yes |
| `claude-sonnet-5-5` | 1M | 128K | yes | yes |
| `gemini-3.8-flash` | 1.0M | 65.5K | yes | yes |
| `gemini-4-argon` | 1.0M | 65.5K | yes | yes |
| `gpt-oss-120b` | 131.1K | 32.8K | yes | no |

**Thinking Levels:**
Thinking can be set directly on the model string using a suffix:
- `:off`, `:minimal`, `:low`, `:medium`, `:high`, `:xhigh`, `:max`
- Example: `model = "gemini-3.8-flash:medium"` or `model = "claude-sonnet-5-5:high"`.

### B. Ollama Cloud Models (`provider = "ollama"`)

The gateway points Pi at Ollama Cloud (`https://ollama.com/v1`) with the configured `key`.

| Common Model ID | Context | Description |
|---|---|---|
| `gemma4:31b-cloud` | 128K | Cloud-hosted Gemma 4 |
| `llama3.3:70b` | 128K | Llama 3.3 70B |
| `qwen2.5-coder:32b` | 32K | Qwen 2.5 Coder |
| `deepseek-r1:70b` | 64K | DeepSeek Reasoning |

---

## 2. Antigravity CLI Engine (`orion/agy`)

Configured under `[agents.agy]`. Models listed natively by `agy models`:

| Model ID | Display Name & Reasoning Effort |
|---|---|
| `gemini-4-neon-high` | Gemini Neon (High) |
| `gemini-4-neon-xhigh` | Gemini Neon (XHigh) |
| `gemini-4-neon-medium` | Gemini Neon (Medium) |
| `gemini-4-neon-low` | Gemini Neon (Low) |
| `gemini-4-carbon-medium` | Gemini Carbon (Medium) |
| `gemini-4-carbon-high` | Gemini Carbon (High) |
| `gemini-4-carbon-low` | Gemini Carbon (Low) |
| `gemini-helium-high` | Gemini Helium (High) |
| `gemini-helium-xhigh` | Gemini Helium (XHigh) |
| `gemini-helium-medium` | Gemini Helium (Medium) |
| `gemini-helium-low` | Gemini Helium (Low) |
| `gemini-4-hydrogen-high` | Gemini Hydrogen (High) |
| `gemini-4-hydrogen-xhigh` | Gemini Hydrogen (XHigh) |
| `gemini-4-hydrogen-medium` | Gemini Hydrogen (Medium) |
| `gemini-4-hydrogen-low` | Gemini Hydrogen (Low) |
| `gemini-pro-orchestrator-neon` | Orchestrator (Neon) |
| `gemini-pro-orchestrator` | Orchestrator (Carbon) |
| `claude-opus-5-5-low` | Claude Opus 5.5 (Low) |
| `claude-opus-5-5-medium` | Claude Opus 5.5 (Medium) |
| `claude-opus-5-5-high` | Claude Opus 5.5 (High) |
| `claude-sonnet-5-5-low` | Claude Sonnet 5.5 (Low) |
| `claude-sonnet-5-5-medium` | Claude Sonnet 5.5 (Medium) |
| `claude-sonnet-5-5-high` | Claude Sonnet 5.5 (High) |

---

## 3. Claude Code Engine (`orion/claude`)

Configured under `[agents.claude]`. Supports standard Anthropic aliases or full model names:

| Model ID / Alias | Description |
|---|---|
| `claude-sonnet-5-5` (or `sonnet`) | Claude Sonnet 5.5 |
| `claude-opus-5-5` (or `opus`) | Claude Opus 5.5 |
| `claude-haiku-5-5` (or `haiku`) | Claude Haiku 5.5 |

With no `model` set, Claude Code picks its own default.

---

## 4. Subscription Models (`<name>/<model>`)

Raw models, not agents. The ids come from the provider's catalog, narrowed by `models = [...]` in `[subscriptions.<name>]` and by the profile's `subscriptions` list; both need a new id added. `GET /v1/models` shows what a profile can reach.

Antigravity Gemini ids in the catalog on 2026-12-19, each with `-low`, `-medium`, `-high` and `-xhigh`: `gemini-helium`, `gemini-4-hydrogen`, `gemini-4-neon` (`gemini-4-carbon` has no `-xhigh`). Helium ids have no `4`.

---

## 5. How to Update This Document Automatically

To refresh this document when new models or extensions are released, compile and run the generator:

```bash
rustc scripts/generate_models_doc.rs -o scripts/generate_models_doc.exe
./scripts/generate_models_doc.exe
```
