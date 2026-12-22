//! generate_models_doc.rs
//!
//! Direct-compile Rust utility (zero external crates; compiles with `rustc`).
//! Queries installed agent harnesses (Pi, AGY, Claude Code) to inspect supported
//! models and automatically generates/refreshes `docs/MODELS.md`.
//!
//! Compilation & Usage:
//!   rustc scripts/generate_models_doc.rs -o scripts/generate_models_doc.exe
//!   ./scripts/generate_models_doc.exe

use std::fs;
use std::path::PathBuf;
use std::process::Command;

#[derive(Debug, Clone)]
struct ModelEntry {
    model: String,
    context: String,
    max_out: String,
    thinking: String,
    images: String,
}

#[derive(Debug, Clone)]
struct AgyEntry {
    id: String,
    name: String,
}

fn run_command(cmd: &str, args: &[&str]) -> Option<String> {
    #[cfg(windows)]
    let mut command = {
        let mut c = Command::new("cmd.exe");
        c.arg("/c").arg(cmd);
        c
    };
    #[cfg(not(windows))]
    let mut command = Command::new(cmd);

    command.args(args);
    let output = command.output().ok()?;
    if output.status.success() {
        Some(String::from_utf8_lossy(&output.stdout).to_string())
    } else {
        None
    }
}

fn query_pi_antigravity_models() -> Vec<ModelEntry> {
    let raw = match run_command("pi", &["--list-models", "antigravity"]) {
        Some(out) => out,
        None => return Vec::new(),
    };

    let mut entries = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("Warning:")
            || trimmed.starts_with("provider")
            || trimmed.is_empty()
        {
            continue;
        }
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        if parts.len() >= 6 && parts[0] == "antigravity" {
            entries.push(ModelEntry {
                model: parts[1].to_string(),
                context: parts[2].to_string(),
                max_out: parts[3].to_string(),
                thinking: parts[4].to_string(),
                images: parts[5].to_string(),
            });
        }
    }
    entries
}

fn query_agy_models() -> Vec<AgyEntry> {
    let raw = match run_command("agy", &["models"]) {
        Some(out) => out,
        None => return Vec::new(),
    };

    let mut entries = Vec::new();
    for line in raw.lines() {
        if line.contains("Fetching available models...") || line.trim().is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').map(str::trim).filter(|s| !s.is_empty()).collect();
        if parts.len() >= 2 {
            entries.push(AgyEntry {
                id: parts[0].to_string(),
                name: parts[1].to_string(),
            });
        }
    }
    entries
}

fn generate_doc_content(pi_models: &[ModelEntry], agy_models: &[AgyEntry]) -> String {
    let mut doc = String::new();
    doc.push_str("# Supported AI Models by Engine Harness\n\n");
    doc.push_str("_Auto-generated reference document._  \n");
    doc.push_str("_Regenerate anytime by compiling and running: `rustc scripts/generate_models_doc.rs -o scripts/generate_models_doc.exe && ./scripts/generate_models_doc.exe`._\n\n");
    doc.push_str("---\n\n");

    doc.push_str("## Overview\n\n");
    doc.push_str("The Gateway acts as a unified OpenAI-compatible endpoint (`orion`), routing requests to full agent backends. Each agent backend (\"engine\") can be configured with specific underlying foundation models.\n\n");
    doc.push_str("| Engine | Gateway Route | Primary Harness | Model Discovery Command |\n");
    doc.push_str("|---|---|---|---|\n");
    doc.push_str("| **Pi** | `orion/pi` | Pi coding agent (RPC) | `pi --list-models [provider]` |\n");
    doc.push_str("| **Antigravity (AGY)** | `orion/agy` | Antigravity CLI (ACP) | `agy models` |\n");
    doc.push_str("| **Claude Code** | `orion/claude` | Claude CLI (`stream-json`) | `claude --help` |\n");
    doc.push_str("| **Passthrough** | `<upstream>/<id>` | none (one `[models.<name>]` per upstream) | `GET /v1/models` |\n");
    doc.push_str("| **Subscriptions** | `<name>/<model>` | none (raw model, `[subscriptions.<name>]`) | `GET /v1/models` |\n\n");
    doc.push_str("---\n\n");

    // 1. Pi
    doc.push_str("## 1. Pi Engine (`orion/pi`)\n\n");
    doc.push_str("Configured under `[agents.pi]` in `%APPDATA%/gateway/gateway.toml`.\n\n");
    doc.push_str("### A. Antigravity Extension Models (`provider = \"antigravity\"`)\n\n");
    doc.push_str("Available when using `load_profile_extensions = true` with `pi-antigravity`. Authenticated via Google OAuth credentials stored in `auth.json` / `antigravity-accounts.json`.\n\n");
    doc.push_str("| Model ID | Context Window | Max Output | Thinking Support | Vision / Images |\n");
    doc.push_str("|---|---|---|---|---|\n");

    if pi_models.is_empty() {
        doc.push_str("| `claude-opus-5-5` | 1M | 128K | yes | yes |\n");
        doc.push_str("| `claude-sonnet-5-5` | 1M | 128K | yes | yes |\n");
        doc.push_str("| `gemini-3.8-flash` | 1.0M | 65.5K | yes | yes |\n");
        doc.push_str("| `gemini-4-argon` | 1.0M | 65.5K | yes | yes |\n");
        doc.push_str("| `gpt-oss-120b` | 131.1K | 32.8K | yes | no |\n");
    } else {
        for m in pi_models {
            doc.push_str(&format!(
                "| `{}` | {} | {} | {} | {} |\n",
                m.model, m.context, m.max_out, m.thinking, m.images
            ));
        }
    }

    doc.push_str("\n**Thinking Levels:**\n");
    doc.push_str("Thinking can be set directly on the model string using a suffix:\n");
    doc.push_str("- `:off`, `:minimal`, `:low`, `:medium`, `:high`, `:xhigh`, `:max`\n");
    doc.push_str("- Example: `model = \"gemini-3.8-flash:medium\"` or `model = \"claude-sonnet-5-5:high\"`.\n\n");

    doc.push_str("### B. Ollama Cloud Models (`provider = \"ollama\"`)\n\n");
    doc.push_str("The gateway points Pi at Ollama Cloud (`https://ollama.com/v1`) with the configured `key`.\n\n");
    doc.push_str("| Common Model ID | Context | Description |\n");
    doc.push_str("|---|---|---|\n");
    doc.push_str("| `gemma4:31b-cloud` | 128K | Cloud-hosted Gemma 4 |\n");
    doc.push_str("| `llama3.3:70b` | 128K | Llama 3.3 70B |\n");
    doc.push_str("| `qwen2.5-coder:32b` | 32K | Qwen 2.5 Coder |\n");
    doc.push_str("| `deepseek-r1:70b` | 64K | DeepSeek Reasoning |\n\n");
    doc.push_str("---\n\n");

    // 2. AGY
    doc.push_str("## 2. Antigravity CLI Engine (`orion/agy`)\n\n");
    doc.push_str("Configured under `[agents.agy]`. Models listed natively by `agy models`:\n\n");
    doc.push_str("| Model ID | Display Name & Reasoning Effort |\n");
    doc.push_str("|---|---|\n");

    if agy_models.is_empty() {
        doc.push_str("| `gemini-4-argon-high` | Gemini 4 Argon (High) |\n");
        doc.push_str("| `gemini-3.8-flash-high` | Gemini 3.8 Flash (High) |\n");
        doc.push_str("| `claude-sonnet-5-5-high` | Claude Sonnet 5.5 (High) |\n");
        doc.push_str("| `claude-opus-5-5-high` | Claude Opus 5.5 (High) |\n");
        doc.push_str("| `gpt-oss-120b-medium` | GPT-OSS 120B (Medium) |\n");
    } else {
        for a in agy_models {
            doc.push_str(&format!("| `{}` | {} |\n", a.id, a.name));
        }
    }

    doc.push_str("\n---\n\n");

    // 3. Claude Code
    doc.push_str("## 3. Claude Code Engine (`orion/claude`)\n\n");
    doc.push_str("Configured under `[agents.claude]`. Supports standard Anthropic aliases or full model names:\n\n");
    doc.push_str("| Model ID / Alias | Description |\n");
    doc.push_str("|---|---|\n");
    doc.push_str("| `claude-sonnet-5-5` (or `sonnet`) | Claude Sonnet 5.5 |\n");
    doc.push_str("| `claude-opus-5-5` (or `opus`) | Claude Opus 5.5 |\n");
    doc.push_str("| `claude-haiku-5-5` (or `haiku`) | Claude Haiku 5.5 |\n\n");
    doc.push_str("With no `model` set, Claude Code picks its own default.\n\n");
    doc.push_str("---\n\n");

    // Subscriptions (static: listing them needs the gateway's own login)
    doc.push_str("## 4. Subscription Models (`<name>/<model>`)\n\n");
    doc.push_str("Raw models, not agents. The ids come from the provider's catalog, narrowed by `models = [...]` in `[subscriptions.<name>]` and by the profile's `subscriptions` list; both need a new id added. `GET /v1/models` shows what a profile can reach.\n\n");
    doc.push_str("Antigravity Gemini ids in the catalog on 2026-12-19, each with `-low`, `-medium`, `-high` and `-xhigh`: `gemini-helium`, `gemini-4-hydrogen`, `gemini-4-neon` (`gemini-4-carbon` has no `-xhigh`). Helium ids have no `4`.\n\n");
    doc.push_str("---\n\n");

    // 4. Updating
    doc.push_str("## 5. How to Update This Document Automatically\n\n");
    doc.push_str("To refresh this document when new models or extensions are released, compile and run the generator:\n\n");
    doc.push_str("```bash\n");
    doc.push_str("rustc scripts/generate_models_doc.rs -o scripts/generate_models_doc.exe\n");
    doc.push_str("./scripts/generate_models_doc.exe\n");
    doc.push_str("```\n");

    doc
}

fn find_repo_root() -> PathBuf {
    let current = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    if current.join("Cargo.toml").exists() {
        current
    } else if let Some(parent) = current.parent() {
        if parent.join("Cargo.toml").exists() {
            parent.to_path_buf()
        } else {
            current
        }
    } else {
        current
    }
}

fn main() {
    println!("Querying Pi models (antigravity)...");
    let pi_models = query_pi_antigravity_models();
    println!("Found {} Pi antigravity models.", pi_models.len());

    println!("Querying AGY models...");
    let agy_models = query_agy_models();
    println!("Found {} AGY models.", agy_models.len());

    let repo_root = find_repo_root();
    let doc_path = repo_root.join("docs").join("MODELS.md");

    let content = generate_doc_content(&pi_models, &agy_models);

    if let Some(parent) = doc_path.parent() {
        let _ = fs::create_dir_all(parent);
    }

    match fs::write(&doc_path, content) {
        Ok(_) => println!("Successfully generated {}", doc_path.display()),
        Err(e) => eprintln!("Failed to write {}: {}", doc_path.display(), e),
    }
}
