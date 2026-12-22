//! In-place editing and inspection for `[agents.*]` entries (`gateway agent …`).

use std::path::Path;

use toml_edit::{Item, Table};

use crate::config::Config;
use crate::config_edit::{
    format_key_source_for_display, insert_subtable, parse_doc, read_config_text,
    remove_subtable_preserving_comments, set_value_preserving_decor, validate_key_source,
};

/// Known built-in agent names that `agent set` may create when missing from `[agents]`.
const KNOWN_AGENTS: &[&str] = &["claude", "agy", "pi"];

/// One row of `agent list` (never prints key values or `!command` command lines).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRow {
    pub name: String,
    pub transport: String,
    pub command: String,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub key: Option<String>,
    pub profile_dir: Option<String>,
    pub load_profile_extensions: bool,
}

impl AgentRow {
    /// Human-readable `list` line; never exposes a secret or `!command` string.
    pub fn line(&self) -> String {
        format!(
            "{}  transport={}  command={}  provider={}  model={}  key={}  profile_dir={}  load_profile_extensions={}",
            self.name,
            self.transport,
            self.command,
            self.provider.as_deref().unwrap_or("-"),
            self.model.as_deref().unwrap_or("-"),
            self.key.as_deref().unwrap_or("-"),
            self.profile_dir.as_deref().unwrap_or("-"),
            self.load_profile_extensions
        )
    }
}

/// What `agent set` was asked to update. Unset fields keep their existing values (or defaults on create).
#[derive(Debug, Default, Clone)]
pub struct SetAgentOptions {
    pub provider: Option<String>,
    pub model: Option<String>,
    pub key: Option<String>,
    pub profile_dir: Option<String>,
    pub load_profile_extensions: Option<bool>,
}

impl SetAgentOptions {
    pub fn is_empty(&self) -> bool {
        self.provider.is_none()
            && self.model.is_none()
            && self.key.is_none()
            && self.profile_dir.is_none()
            && self.load_profile_extensions.is_none()
    }
}

/// `agent list` over raw config text.
pub fn list_agents_from_str(text: &str) -> Result<Vec<AgentRow>, String> {
    let cfg = Config::load_from_str(text).map_err(|e| format!("failed to load config: {e}"))?;
    Ok(cfg
        .agents
        .iter()
        .map(|(name, a)| {
            let key = if let Some(k) = &a.key {
                Some(format_key_source_for_display(k))
            } else if a.key_command.is_some() {
                Some("command".to_string())
            } else {
                None
            };
            AgentRow {
                name: name.clone(),
                transport: a.transport.clone(),
                command: a.command.clone(),
                provider: a.provider.clone(),
                model: a.model.clone(),
                key,
                profile_dir: a.profile_dir.as_ref().map(|p| p.display().to_string()),
                load_profile_extensions: a.load_profile_extensions,
            }
        })
        .collect())
}

/// `agent list` from a config file on disk.
pub fn list_agents(path: &Path) -> Result<Vec<AgentRow>, String> {
    let text = read_config_text(path)?;
    list_agents_from_str(&text)
}

fn default_agent_table(name: &str) -> Result<Table, String> {
    let (command, transport) = match name {
        "claude" => ("claude", "claude-stream-json"),
        "agy" => ("agy", "agy-acp"),
        "pi" => ("pi", "pi-rpc"),
        _ => {
            return Err(format!(
                "agent '{name}' is not in [agents]: `agent set` can only create a missing table for {}",
                KNOWN_AGENTS.join(", ")
            ));
        }
    };
    let mut table = Table::new();
    table.set_implicit(false);
    table.insert("command", toml_edit::value(command));
    table.insert("transport", toml_edit::value(transport));
    Ok(table)
}

/// `agent set`: update `[agents.<name>]`, creating a missing table only for `claude`, `agy`, or `pi`.
/// Returns the edited text and any widening lines (e.g. `load_profile_extensions` turning on).
pub fn set_agent(text: &str, name: &str, opts: &SetAgentOptions) -> Result<(String, Vec<String>), String> {
    if opts.is_empty() {
        return Err(format!(
            "nothing to change for agent '{name}': pass at least one flag"
        ));
    }
    if let Some(key) = &opts.key {
        validate_key_source(key)?;
    }

    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    let old_load = cfg.agents.get(name).is_some_and(|a| a.load_profile_extensions);

    if !cfg.agents.contains_key(name) {
        if !KNOWN_AGENTS.contains(&name) {
            return Err(format!(
                "agent '{name}' is not in [agents]: `agent set` can only create a missing table for {}",
                KNOWN_AGENTS.join(", ")
            ));
        }
        if name == cfg.gateway.model_name
            || cfg.models.contains_key(name)
            || cfg.chains.contains_key(name)
            || cfg.subscriptions.contains_key(name)
        {
            return Err(format!(
                "agent name '{name}' clashes with an existing gateway, upstream, chain, or subscription name"
            ));
        }
        let table = default_agent_table(name)?;
        insert_subtable(&mut doc, "agents", name, table)?;
    }

    let agents = doc
        .get_mut("agents")
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| "the config has no [agents] table".to_string())?;
    let agent = agents
        .get_mut(name)
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| format!("agent '{name}' not found in [agents]"))?;

    if let Some(provider) = &opts.provider {
        set_value_preserving_decor(agent, "provider", provider.as_str());
    }
    if let Some(model) = &opts.model {
        set_value_preserving_decor(agent, "model", model.as_str());
    }
    if let Some(key) = &opts.key {
        // Avoid leaving a stale `key_command` alongside `key` (the loader refuses both).
        agent.remove("key_command");
        set_value_preserving_decor(agent, "key", key.as_str());
    }
    if let Some(dir) = &opts.profile_dir {
        set_value_preserving_decor(agent, "profile_dir", dir.as_str());
    }
    if let Some(load) = opts.load_profile_extensions {
        set_value_preserving_decor(agent, "load_profile_extensions", load);
    }

    let edited = doc.to_string();
    let new_cfg = Config::load_from_str(&edited).map_err(|e| format!("the change was refused: {e}"))?;
    let new_load = new_cfg
        .agents
        .get(name)
        .is_some_and(|a| a.load_profile_extensions);

    let mut widenings = Vec::new();
    if !old_load && new_load {
        let affected: Vec<&str> = new_cfg
            .profiles
            .iter()
            .filter(|(_, p)| p.allowed_agents.iter().any(|a| a == name))
            .map(|(prof, _)| prof.as_str())
            .collect();
        if affected.is_empty() {
            widenings.push(format!(
                "widening: agent '{name}' now loads extensions from its profile directory (no profiles currently allow '{name}')"
            ));
        } else {
            widenings.push(format!(
                "widening: agent '{name}' now loads extensions from its profile directory for profiles: {}",
                affected.join(", ")
            ));
        }
    }

    Ok((edited, widenings))
}

/// `agent remove`: drops `[agents.<name>]`, refusing if any profile's `allowed_agents`,
/// `default_agent`, alias, or `orion/<agent>` needs it (naming every user).
pub fn remove_agent(text: &str, name: &str) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    if !cfg.agents.contains_key(name) {
        return Err(format!("agent '{name}' not found in config"));
    }

    let agent_route = format!("{}/{name}", cfg.gateway.model_name);
    let mut users = Vec::new();
    for (prof_name, prof) in &cfg.profiles {
        if prof.allowed_agents.iter().any(|a| a == name) {
            users.push(format!("profile '{prof_name}' allowed_agents"));
        }
        if prof.default_agent.as_deref() == Some(name) {
            users.push(format!("profile '{prof_name}' default_agent"));
        }
        for (alias_key, target) in &prof.aliases {
            if target == &agent_route || alias_key == &agent_route {
                users.push(format!("profile '{prof_name}' alias '{alias_key}'"));
            }
        }
    }
    if !users.is_empty() {
        return Err(format!(
            "refusing to remove agent '{name}': still used by {}",
            users.join(", ")
        ));
    }

    remove_subtable_preserving_comments(&mut doc, "agents", name)?;
    Ok(doc.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "\
[gateway]
model_name = \"orion\"

[agents.pi]
transport = \"pi-rpc\"
command = \"pi\"
provider = \"openrouter\"
model = \"qwen/qwen3\"
key = \"!node key.js --secret=TOPSECRET\"
load_profile_extensions = true

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
allowed_agents = [\"fake\", \"pi\"]
default_agent = \"pi\"

[profiles.one.aliases]
work = \"orion/pi\"

[profiles.two]
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"
allowed_agents = [\"pi\"]
";

    #[test]
    fn list_masks_command_key() {
        let rows = list_agents_from_str(BASE).unwrap();
        assert_eq!(rows.len(), 1);
        let line = rows[0].line();
        assert!(line.contains("key=command"), "{line}");
        assert!(line.contains("load_profile_extensions=true"), "{line}");
        assert!(!line.contains("TOPSECRET") && !line.contains("key.js"), "{line}");
    }

    #[test]
    fn set_creates_only_known_agents_and_refuses_literal_key() {
        let err = set_agent(
            BASE,
            "custom",
            &SetAgentOptions {
                model: Some("x".into()),
                ..SetAgentOptions::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("claude, agy, pi"), "{err}");

        let (out, widenings) = set_agent(
            BASE,
            "claude",
            &SetAgentOptions {
                model: Some("claude-sonnet-5-5".into()),
                ..SetAgentOptions::default()
            },
        )
        .unwrap();
        assert!(widenings.is_empty());
        let cfg = Config::load_from_str(&out).unwrap();
        assert_eq!(cfg.agents["claude"].transport, "claude-stream-json");
        assert_eq!(cfg.agents["claude"].model.as_deref(), Some("claude-sonnet-5-5"));

        let err2 = set_agent(
            BASE,
            "pi",
            &SetAgentOptions {
                key: Some("sk-literal-SECRET-999".into()),
                ..SetAgentOptions::default()
            },
        )
        .unwrap_err();
        assert!(!err2.contains("sk-literal-SECRET-999"), "{err2}");
    }

    #[test]
    fn remove_refuses_and_names_every_user() {
        let err = remove_agent(BASE, "pi").unwrap_err();
        assert!(err.contains("profile 'one' allowed_agents"), "{err}");
        assert!(err.contains("profile 'one' default_agent"), "{err}");
        assert!(err.contains("profile 'one' alias 'work'"), "{err}");
        assert!(err.contains("profile 'two' allowed_agents"), "{err}");
    }
}
