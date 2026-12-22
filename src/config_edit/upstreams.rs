//! In-place editing and inspection for `[models.*]` upstreams (`gateway upstream …`).

use std::path::Path;

use toml_edit::Table;

use crate::config::Config;
use crate::config_edit::{
    check_route_name, format_key_source_for_display, insert_subtable, parse_doc, read_config_text,
    remove_subtable_preserving_comments, string_array, validate_key_source,
};

/// One row of `upstream list` (never prints secrets or `!command` command lines).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamRow {
    pub name: String,
    pub base_url: String,
    pub keys: Vec<String>,
    pub models: Option<Vec<String>>,
}

impl UpstreamRow {
    /// Human-readable `list` line; never exposes a key value or `!command` string.
    pub fn line(&self) -> String {
        let keys_str = if self.keys.is_empty() {
            "-".to_string()
        } else {
            self.keys.join(",")
        };
        let models_str = match &self.models {
            Some(list) if !list.is_empty() => list.join(","),
            _ => "-".to_string(),
        };
        format!(
            "{}  base_url={}  keys={}  models={}",
            self.name, self.base_url, keys_str, models_str
        )
    }
}

/// What `upstream add` was asked for.
#[derive(Debug, Default, Clone)]
pub struct AddUpstreamOptions {
    pub base_url: String,
    pub keys: Vec<String>,
    pub models: Vec<String>,
}

fn check_base_url_no_userinfo(raw: &str) -> Result<(), String> {
    let Ok(url) = reqwest::Url::parse(raw.trim_end_matches('/')) else {
        return Err("base_url is not a valid URL".to_string());
    };
    if !url.username().is_empty() || url.password().is_some() {
        return Err("base_url must not contain userinfo (username or password)".to_string());
    }
    Ok(())
}

fn sanitize_url_for_display(raw: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(raw) else {
        return "<invalid-url>".to_string();
    };
    if !url.username().is_empty() || url.password().is_some() {
        let _ = url.set_username("");
        let _ = url.set_password(None);
    }
    url.as_str().trim_end_matches('/').to_string()
}

pub(crate) fn entry_uses_backend(entry: &str, backend: &str) -> bool {
    entry
        .split_once('/')
        .is_some_and(|(b, rest)| b == backend && !rest.is_empty())
}

/// `upstream list` over raw config text.
pub fn list_upstreams_from_str(text: &str) -> Result<Vec<UpstreamRow>, String> {
    let cfg = Config::load_from_str(text).map_err(|e| format!("failed to load config: {e}"))?;
    Ok(cfg
        .models
        .iter()
        .map(|(name, up)| UpstreamRow {
            name: name.clone(),
            base_url: sanitize_url_for_display(up.base_url()),
            keys: up.keys.iter().map(|k| format_key_source_for_display(k)).collect(),
            models: up.models.clone(),
        })
        .collect())
}

/// `upstream list` from a config file on disk.
pub fn list_upstreams(path: &Path) -> Result<Vec<UpstreamRow>, String> {
    let text = read_config_text(path)?;
    list_upstreams_from_str(&text)
}

/// `upstream add`: insert `[models.<name>]`, checking name clashes, URL userinfo, and keys.
pub fn add_upstream(text: &str, name: &str, opts: &AddUpstreamOptions) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    check_route_name(&cfg, "upstream", name, false)?;
    check_base_url_no_userinfo(&opts.base_url)?;
    for k in &opts.keys {
        validate_key_source(k)?;
    }
    if opts.models.iter().any(|m| m.trim().is_empty()) {
        return Err("upstream model id must not be empty".to_string());
    }

    let mut table = Table::new();
    table.set_implicit(false);
    table.insert("base_url", toml_edit::value(opts.base_url.as_str()));
    if !opts.keys.is_empty() {
        table.insert("keys", toml_edit::Item::Value(string_array(&opts.keys)));
    }
    if !opts.models.is_empty() {
        table.insert("models", toml_edit::Item::Value(string_array(&opts.models)));
    }
    insert_subtable(&mut doc, "models", name, table)?;
    Ok(doc.to_string())
}

/// `upstream remove`: drops `[models.<name>]`, refusing if any profile `models`, chain, or alias
/// uses it (naming every user).
pub fn remove_upstream(text: &str, name: &str) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    if !cfg.models.contains_key(name) {
        return Err(format!("upstream '{name}' not found in config"));
    }

    let mut users = Vec::new();
    for (chain_name, chain) in &cfg.chains {
        if chain.models.iter().any(|e| entry_uses_backend(e, name)) {
            users.push(format!("chain '{chain_name}'"));
        }
    }
    for (prof_name, prof) in &cfg.profiles {
        if prof.models.iter().any(|p| entry_uses_backend(p, name)) {
            users.push(format!("profile '{prof_name}' models"));
        }
        for (alias_key, target) in &prof.aliases {
            if entry_uses_backend(target, name) {
                users.push(format!("profile '{prof_name}' alias '{alias_key}'"));
            }
        }
    }
    if !users.is_empty() {
        return Err(format!(
            "refusing to remove upstream '{name}': still used by {}",
            users.join(", ")
        ));
    }

    remove_subtable_preserving_comments(&mut doc, "models", name)?;
    Ok(doc.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "\
[gateway]
model_name = \"orion\"

[models.mistral]
base_url = \"https://api.mistral.ai/v1\"
keys = [\"!node get_key.js --secret=TOPSECRET\", \"env:MISTRAL_0\", \"dotenv:C:/keys/.env#MISTRAL_1\"]

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
models = [\"mistral/*\"]

[profiles.one.aliases]
fast = \"mistral/ministral-8b\"

[chains.free]
models = [\"mistral/ministral-8b\"]
";

    #[test]
    fn list_hides_command_line_and_shows_env_and_dotenv() {
        let rows = list_upstreams_from_str(BASE).unwrap();
        assert_eq!(rows.len(), 1);
        let line = rows[0].line();
        assert!(
            line.contains("keys=command,env:MISTRAL_0,dotenv:C:/keys/.env#MISTRAL_1"),
            "{line}"
        );
        assert!(
            !line.contains("TOPSECRET") && !line.contains("get_key.js"),
            "{line}"
        );
    }

    #[test]
    fn add_refuses_literal_key_and_userinfo_without_echoing() {
        let err = add_upstream(
            BASE,
            "openrouter",
            &AddUpstreamOptions {
                base_url: "https://openrouter.ai/api/v1".into(),
                keys: vec!["sk-literal-SECRET-123".into()],
                models: vec![],
            },
        )
        .unwrap_err();
        assert!(!err.contains("sk-literal-SECRET-123"), "{err}");

        let err2 = add_upstream(
            BASE,
            "openrouter",
            &AddUpstreamOptions {
                base_url: "https://alice:PASSWD@openrouter.ai/api/v1".into(),
                keys: vec![],
                models: vec![],
            },
        )
        .unwrap_err();
        assert!(!err2.contains("PASSWD") && !err2.contains("alice"), "{err2}");
    }

    #[test]
    fn remove_refuses_and_names_every_user() {
        let err = remove_upstream(BASE, "mistral").unwrap_err();
        assert!(err.contains("chain 'free'"), "{err}");
        assert!(err.contains("profile 'one' models"), "{err}");
        assert!(err.contains("profile 'one' alias 'fast'"), "{err}");
    }
}
