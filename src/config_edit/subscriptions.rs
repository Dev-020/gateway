//! In-place editing for `[subscriptions.*]` providers (`gateway sub add/remove`).

use toml_edit::{Item, Table};

use crate::config::{Config, is_windows_reserved_name};
use crate::config_edit::upstreams::entry_uses_backend;
use crate::config_edit::{
    check_route_name, insert_subtable, parse_doc, remove_subtable_preserving_comments, string_array,
};

/// What `sub add` was asked for.
#[derive(Debug, Default, Clone)]
pub struct AddSubscriptionOptions {
    pub kind: String,
    pub models: Vec<String>,
}

/// `sub add`: insert `[subscriptions.<name>]`, checking name rules and clashes.
pub fn add_subscription(text: &str, name: &str, opts: &AddSubscriptionOptions) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    check_route_name(&cfg, "subscription", name, false)?;
    if is_windows_reserved_name(name) {
        return Err(format!(
            "subscription name '{name}' is a Windows reserved device name"
        ));
    }
    if opts.kind != "anthropic" && opts.kind != "antigravity" {
        return Err(format!(
            "subscription type '{}' must be 'anthropic' or 'antigravity'",
            opts.kind
        ));
    }
    if opts.models.iter().any(|m| m.trim().is_empty()) {
        return Err("subscription model id must not be empty".to_string());
    }

    let mut table = Table::new();
    table.set_implicit(false);
    table.insert("type", toml_edit::value(opts.kind.as_str()));
    if !opts.models.is_empty() {
        table.insert("models", Item::Value(string_array(&opts.models)));
    }
    insert_subtable(&mut doc, "subscriptions", name, table)?;
    Ok(doc.to_string())
}

/// `sub remove`: drops `[subscriptions.<name>]`, refusing if any profile `subscriptions`, chain,
/// or alias uses it, or if a stored OAuth login exists (naming every user and telling the caller
/// to run `gateway sub logout` first).
pub fn remove_subscription(text: &str, name: &str, has_stored_login: bool) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    if !cfg.subscriptions.contains_key(name) {
        return Err(format!("subscription '{name}' not found in config"));
    }

    let mut users = Vec::new();
    for (chain_name, chain) in &cfg.chains {
        if chain.models.iter().any(|e| entry_uses_backend(e, name)) {
            users.push(format!("chain '{chain_name}'"));
        }
    }
    for (prof_name, prof) in &cfg.profiles {
        if prof.subscriptions.iter().any(|s| entry_uses_backend(s, name)) {
            users.push(format!("profile '{prof_name}' subscriptions"));
        }
        for (alias_key, target) in &prof.aliases {
            if entry_uses_backend(target, name) {
                users.push(format!("profile '{prof_name}' alias '{alias_key}'"));
            }
        }
    }

    match (users.is_empty(), has_stored_login) {
        (false, true) => {
            return Err(format!(
                "refusing to remove subscription '{name}': still used by {}; and has a stored login (run `gateway sub logout {name}` first)",
                users.join(", ")
            ));
        }
        (false, false) => {
            return Err(format!(
                "refusing to remove subscription '{name}': still used by {}",
                users.join(", ")
            ));
        }
        (true, true) => {
            return Err(format!(
                "refusing to remove subscription '{name}': it has a stored login (run `gateway sub logout {name}` first)"
            ));
        }
        (true, false) => {}
    }

    remove_subtable_preserving_comments(&mut doc, "subscriptions", name)?;
    Ok(doc.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "\
[gateway]
model_name = \"orion\"

[subscriptions.anthropic]
type = \"anthropic\"

[chains.mix]
models = [\"anthropic/claude-sonnet-5-5\"]

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
subscriptions = [\"anthropic/*\"]

[profiles.one.aliases]
claude = \"anthropic/claude-sonnet-5-5\"
";

    #[test]
    fn remove_refuses_users_and_stored_login() {
        let err = remove_subscription(BASE, "anthropic", true).unwrap_err();
        assert!(err.contains("chain 'mix'"), "{err}");
        assert!(err.contains("profile 'one' subscriptions"), "{err}");
        assert!(err.contains("profile 'one' alias 'claude'"), "{err}");
        assert!(err.contains("gateway sub logout anthropic"), "{err}");
    }
}
