//! In-place editing and inspection for `[chains.*]` fallback chains (`gateway chain …`).

use std::collections::HashSet;
use std::path::Path;

use toml_edit::{Item, Table};

use crate::config::{Config, matches_route_pattern};
use crate::config_edit::{
    check_route_name, insert_subtable, parse_doc, read_config_text, remove_subtable_preserving_comments,
    set_value_preserving_decor, string_array, sync_string_array,
};

/// One row of `chain list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainRow {
    pub name: String,
    pub models: Vec<String>,
    pub cooldown_seconds: u64,
}

impl ChainRow {
    pub fn line(&self) -> String {
        format!(
            "{}  cooldown_seconds={}  models={}",
            self.name,
            self.cooldown_seconds,
            self.models.join(",")
        )
    }
}

/// What `chain set` was asked for.
#[derive(Debug, Default, Clone)]
pub struct SetChainOptions {
    pub models: Vec<String>,
    pub cooldown_seconds: Option<u64>,
    pub allow: Vec<String>,
}

/// Auxiliary output returned when `chain set` succeeds.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SetChainOutcome {
    /// One widening line per new entry/chain added via `--allow`.
    pub widenings: Vec<String>,
    /// Profiles that cannot reach the chain when `--allow` was not used.
    pub unreachable_profiles: Vec<String>,
}

/// `chain list` over raw config text.
pub fn list_chains_from_str(text: &str) -> Result<Vec<ChainRow>, String> {
    let cfg = Config::load_from_str(text).map_err(|e| format!("failed to load config: {e}"))?;
    Ok(cfg
        .chains
        .iter()
        .map(|(name, chain)| ChainRow {
            name: name.clone(),
            models: chain.models.clone(),
            cooldown_seconds: chain.cooldown_seconds,
        })
        .collect())
}

/// `chain list` from a config file on disk.
pub fn list_chains(path: &Path) -> Result<Vec<ChainRow>, String> {
    let text = read_config_text(path)?;
    list_chains_from_str(&text)
}

fn read_profile_list(
    profile: &dyn toml_edit::TableLike,
    key: &str,
    prof_name: &str,
) -> Result<Vec<String>, String> {
    let Some(item) = profile.get(key) else {
        return Ok(Vec::new());
    };
    let arr = item
        .as_array()
        .ok_or_else(|| format!("'{key}' in profile '{prof_name}' is not an array"))?;
    let mut out = Vec::with_capacity(arr.len());
    for v in arr.iter() {
        let s = v
            .as_str()
            .ok_or_else(|| format!("'{key}' in profile '{prof_name}' must contain strings"))?;
        out.push(s.to_string());
    }
    Ok(out)
}

/// `chain set`: create or update `[chains.<name>]`, optionally extending `--allow <profile>`
/// profiles so they can reach every entry and the chain itself.
pub fn set_chain(
    text: &str,
    name: &str,
    opts: &SetChainOptions,
) -> Result<(String, SetChainOutcome), String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    check_route_name(&cfg, "chain", name, true)?;

    if let Some((profile, _)) = cfg.profiles.iter().find(|(_, p)| p.aliases.contains_key(name)) {
        return Err(format!(
            "chain name '{name}' clashes with an alias of profile '{profile}'"
        ));
    }
    if opts.models.is_empty() || opts.models.len() > 8 {
        return Err(format!(
            "chain models must hold 1 to 8 entries, not {}",
            opts.models.len()
        ));
    }
    if opts.cooldown_seconds == Some(0) {
        return Err("cooldown_seconds must be at least 1".to_string());
    }
    for entry in &opts.models {
        let ok = entry.split_once('/').is_some_and(|(backend, rest)| {
            !rest.trim().is_empty()
                && (cfg.models.contains_key(backend) || cfg.subscriptions.contains_key(backend))
        });
        if !ok {
            return Err(format!(
                "entry '{entry}' must be '<upstream>/<id>' or '<subscription>/<id>' with a configured [models.*] or [subscriptions.*] backend"
            ));
        }
    }
    for prof_name in &opts.allow {
        if !cfg.profiles.contains_key(prof_name) {
            return Err(format!("profile '{prof_name}' not found in config (--allow)"));
        }
    }

    if let Some(existing) = doc
        .get_mut("chains")
        .and_then(Item::as_table_like_mut)
        .and_then(|c| c.get_mut(name))
        .and_then(Item::as_table_like_mut)
    {
        sync_string_array(existing, "models", &opts.models, false)?;
        if let Some(cooldown) = opts.cooldown_seconds {
            let secs = i64::try_from(cooldown).map_err(|_| "cooldown_seconds is too large".to_string())?;
            set_value_preserving_decor(existing, "cooldown_seconds", secs);
        }
    } else {
        let mut table = Table::new();
        table.set_implicit(false);
        table.insert("models", Item::Value(string_array(&opts.models)));
        if let Some(cooldown) = opts.cooldown_seconds {
            let secs = i64::try_from(cooldown).map_err(|_| "cooldown_seconds is too large".to_string())?;
            table.insert("cooldown_seconds", toml_edit::value(secs));
        }
        insert_subtable(&mut doc, "chains", name, table)?;
    }

    let mut widenings = Vec::new();
    let mut seen_allow = HashSet::new();
    for prof_name in &opts.allow {
        if !seen_allow.insert(prof_name.as_str()) {
            continue;
        }
        let profiles = doc
            .get_mut("profiles")
            .and_then(Item::as_table_like_mut)
            .ok_or_else(|| "the config has no [profiles] table".to_string())?;
        let profile = profiles
            .get_mut(prof_name)
            .and_then(Item::as_table_like_mut)
            .ok_or_else(|| format!("profile '{prof_name}' not found in config"))?;

        let mut models = read_profile_list(profile, "models", prof_name)?;
        let mut subs = read_profile_list(profile, "subscriptions", prof_name)?;
        let orig_models_len = models.len();
        let orig_subs_len = subs.len();

        for entry in &opts.models {
            let (backend, _) = entry.split_once('/').unwrap_or((entry.as_str(), ""));
            if cfg.subscriptions.contains_key(backend) {
                if !matches_route_pattern(&subs, entry) {
                    subs.push(entry.clone());
                    widenings.push(format!(
                        "widening: profile '{prof_name}' can now reach subscription '{entry}'"
                    ));
                }
            } else if !matches_route_pattern(&models, entry) {
                models.push(entry.clone());
                widenings.push(format!(
                    "widening: profile '{prof_name}' can now reach model '{entry}'"
                ));
            }
        }
        if !models.iter().any(|m| m == name) {
            models.push(name.to_string());
            widenings.push(format!(
                "widening: profile '{prof_name}' can now reach model '{name}'"
            ));
        }

        if models.len() != orig_models_len {
            sync_string_array(profile, "models", &models, true)?;
        }
        if subs.len() != orig_subs_len {
            sync_string_array(profile, "subscriptions", &subs, true)?;
        }
    }

    let edited = doc.to_string();
    let new_cfg: Config = match toml::from_str(&edited) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(&edited) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };

    let unreachable_profiles = if opts.allow.is_empty() {
        new_cfg
            .profiles
            .iter()
            .filter(|(_, p)| {
                let lists_chain = p.models.iter().any(|m| m == name);
                let allows_all_entries = opts.models.iter().all(|entry| {
                    let (backend, _) = entry.split_once('/').unwrap_or((entry.as_str(), ""));
                    if new_cfg.subscriptions.contains_key(backend) {
                        p.allows_subscription(entry)
                    } else {
                        p.allows_model(entry)
                    }
                });
                !(lists_chain && allows_all_entries)
            })
            .map(|(n, _)| n.clone())
            .collect()
    } else {
        Vec::new()
    };

    Ok((
        edited,
        SetChainOutcome {
            widenings,
            unreachable_profiles,
        },
    ))
}

/// `chain remove`: drops `[chains.<name>]`, refusing if any profile `models` or alias uses it
/// (naming every user).
pub fn remove_chain(text: &str, name: &str) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let cfg: Config = match toml::from_str(text) {
        Ok(c) => c,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    if !cfg.chains.contains_key(name) {
        return Err(format!("chain '{name}' not found in config"));
    }

    let mut users = Vec::new();
    for (prof_name, prof) in &cfg.profiles {
        if prof.models.iter().any(|m| m == name) {
            users.push(format!("profile '{prof_name}' models"));
        }
        for (alias_key, target) in &prof.aliases {
            if target == name {
                users.push(format!("profile '{prof_name}' alias '{alias_key}'"));
            }
        }
    }
    if !users.is_empty() {
        return Err(format!(
            "refusing to remove chain '{name}': still used by {}",
            users.join(", ")
        ));
    }

    remove_subtable_preserving_comments(&mut doc, "chains", name)?;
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
keys = [\"env:MISTRAL_0\"]

[models.openrouter]
base_url = \"https://openrouter.ai/api/v1\"
keys = [\"env:OPENROUTER_0\"]

[subscriptions.anthropic]
type = \"anthropic\"

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
models = [\"mistral/*\"]

[profiles.two]
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"
";

    #[test]
    fn set_without_allow_reports_unreachable_profiles() {
        let (edited, out) = set_chain(
            BASE,
            "free",
            &SetChainOptions {
                models: vec![
                    "openrouter/openrouter/free".into(),
                    "mistral/ministral-8b".into(),
                    "anthropic/claude-sonnet-5-5".into(),
                ],
                cooldown_seconds: Some(90),
                allow: vec![],
            },
        )
        .unwrap();
        assert!(out.widenings.is_empty());
        assert_eq!(out.unreachable_profiles, vec!["one", "two"]);
        let cfg = Config::load_from_str(&edited).unwrap();
        assert_eq!(cfg.chains["free"].cooldown_seconds, 90);
    }

    #[test]
    fn set_with_allow_skips_already_allowed_patterns_and_adds_missing() {
        let (edited, out) = set_chain(
            BASE,
            "free",
            &SetChainOptions {
                models: vec![
                    "openrouter/openrouter/free".into(),
                    "mistral/ministral-8b".into(),
                    "anthropic/claude-sonnet-5-5".into(),
                ],
                cooldown_seconds: None,
                allow: vec!["one".into()],
            },
        )
        .unwrap();
        // `one` already had `mistral/*`, so only openrouter/openrouter/free, anthropic/..., and free are added.
        assert_eq!(out.widenings.len(), 3, "{:?}", out.widenings);
        assert!(out.unreachable_profiles.is_empty());
        let cfg = Config::load_from_str(&edited).unwrap();
        assert_eq!(
            cfg.profiles["one"].models,
            vec!["mistral/*", "openrouter/openrouter/free", "free"]
        );
        assert_eq!(
            cfg.profiles["one"].subscriptions,
            vec!["anthropic/claude-sonnet-5-5"]
        );
    }
}
