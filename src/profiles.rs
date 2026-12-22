//! Editing the `[profiles.*]` tables of `gateway.toml` in place (`gateway profile …`).
//!
//! The edit functions are pure over the file's text, so they unit test without the binary. They
//! keep comments, blank lines and the order of everything they do not touch. [`apply`] checks the
//! edited text with the real loader before it replaces the file. Nothing here prints a token, and
//! no error carries one.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item, Table};

use crate::config::{Config, DefaultWorkspace, matches_route_pattern, new_token};
use crate::config_edit::{
    self, parse_doc, read_config_text, remove_child_table_preserving_comments,
    remove_subtable_preserving_comments, set_value_preserving_decor, string_array, sync_string_array,
};
use crate::policy::PolicyLevel;
use crate::workspace::{self, Existence};

pub use crate::config_edit::{apply, apply_with_output, restore_style};

/// What `profile add` was asked for. Unset fields keep the serde default (or the `--from` copy).
#[derive(Debug, Default, Clone)]
pub struct AddOptions {
    pub from: Option<String>,
    pub policy: Option<String>,
    pub agents: Option<Vec<String>>,
    pub default_agent: Option<String>,
    pub workspaces: Vec<String>,
    pub conversation_key: Option<String>,
}

/// What `profile set` was asked to change. Unset fields stay untouched in TOML.
#[derive(Debug, Default, Clone)]
pub struct SetOptions {
    pub policy: Option<String>,
    pub agents: Option<Vec<String>>,
    pub default_agent: Option<String>,
    pub add_workspaces: Vec<String>,
    pub remove_workspaces: Vec<String>,
    pub add_models: Vec<String>,
    pub remove_models: Vec<String>,
    pub add_subscriptions: Vec<String>,
    pub remove_subscriptions: Vec<String>,
    pub aliases: Vec<(String, String)>,
    pub unaliases: Vec<String>,
    pub conversation_key: Option<String>,
    pub deadline: Option<u64>,
}

impl SetOptions {
    /// Whether no change flags were provided.
    pub fn is_empty(&self) -> bool {
        self.policy.is_none()
            && self.agents.is_none()
            && self.default_agent.is_none()
            && self.add_workspaces.is_empty()
            && self.remove_workspaces.is_empty()
            && self.add_models.is_empty()
            && self.remove_models.is_empty()
            && self.add_subscriptions.is_empty()
            && self.remove_subscriptions.is_empty()
            && self.aliases.is_empty()
            && self.unaliases.is_empty()
            && self.conversation_key.is_none()
            && self.deadline.is_none()
    }
}

/// Parse one `--alias k=v` flag value.
pub fn parse_alias_arg(raw: &str) -> Result<(String, String), String> {
    let Some((k, v)) = raw.split_once('=') else {
        return Err(format!("alias '{raw}' must be '<name>=<target>'"));
    };
    if k.trim().is_empty() || v.trim().is_empty() {
        return Err(format!(
            "alias '{raw}' must be '<name>=<target>' with non-empty name and target"
        ));
    }
    Ok((k.to_string(), v.to_string()))
}

/// One row of `profile list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileRow {
    pub name: String,
    pub tool_policy: String,
    pub allowed_agents: Vec<String>,
    pub default_agent: Option<String>,
    pub conversation_key: String,
    pub workspace_dirs: usize,
}

impl ProfileRow {
    /// The `list` line: no token, ever.
    pub fn line(&self) -> String {
        format!(
            "{}  tool_policy={}  allowed_agents={}  default_agent={}  conversation_key={}  workspace_dirs={}",
            self.name,
            self.tool_policy,
            self.allowed_agents.join(","),
            self.default_agent.as_deref().unwrap_or("-"),
            self.conversation_key,
            self.workspace_dirs
        )
    }
}

/// Full display of one profile (`profile show`), never holding its token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileDetails {
    pub name: String,
    pub tool_policy: String,
    pub allowed_agents: Vec<String>,
    pub default_agent: Option<String>,
    pub conversation_key: String,
    pub deadline_seconds: u64,
    pub keepalive_seconds: u64,
    pub keepalive_ms: Option<u64>,
    pub stream_default: bool,
    pub default_workspace: String,
    pub workspace_dirs: Vec<String>,
    pub models: Vec<String>,
    pub subscriptions: Vec<String>,
    pub pi_extensions: Vec<String>,
    pub aliases: BTreeMap<String, String>,
}

impl ProfileDetails {
    /// Human-readable multi-line view of the profile; never includes a token.
    pub fn format(&self) -> String {
        let list_or_dash = |items: &[String]| {
            if items.is_empty() {
                "-".to_string()
            } else {
                items.join(", ")
            }
        };
        let mut lines = vec![
            format!("profile: {}", self.name),
            format!("tool_policy: {}", self.tool_policy),
            format!("allowed_agents: {}", list_or_dash(&self.allowed_agents)),
            format!("default_agent: {}", self.default_agent.as_deref().unwrap_or("-")),
            format!("conversation_key: {}", self.conversation_key),
            format!("deadline_seconds: {}", self.deadline_seconds),
            format!("keepalive_seconds: {}", self.keepalive_seconds),
        ];
        if let Some(ms) = self.keepalive_ms {
            lines.push(format!("keepalive_ms: {ms}"));
        }
        lines.push(format!("stream_default: {}", self.stream_default));
        lines.push(format!("default_workspace: {}", self.default_workspace));
        lines.push(format!("workspace_dirs: {}", list_or_dash(&self.workspace_dirs)));
        lines.push(format!("models: {}", list_or_dash(&self.models)));
        lines.push(format!("subscriptions: {}", list_or_dash(&self.subscriptions)));
        if !self.pi_extensions.is_empty() {
            lines.push(format!("pi_extensions: {}", self.pi_extensions.join(", ")));
        }
        if self.aliases.is_empty() {
            lines.push("aliases: -".to_string());
        } else {
            lines.push("aliases:".to_string());
            for (k, v) in &self.aliases {
                lines.push(format!("  {k} = {v}"));
            }
        }
        lines.join("\n")
    }
}

/// A name is `[a-z0-9][a-z0-9_-]{0,31}`.
pub fn is_valid_profile_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    first_ok
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

fn profiles_table(doc: &DocumentMut) -> Option<&dyn toml_edit::TableLike> {
    doc.get("profiles").and_then(Item::as_table_like)
}

fn profiles_table_mut(doc: &mut DocumentMut) -> Result<&mut dyn toml_edit::TableLike, String> {
    doc.get_mut("profiles")
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| "the config has no [profiles] table".to_string())
}

/// Every token string in the document's profiles.
fn existing_tokens(doc: &DocumentMut) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(profiles) = profiles_table(doc) {
        for (_, item) in profiles.iter() {
            if let Some(tok) = item
                .as_table_like()
                .and_then(|t| t.get("token"))
                .and_then(Item::as_str)
            {
                out.insert(tok.to_string());
            }
        }
    }
    out
}

/// `add`: a new `[profiles.<name>]` table at the end of the file. Returns the new text.
pub fn add_profile(text: &str, name: &str, opts: &AddOptions) -> Result<String, String> {
    if !is_valid_profile_name(name) {
        return Err(format!(
            "profile name '{name}' is not valid: use 1 to 32 characters from a-z, 0-9, '_' and '-', starting with a letter or digit"
        ));
    }
    let mut doc = parse_doc(text)?;
    let tokens = existing_tokens(&doc);

    let mut table = Table::new();
    {
        let profiles = profiles_table(&doc);
        if let Some(p) = profiles
            && p.contains_key(name)
        {
            return Err(format!("profile '{name}' already exists"));
        }
        if let Some(from) = &opts.from {
            let src = profiles
                .and_then(|p| p.get(from))
                .and_then(Item::as_table_like)
                .ok_or_else(|| format!("profile '{from}' not found in config (--from)"))?;
            for (key, item) in src.iter() {
                if key == "token" {
                    continue;
                }
                if let Some(sub) = item.as_table_like() {
                    let mut copy = Table::new();
                    for (k, v) in sub.iter() {
                        copy.insert(k, v.clone());
                    }
                    table.insert(key, Item::Table(copy));
                } else {
                    table.insert(key, item.clone());
                }
            }
        }
    }
    table.set_implicit(false);

    let token = new_token(&tokens);
    // `token` first, then the rest in their copied order.
    let mut ordered = Table::new();
    ordered.insert("token", toml_edit::value(token));
    for (key, item) in table.iter() {
        ordered.insert(key, item.clone());
    }
    let mut table = ordered;

    if let Some(policy) = &opts.policy {
        table.insert("tool_policy", toml_edit::value(policy.as_str()));
    }
    if let Some(agents) = &opts.agents {
        table.insert("allowed_agents", Item::Value(string_array(agents)));
    }
    if let Some(agent) = &opts.default_agent {
        table.insert("default_agent", toml_edit::value(agent.as_str()));
    }
    if !opts.workspaces.is_empty() {
        table.insert("workspace_dirs", Item::Value(string_array(&opts.workspaces)));
    }
    if let Some(key) = &opts.conversation_key {
        table.insert("conversation_key", toml_edit::value(key.as_str()));
    }

    let profiles = match doc.get_mut("profiles") {
        Some(item) => item
            .as_table_like_mut()
            .ok_or_else(|| "'profiles' in the config is not a table".to_string())?,
        None => {
            let mut t = Table::new();
            t.set_implicit(true);
            doc.insert("profiles", Item::Table(t));
            profiles_table_mut(&mut doc)?
        }
    };
    profiles.insert(name, Item::Table(table));
    Ok(doc.to_string())
}

/// `remove`: drops `[profiles.<name>]` (and its sub-tables). Refuses the last profile.
pub fn remove_profile(text: &str, name: &str) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    {
        let profiles = profiles_table_mut(&mut doc)?;
        if !profiles.contains_key(name) {
            return Err(format!("profile '{name}' not found in config"));
        }
        if profiles.len() <= 1 {
            return Err(format!(
                "refusing to remove '{name}': it is the last profile, and the gateway needs at least one"
            ));
        }
    }
    remove_subtable_preserving_comments(&mut doc, "profiles", name)?;
    Ok(doc.to_string())
}

/// `rotate`: a new token for one profile; everything else stays byte-identical.
pub fn rotate_profile(text: &str, name: &str) -> Result<String, String> {
    let mut doc = parse_doc(text)?;
    let tokens = existing_tokens(&doc);
    let token = new_token(&tokens);
    let profiles = profiles_table_mut(&mut doc)?;
    let profile = profiles
        .get_mut(name)
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| format!("profile '{name}' not found in config"))?;
    match profile.get_mut("token").and_then(Item::as_value_mut) {
        Some(v) => {
            let decor = v.decor().clone();
            let mut new = toml_edit::Value::from(token);
            *new.decor_mut() = decor;
            *v = new;
        }
        None => {
            profile.insert("token", toml_edit::value(token));
        }
    }
    Ok(doc.to_string())
}

fn read_string_array(
    table: &dyn toml_edit::TableLike,
    key: &str,
    profile_name: &str,
) -> Result<Vec<String>, String> {
    let Some(item) = table.get(key) else {
        return Ok(Vec::new());
    };
    let arr = item
        .as_array()
        .ok_or_else(|| format!("'{key}' in profile '{profile_name}' is not an array"))?;
    let mut out = Vec::with_capacity(arr.len());
    for v in arr.iter() {
        let s = v
            .as_str()
            .ok_or_else(|| format!("'{key}' in profile '{profile_name}' must contain strings"))?;
        out.push(s.to_string());
    }
    Ok(out)
}

fn trim_trailing_seps(s: &str) -> &str {
    let bytes = s.as_bytes();
    let min_len = if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        3
    } else if s.starts_with('/') || s.starts_with('\\') {
        1
    } else {
        0
    };
    let mut end = s.len();
    while end > min_len && (bytes[end - 1] == b'/' || bytes[end - 1] == b'\\') {
        end -= 1;
    }
    &s[..end]
}

fn same_workspace_entry(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let norm_a = trim_trailing_seps(a).replace('\\', "/");
    let norm_b = trim_trailing_seps(b).replace('\\', "/");
    if norm_a == norm_b {
        return true;
    }
    if cfg!(windows) && norm_a.eq_ignore_ascii_case(&norm_b) {
        return true;
    }
    let Ok(ra) = workspace::resolve(a, Existence::MustExist) else {
        return false;
    };
    let Ok(rb) = workspace::resolve(b, Existence::MustExist) else {
        return false;
    };
    workspace::is_inside(&ra, &rb) && workspace::is_inside(&rb, &ra)
}

fn same_resolved_or_raw(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    let ra = workspace::resolve_path(a, Existence::MustExist);
    let rb = workspace::resolve_path(b, Existence::MustExist);
    match (ra, rb) {
        (Ok(pa), Ok(pb)) => workspace::is_inside(&pa, &pb) && workspace::is_inside(&pb, &pa),
        _ => false,
    }
}

fn policy_reach_summary(policy: PolicyLevel) -> &'static str {
    match policy {
        PolicyLevel::None => "no agent tools",
        PolicyLevel::ReadOnly => "read/search inside workspace_dirs plus web search and fetch",
        PolicyLevel::All => {
            "read, search, edit, delete and move inside workspace_dirs plus web search and fetch"
        }
        PolicyLevel::Unrestricted => "every tool and any path with no permission checks",
    }
}

fn check_profile_chains(
    profile_name: &str,
    models: &[String],
    subscriptions: &[String],
    cfg: &Config,
) -> Result<(), String> {
    for pattern in models {
        let Some(chain) = cfg.chains.get(pattern) else {
            continue;
        };
        let mut missing = Vec::new();
        for entry in &chain.models {
            let (backend, _) = entry.split_once('/').unwrap_or((entry.as_str(), ""));
            if cfg.subscriptions.contains_key(backend) {
                if !matches_route_pattern(subscriptions, entry) {
                    missing.push(format!("{entry} (allow with --add-subscription)"));
                }
            } else if !matches_route_pattern(models, entry) {
                missing.push(format!("{entry} (allow with --add-model)"));
            }
        }
        if !missing.is_empty() {
            return Err(format!(
                "the change was refused: profile '{profile_name}' cannot reach chain '{pattern}' because these entries are not allowed: {}",
                missing.join(", ")
            ));
        }
    }
    Ok(())
}

/// `set`: update fields of `[profiles.<name>]`, returning the new text and one line per widening.
///
/// The caller validates and writes the result via [`config_edit::apply_with_output`].
pub fn set_profile(text: &str, name: &str, opts: &SetOptions) -> Result<(String, Vec<String>), String> {
    if opts.is_empty() {
        return Err(format!(
            "nothing to change for profile '{name}': pass at least one flag"
        ));
    }
    let mut doc = parse_doc(text)?;
    let old_cfg: Config = match toml::from_str(text) {
        Ok(cfg) => cfg,
        Err(_) => match Config::load_from_str(text) {
            Err(e) => return Err(e.to_string()),
            Ok(_) => return Err("the config file is not valid TOML".to_string()),
        },
    };
    let old_profile = old_cfg
        .profiles
        .get(name)
        .ok_or_else(|| format!("profile '{name}' not found in config"))?;

    let (new_models, new_subscriptions, drop_empty_aliases) = {
        let profiles = profiles_table_mut(&mut doc)?;
        let profile = profiles
            .get_mut(name)
            .and_then(Item::as_table_like_mut)
            .ok_or_else(|| format!("profile '{name}' not found in config"))?;

        if let Some(policy) = &opts.policy {
            set_value_preserving_decor(profile, "tool_policy", policy.as_str());
        }
        if let Some(agents) = &opts.agents {
            sync_string_array(profile, "allowed_agents", agents, false)?;
        }
        if let Some(default_agent) = &opts.default_agent {
            set_value_preserving_decor(profile, "default_agent", default_agent.as_str());
        }
        if let Some(key) = &opts.conversation_key {
            set_value_preserving_decor(profile, "conversation_key", key.as_str());
        }
        if let Some(deadline) = opts.deadline {
            let secs = i64::try_from(deadline).map_err(|_| "deadline_seconds is too large".to_string())?;
            set_value_preserving_decor(profile, "deadline_seconds", secs);
        }

        if !opts.remove_workspaces.is_empty() || !opts.add_workspaces.is_empty() {
            let mut dirs = read_string_array(profile, "workspace_dirs", name)?;
            for w in &opts.remove_workspaces {
                if !dirs.iter().any(|existing| same_workspace_entry(existing, w)) {
                    return Err(format!("workspace '{w}' is not in profile '{name}'"));
                }
                dirs.retain(|existing| !same_workspace_entry(existing, w));
            }
            for w in &opts.add_workspaces {
                if !dirs.iter().any(|existing| same_workspace_entry(existing, w)) {
                    dirs.push(w.clone());
                }
            }
            sync_string_array(profile, "workspace_dirs", &dirs, true)?;
        }

        let models = if !opts.remove_models.is_empty() || !opts.add_models.is_empty() {
            let mut list = read_string_array(profile, "models", name)?;
            for m in &opts.remove_models {
                if !list.iter().any(|existing| existing == m) {
                    return Err(format!("model '{m}' is not in profile '{name}'"));
                }
                list.retain(|existing| existing != m);
            }
            for m in &opts.add_models {
                if !list.iter().any(|existing| existing == m) {
                    list.push(m.clone());
                }
            }
            sync_string_array(profile, "models", &list, true)?;
            list
        } else {
            old_profile.models.clone()
        };

        let subscriptions = if !opts.remove_subscriptions.is_empty() || !opts.add_subscriptions.is_empty() {
            let mut list = read_string_array(profile, "subscriptions", name)?;
            for s in &opts.remove_subscriptions {
                if !list.iter().any(|existing| existing == s) {
                    return Err(format!("subscription '{s}' is not in profile '{name}'"));
                }
                list.retain(|existing| existing != s);
            }
            for s in &opts.add_subscriptions {
                if !list.iter().any(|existing| existing == s) {
                    list.push(s.clone());
                }
            }
            sync_string_array(profile, "subscriptions", &list, true)?;
            list
        } else {
            old_profile.subscriptions.clone()
        };

        let mut drop_empty_aliases = false;
        if !opts.unaliases.is_empty() || !opts.aliases.is_empty() {
            for k in &opts.unaliases {
                let aliases = profile
                    .get_mut("aliases")
                    .and_then(Item::as_table_like_mut)
                    .ok_or_else(|| format!("alias '{k}' is not in profile '{name}'"))?;
                if aliases.remove(k).is_none() {
                    return Err(format!("alias '{k}' is not in profile '{name}'"));
                }
            }
            if !opts.aliases.is_empty() {
                if profile.get("aliases").is_none() {
                    let mut tbl = Table::new();
                    tbl.set_implicit(false);
                    profile.insert("aliases", Item::Table(tbl));
                }
                let aliases = profile
                    .get_mut("aliases")
                    .and_then(Item::as_table_like_mut)
                    .ok_or_else(|| format!("'aliases' in profile '{name}' is not a table"))?;
                for (k, v) in &opts.aliases {
                    if k.trim().is_empty() || v.trim().is_empty() {
                        return Err(format!("alias '{k}={v}' must have a non-empty name and target"));
                    }
                    set_value_preserving_decor(aliases, k, v.as_str());
                }
            }
            if let Some(aliases) = profile.get("aliases").and_then(Item::as_table_like)
                && aliases.is_empty()
            {
                drop_empty_aliases = true;
            }
        }

        (models, subscriptions, drop_empty_aliases)
    };

    if drop_empty_aliases {
        remove_child_table_preserving_comments(&mut doc, "profiles", name, "aliases")?;
    }

    check_profile_chains(name, &new_models, &new_subscriptions, &old_cfg)?;

    let edited = doc.to_string();
    let new_cfg = Config::load_from_str(&edited).map_err(|e| format!("the change was refused: {e}"))?;
    let new_profile = new_cfg
        .profiles
        .get(name)
        .ok_or_else(|| format!("profile '{name}' not found in config"))?;

    let mut widenings = Vec::new();
    if new_profile.tool_policy > old_profile.tool_policy {
        widenings.push(format!(
            "widening: profile '{name}' can now reach tool_policy '{}' (was '{}': {})",
            new_profile.tool_policy,
            old_profile.tool_policy,
            policy_reach_summary(new_profile.tool_policy)
        ));
    }
    for dir in &new_profile.workspace_dirs {
        if !old_profile
            .workspace_dirs
            .iter()
            .any(|old_d| same_resolved_or_raw(old_d, dir))
        {
            widenings.push(format!(
                "widening: profile '{name}' can now reach workspace '{}'",
                dir.display()
            ));
        }
    }
    if !old_profile.workspace_dirs.is_empty()
        && new_profile.workspace_dirs.is_empty()
        && new_profile.default_workspace == DefaultWorkspace::Gateway
    {
        widenings.push(format!(
            "widening: profile '{name}' now has no workspace_dirs and falls back to the gateway working directory (default_workspace = \"gateway\")"
        ));
    }
    let mut seen_agents = HashSet::new();
    for agent in &new_profile.allowed_agents {
        if !old_profile.allowed_agents.contains(agent) && seen_agents.insert(agent.as_str()) {
            widenings.push(format!(
                "widening: profile '{name}' can now reach agent '{agent}'"
            ));
        }
    }
    let mut seen_models = HashSet::new();
    for model in &new_profile.models {
        if !old_profile.models.contains(model) && seen_models.insert(model.as_str()) {
            widenings.push(format!(
                "widening: profile '{name}' can now reach model '{model}'"
            ));
        }
    }
    let mut seen_subs = HashSet::new();
    for sub in &new_profile.subscriptions {
        if !old_profile.subscriptions.contains(sub) && seen_subs.insert(sub.as_str()) {
            widenings.push(format!(
                "widening: profile '{name}' can now reach subscription '{sub}'"
            ));
        }
    }

    Ok((edited, widenings))
}

/// The `list` rows, from the loaded config.
pub fn list_profiles(path: &Path) -> Result<Vec<ProfileRow>, String> {
    let text = read_config_text(path)?;
    let cfg = Config::load_from_str(&text)
        .map_err(|e| format!("failed to load config at '{}': {e}", path.display()))?;
    Ok(cfg
        .profiles
        .iter()
        .map(|(name, p)| ProfileRow {
            name: name.clone(),
            tool_policy: p.tool_policy.to_string(),
            allowed_agents: p.allowed_agents.clone(),
            default_agent: p.default_agent.clone(),
            conversation_key: String::from(p.conversation_key.clone()),
            workspace_dirs: p.workspace_dirs.len(),
        })
        .collect())
}

fn show_profile_from_cfg(cfg: &Config, name: &str) -> Result<ProfileDetails, String> {
    let p = cfg
        .profiles
        .get(name)
        .ok_or_else(|| format!("profile '{name}' not found in config"))?;
    let default_workspace = match p.default_workspace {
        DefaultWorkspace::Empty => "empty",
        DefaultWorkspace::Gateway => "gateway",
    }
    .to_string();
    Ok(ProfileDetails {
        name: name.to_string(),
        tool_policy: p.tool_policy.to_string(),
        allowed_agents: p.allowed_agents.clone(),
        default_agent: p.default_agent.clone(),
        conversation_key: String::from(p.conversation_key.clone()),
        deadline_seconds: p.deadline_seconds,
        keepalive_seconds: p.keepalive_seconds,
        keepalive_ms: p.keepalive_ms,
        stream_default: p.stream_default,
        default_workspace,
        workspace_dirs: p.workspace_dirs.iter().map(|d| d.display().to_string()).collect(),
        models: p.models.clone(),
        subscriptions: p.subscriptions.clone(),
        pi_extensions: p.pi_extensions.clone(),
        aliases: p.aliases.clone(),
    })
}

/// `show` from config text, without exposing the token.
pub fn show_profile_from_str(text: &str, name: &str) -> Result<ProfileDetails, String> {
    let cfg = Config::load_from_str(text).map_err(|e| format!("failed to load config: {e}"))?;
    show_profile_from_cfg(&cfg, name)
}

/// `show` for one profile on disk, never exposing its token.
pub fn show_profile(path: &Path, name: &str) -> Result<ProfileDetails, String> {
    let text = read_config_text(path)?;
    let cfg = Config::load_from_str(&text)
        .map_err(|e| format!("failed to load config at '{}': {e}", path.display()))?;
    show_profile_from_cfg(&cfg, name)
}

/// Default backup path helper exposed for tests/callers.
pub fn backup_path(path: &Path) -> PathBuf {
    config_edit::backup_path(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "# top comment\n[gateway]\nmodel_name = \"orion\"\n\n# the first\n[profiles.one]\ntoken = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" # keep\ntool_policy = \"all\"\n\n[profiles.one.aliases]\nfoo = \"orion\"\n\n# the second\n[profiles.two]\ntoken = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n\n# trailing\n";

    #[test]
    fn names() {
        assert!(is_valid_profile_name("a"));
        assert!(is_valid_profile_name("a_b-9"));
        assert!(is_valid_profile_name(&"a".repeat(32)));
        assert!(!is_valid_profile_name(&"a".repeat(33)));
        assert!(!is_valid_profile_name(""));
        assert!(!is_valid_profile_name("_a"));
        assert!(!is_valid_profile_name("-a"));
        assert!(!is_valid_profile_name("A"));
        assert!(!is_valid_profile_name("a.b"));
        assert!(!is_valid_profile_name("a b"));
    }

    #[test]
    fn add_appends_and_keeps_the_rest() {
        let out = add_profile(BASE, "new", &AddOptions::default()).unwrap();
        let head = BASE
            .strip_suffix(
                "# trailing
",
            )
            .unwrap();
        assert!(out.starts_with(head), "the old text stays a prefix: {out:?}");
        assert!(out.ends_with(
            "# trailing
"
        ));
        assert!(out.contains("[profiles.new]\ntoken = \""));
        let cfg = Config::load_from_str(&out).unwrap();
        assert_eq!(cfg.profiles.len(), 3);
    }

    #[test]
    fn add_refuses_existing_and_bad_names() {
        assert!(add_profile(BASE, "one", &AddOptions::default()).is_err());
        assert!(add_profile(BASE, "Bad", &AddOptions::default()).is_err());
    }

    #[test]
    fn add_from_copies_all_but_the_token() {
        let opts = AddOptions {
            from: Some("one".into()),
            ..AddOptions::default()
        };
        let out = add_profile(BASE, "copy", &opts).unwrap();
        let cfg = Config::load_from_str(&out).unwrap();
        let (one, copy) = (&cfg.profiles["one"], &cfg.profiles["copy"]);
        assert_eq!(one.tool_policy, copy.tool_policy);
        assert_eq!(one.aliases, copy.aliases);
        assert_ne!(one.token, copy.token);
    }

    #[test]
    fn add_from_unknown_is_refused() {
        let opts = AddOptions {
            from: Some("nope".into()),
            ..AddOptions::default()
        };
        assert!(add_profile(BASE, "x", &opts).is_err());
    }

    #[test]
    fn remove_drops_one_and_refuses_the_last() {
        let out = remove_profile(BASE, "two").unwrap();
        assert!(!out.contains("profiles.two"));
        assert!(out.contains("# top comment") && out.contains("# trailing"));
        assert!(remove_profile(&out, "one").is_err());
        assert!(remove_profile(BASE, "ghost").is_err());
    }

    #[test]
    fn rotate_changes_only_that_token() {
        let out = rotate_profile(BASE, "two").unwrap();
        let old_b = "b".repeat(64);
        assert!(!out.contains(&old_b));
        assert!(out.contains("# keep"));
        assert_eq!(
            out.replace(&out[out.find("profiles.two").unwrap()..], ""),
            BASE.replace(&BASE[BASE.find("profiles.two").unwrap()..], "")
        );
        assert!(rotate_profile(BASE, "ghost").is_err());
    }

    #[test]
    fn syntax_error_does_not_echo_the_file() {
        let bad = "[profiles.one]\ntoken = \"SECRETSECRETSECRETSECRETSECRETSECRETSECRET\n";
        let err = add_profile(bad, "x", &AddOptions::default()).unwrap_err();
        assert!(!err.contains("SECRETSECRET"), "{err}");
        let err2 = set_profile(
            bad,
            "one",
            &SetOptions {
                deadline: Some(10),
                ..SetOptions::default()
            },
        )
        .unwrap_err();
        assert!(!err2.contains("SECRETSECRET"), "{err2}");
    }

    #[test]
    fn show_and_set_pure_over_text() {
        let details = show_profile_from_str(BASE, "one").unwrap();
        assert_eq!(details.tool_policy, "all");
        assert_eq!(details.aliases.get("foo").map(String::as_str), Some("orion"));
        assert!(!details.format().contains("aaaa"));

        let (edited, widenings) = set_profile(
            BASE,
            "two",
            &SetOptions {
                policy: Some("read-only".into()),
                deadline: Some(60),
                aliases: vec![parse_alias_arg("bar=orion").unwrap()],
                ..SetOptions::default()
            },
        )
        .unwrap();
        assert_eq!(widenings.len(), 1);
        assert!(widenings[0].contains("read-only"));
        let details2 = show_profile_from_str(&edited, "two").unwrap();
        assert_eq!(details2.tool_policy, "read-only");
        assert_eq!(details2.deadline_seconds, 60);
        assert_eq!(details2.aliases.get("bar").map(String::as_str), Some("orion"));
    }
}
