//! Gateway CLI: entry point for `serve`, `init`, `token`, and `check`.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use gateway::adapters::Adapter;
use gateway::config::{self, Config};

#[derive(Parser)]
#[command(
    name = "gateway",
    version,
    about = "Local OpenAI-compatible gateway that routes requests to AI agents (Orion)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the gateway HTTP server
    Serve {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Optional port override
        #[arg(long)]
        port: Option<u16>,
        /// Data folder holding `work/` (default `%LOCALAPPDATA%/gateway`); created if missing
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
    },
    /// Initialize a new gateway.toml config file
    Init {
        /// Optional path where the config file should be created
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Retrieve or copy a profile's bearer token
    Token {
        /// Name of the profile
        profile: String,
        /// Print the token to stdout instead of copying to clipboard
        #[arg(long)]
        show: bool,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Add, list, show, set, remove or rotate the token of client profiles in gateway.toml
    Profile {
        #[command(subcommand)]
        action: ProfileAction,
    },
    /// List, set or remove configured agents (`[agents.*]`) in gateway.toml
    Agent {
        #[command(subcommand)]
        action: AgentAction,
    },
    /// List, add or remove passthrough upstreams (`[models.*]`) in gateway.toml
    Upstream {
        #[command(subcommand)]
        action: UpstreamAction,
    },
    /// List, set or remove fallback chains (`[chains.*]`) in gateway.toml
    Chain {
        #[command(subcommand)]
        action: ChainAction,
    },
    /// Manage subscription entries and logins (`add`, `remove`, `login`, `status`, `logout`)
    Sub {
        /// Optional path to the configuration file
        #[arg(long, global = true)]
        config: Option<PathBuf>,
        /// Data folder holding `subscriptions/` (default `%LOCALAPPDATA%/gateway`)
        #[arg(long = "data-dir", global = true)]
        data_dir: Option<PathBuf>,
        #[command(subcommand)]
        action: SubAction,
    },
    /// Show quota/usage windows for all configured subscriptions
    Usage {
        /// Output JSON instead of formatted text
        #[arg(long)]
        json: bool,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Data folder holding `subscriptions/` (default `%LOCALAPPDATA%/gateway`)
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
    },
    /// Manage captured traffic files (`clear`)
    Traffic {
        #[command(subcommand)]
        action: TrafficAction,
    },
    /// Open the monitoring dashboard in the browser (signed in via URL fragment)
    Dashboard {
        /// Print the dashboard URL (including the token fragment) instead of opening a browser
        #[arg(long)]
        show: bool,
        /// Optional port override
        #[arg(long)]
        port: Option<u16>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Data folder holding `dashboard/` (default `%LOCALAPPDATA%/gateway`)
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
    },
    /// Validate configuration and check agent CLI presence on PATH
    Check {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Data folder holding `work/` (default `%LOCALAPPDATA%/gateway`)
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
    },
    /// Send a prompt to the gateway and display the response
    Ask {
        /// The user prompt text
        prompt: String,
        /// Model name to target (default: the config's `[gateway] model_name`)
        #[arg(long)]
        model: Option<String>,
        /// Narrow the profile's tool policy for this request (sends `X-Gateway-Tool-Policy`)
        #[arg(long, value_parser = ["none", "read-only", "all"])]
        policy: Option<String>,
        /// Client tool to offer (repeatable, empty-object schema)
        #[arg(long = "client-tool")]
        client_tool: Vec<String>,
        /// Disable streaming
        #[arg(long = "no-stream")]
        no_stream: bool,
        /// Output raw JSON response
        #[arg(long)]
        json: bool,
        /// Profile name to authenticate with
        #[arg(long, default_value = "cli")]
        profile: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Gateway base URL override (defaults to config's bind and port)
        #[arg(long)]
        url: Option<String>,
    },
}

#[derive(Subcommand)]
enum ProfileAction {
    /// Add a profile with a new token
    Add {
        /// Name of the new profile: a-z, 0-9, '_' and '-', up to 32 characters
        name: String,
        /// Copy every field of this profile except its token
        #[arg(long)]
        from: Option<String>,
        /// The ceiling of the profile's tool policy
        #[arg(long, value_parser = ["none", "read-only", "all", "unrestricted"])]
        policy: Option<String>,
        /// Allowed agents, comma separated
        #[arg(long, value_delimiter = ',')]
        agents: Option<Vec<String>>,
        /// The agent used when a request names none
        #[arg(long = "default-agent")]
        default_agent: Option<String>,
        /// A workspace folder (repeatable)
        #[arg(long)]
        workspace: Vec<String>,
        /// 'hash', 'user-field' or 'header:<name>'
        #[arg(long = "conversation-key")]
        conversation_key: Option<String>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// List the profiles (never their tokens)
    List {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Show one profile's settings (never its token)
    Show {
        /// Name of the profile
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Update fields of an existing profile
    Set {
        /// Name of the profile
        name: String,
        /// Set the ceiling of the profile's tool policy
        #[arg(long, value_parser = ["none", "read-only", "all", "unrestricted"])]
        policy: Option<String>,
        /// Replace allowed agents, comma separated
        #[arg(long, value_delimiter = ',')]
        agents: Option<Vec<String>>,
        /// Set the default agent used when a request names none
        #[arg(long = "default-agent")]
        default_agent: Option<String>,
        /// Add a workspace folder (repeatable)
        #[arg(long = "add-workspace")]
        add_workspace: Vec<String>,
        /// Remove a workspace folder (repeatable)
        #[arg(long = "remove-workspace")]
        remove_workspace: Vec<String>,
        /// Add a passthrough model pattern or chain (repeatable)
        #[arg(long = "add-model")]
        add_model: Vec<String>,
        /// Remove a passthrough model pattern or chain (repeatable)
        #[arg(long = "remove-model")]
        remove_model: Vec<String>,
        /// Add a subscription model pattern (repeatable)
        #[arg(long = "add-subscription")]
        add_subscription: Vec<String>,
        /// Remove a subscription model pattern (repeatable)
        #[arg(long = "remove-subscription")]
        remove_subscription: Vec<String>,
        /// Set an alias (`k=v`, repeatable)
        #[arg(long = "alias")]
        alias: Vec<String>,
        /// Remove an alias by key (repeatable)
        #[arg(long = "unalias")]
        unalias: Vec<String>,
        /// 'hash', 'user-field' or 'header:<name>'
        #[arg(long = "conversation-key")]
        conversation_key: Option<String>,
        /// Request deadline in seconds (at least 1)
        #[arg(long)]
        deadline: Option<u64>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove a profile (the last one cannot be removed)
    Remove {
        /// Name of the profile
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Give a profile a new token
    Rotate {
        /// Name of the profile
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum AgentAction {
    /// List configured agents (never prints key values or `!command` command lines)
    List {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Update fields of `[agents.<name>]` (creates missing tables only for `claude`, `agy`, `pi`)
    Set {
        /// Name of the agent
        name: String,
        /// Provider name (Pi only)
        #[arg(long)]
        provider: Option<String>,
        /// Default model id
        #[arg(long)]
        model: Option<String>,
        /// Key source (`!<command>`, `env:<NAME>`, or `dotenv:<path>#<NAME>`)
        #[arg(long = "key", allow_hyphen_values = true)]
        key: Option<String>,
        /// Isolated agent profile directory
        #[arg(long = "profile-dir")]
        profile_dir: Option<String>,
        /// Whether Pi loads extensions from its profile dir (`true` or `false`)
        #[arg(long = "load-profile-extensions", num_args = 1, value_name = "true|false")]
        load_profile_extensions: Option<bool>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove an `[agents.<name>]` table (refused if any profile uses it)
    Remove {
        /// Name of the agent
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum UpstreamAction {
    /// List configured upstreams (never prints key values or `!command` command lines)
    List {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Add a `[models.<name>]` upstream
    Add {
        /// Name of the upstream: [a-z0-9][a-z0-9-]*
        name: String,
        /// Base URL of the OpenAI-compatible API (`https://...` or loopback `http://...`)
        #[arg(long = "base-url", allow_hyphen_values = true)]
        base_url: String,
        /// Key source (`!<command>`, `env:<NAME>`, or `dotenv:<path>#<NAME>`); repeatable
        #[arg(long = "key", allow_hyphen_values = true)]
        key: Vec<String>,
        /// Fixed model id exposed by this upstream; repeatable
        #[arg(long = "model")]
        model: Vec<String>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove a `[models.<name>]` upstream (refused if still in use)
    Remove {
        /// Name of the upstream
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum ChainAction {
    /// List configured fallback chains
    List {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Create or update a `[chains.<name>]` fallback chain
    Set {
        /// Name of the chain: [a-z0-9][a-z0-9-]*
        name: String,
        /// Ordered entries (`<upstream>/<id>` or `<subscription>/<id>`, 1 to 8)
        #[arg(required = true, num_args = 1..)]
        entries: Vec<String>,
        /// Cooldown seconds after 429 or 402 (at least 1; default 60 on create)
        #[arg(long)]
        cooldown: Option<u64>,
        /// Allow this profile to reach the chain and its entries (repeatable)
        #[arg(long)]
        allow: Vec<String>,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove a `[chains.<name>]` fallback chain (refused if still in use)
    Remove {
        /// Name of the chain
        name: String,
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum SubAction {
    /// Add a `[subscriptions.<name>]` entry to gateway.toml
    Add {
        /// Name of the subscription: [a-z0-9][a-z0-9-]*
        name: String,
        /// Subscription provider type
        #[arg(long = "type", value_parser = ["anthropic", "antigravity"])]
        kind: String,
        /// Curated/override model id (repeatable)
        #[arg(long = "model")]
        model: Vec<String>,
    },
    /// Remove a `[subscriptions.<name>]` entry (refused if in use or logged in)
    Remove {
        /// Name of the subscription
        name: String,
    },
    /// Log in to a configured subscription via OAuth PKCE
    Login {
        /// Name of the `[subscriptions.<name>]` entry
        name: String,
        /// Print the authorization URL instead of opening a browser (Anthropic: paste the `code#state` shown; Antigravity: paste the redirected URL)
        #[arg(long)]
        headless: bool,
    },
    /// Show login status for all configured subscriptions (never prints tokens)
    Status,
    /// Remove stored credentials and cached usage for a subscription
    Logout {
        /// Name of the `[subscriptions.<name>]` entry
        name: String,
    },
}

#[derive(Subcommand)]
enum TrafficAction {
    /// Delete captured `<data-dir>/traffic/YYYY-MM-DD.jsonl` files
    Clear {
        /// Optional path to the configuration file
        #[arg(long)]
        config: Option<PathBuf>,
        /// Data folder holding `traffic/` (default `%LOCALAPPDATA%/gateway`)
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
    },
}

const RESTART_NOTE: &str = "Restart gateway serve for the change to take effect.";

/// The gateway's own folders, which no workspace may overlap: the data folder, the config file's
/// folder and `%APPDATA%/gateway`.
fn protected_dirs(cfg_path: &Path, data_dir: &Path) -> Vec<PathBuf> {
    let mut dirs = vec![data_dir.to_path_buf()];
    if let Some(parent) = cfg_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        dirs.push(parent.to_path_buf());
    } else if let Ok(cwd) = std::env::current_dir() {
        dirs.push(cwd);
    }
    if let Some(dir) = config::default_config_path()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
    {
        dirs.push(dir);
    }
    dirs
}

fn resolve_config_path(override_path: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = override_path {
        Ok(p.to_path_buf())
    } else {
        config::default_config_path().map_err(|e| format!("cannot determine config path: {e}"))
    }
}

fn pipe_to_clipboard(text: &str) -> Result<(), std::io::Error> {
    #[cfg(windows)]
    {
        use std::io::Write;
        use std::process::{Command, Stdio};
        let mut child = Command::new("clip.exe").stdin(Stdio::piped()).spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(text.as_bytes())?;
        }
        let status = child.wait()?;
        if !status.success() {
            return Err(std::io::Error::other(format!(
                "clip.exe exited with status {status}"
            )));
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let _ = text;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "copying to the clipboard is only supported on Windows; use `--show` instead",
        ))
    }
}

fn is_command_on_path(cmd: &str) -> bool {
    #[cfg(windows)]
    {
        use std::process::Command;
        Command::new("where")
            .arg(cmd)
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
    }
    #[cfg(not(windows))]
    {
        use std::process::Command;
        Command::new("which")
            .arg(cmd)
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("gateway=debug"));
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(gateway::serve_log::global_writer()),
        )
        .try_init();

    let cli = Cli::parse();

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    match cli.command {
        Commands::Serve {
            config,
            port,
            data_dir,
        } => {
            let cfg_path = resolve_config_path(config.as_deref())?;
            let mut cfg = Config::load_from_path(&cfg_path)
                .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;

            if let Some(p) = port {
                cfg.server.port = p;
                cfg.validate().map_err(|e| format!("invalid config: {e}"))?;
            }

            let data_dir = resolve_data_dir(data_dir, &cfg)?;
            std::fs::create_dir_all(&data_dir)
                .map_err(|e| format!("cannot create data folder '{}': {e}", data_dir.display()))?;
            let cwd = std::env::current_dir().map_err(|e| format!("cannot read the current folder: {e}"))?;
            cfg.check_workspace_overlap(&protected_dirs(&cfg_path, &data_dir), Some(&cwd))
                .map_err(|e| format!("invalid config: {e}"))?;

            let bind_ip = config::bind_ip(&cfg.server.bind)
                .ok_or_else(|| format!("invalid bind address '{}'", cfg.server.bind))?;
            let socket_addr = std::net::SocketAddr::new(bind_ip, cfg.server.port);

            // 1. Acquire data folder lock (Decision 10) before binding port
            let lock_guard = gateway::acquire_data_dir_lock(&data_dir).map_err(|e| format!("{e}"))?;

            // 2. Install the serve log sink once the lock is held (Decision 6).
            let _serve_log = cfg
                .gateway
                .log_file
                .then(|| gateway::serve_log::install_global(data_dir.join("logs")));

            tracing::info!("gateway {} serving", env!("CARGO_PKG_VERSION"));

            let res: Result<(), String> = async {
                // 3. Assign self to kill-on-close job object (Decision 4)
                gateway::supervisor::job::ensure_process_job_object();

                // 4. Startup sweep: delete every folder under <data-dir>/work/ (Decision 10)
                if let Err(e) = gateway::sweep_work_dir(&data_dir) {
                    tracing::warn!("startup sweep failed under '{}': {e}", data_dir.display());
                }

                let listener = tokio::net::TcpListener::bind(socket_addr)
                    .await
                    .map_err(|e| format!("cannot bind to {socket_addr}: {e}"))?;
                let local_addr = listener
                    .local_addr()
                    .map_err(|e| format!("cannot get local address: {e}"))?;

                // One log line with the address; never log a token.
                println!("Listening on http://{}", local_addr);

                gateway::serve_with_lock(cfg, data_dir, listener, lock_guard)
                    .await
                    .map_err(|e| format!("server error: {e}"))?;
                Ok(())
            }
            .await;

            if let Err(ref err) = res {
                tracing::error!("{err}");
            }
            res
        }
        Commands::Init { config } => {
            let cfg_path = resolve_config_path(config.as_deref())?;
            let written_path = config::init_config(&cfg_path)
                .map_err(|e| format!("failed to initialize config at '{}': {e}", cfg_path.display()))?;

            // Prints only the path; never prints a token.
            println!("{}", written_path.display());
            eprintln!(
                "Next: add a client with `gateway profile add <name>`, then `gateway token <name>` for its token."
            );
            Ok(())
        }
        Commands::Profile { action } => run_profile(action),
        Commands::Agent { action } => run_agent(action),
        Commands::Upstream { action } => run_upstream(action),
        Commands::Chain { action } => run_chain(action),
        Commands::Sub {
            config,
            data_dir,
            action,
        } => run_sub(config, data_dir, action).await,
        Commands::Usage {
            json,
            config,
            data_dir,
        } => run_usage(json, config, data_dir).await,
        Commands::Traffic { action } => run_traffic(action),
        Commands::Dashboard {
            show,
            port,
            config,
            data_dir,
        } => run_dashboard(show, port, config, data_dir).await,
        Commands::Token {
            profile,
            show,
            config,
        } => {
            let cfg_path = resolve_config_path(config.as_deref())?;
            let cfg = Config::load_from_path(&cfg_path)
                .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;

            let profile_cfg = cfg
                .profiles
                .get(&profile)
                .ok_or_else(|| format!("profile '{}' not found in config", profile))?;

            let token_str = profile_cfg.token.expose_secret();
            if show {
                println!("{}", token_str);
            } else {
                pipe_to_clipboard(token_str)
                    .map_err(|e| format!("failed to copy token to clipboard: {e}"))?;
                println!("copied");
            }
            Ok(())
        }
        Commands::Check { config, data_dir } => {
            let cfg_path = resolve_config_path(config.as_deref())?;
            let cfg = Config::load_from_path(&cfg_path)
                .map_err(|e| format!("config load failed at '{}': {e}", cfg_path.display()))?;

            let data_dir = match data_dir {
                Some(d) => d,
                None => match cfg.data_dir() {
                    Some(d) => d.to_path_buf(),
                    None => config::default_data_dir().unwrap_or_else(|_| PathBuf::from(".")),
                },
            };

            for name in cfg.unrestricted_profiles() {
                println!(
                    "warning: profile '{name}' has tool_policy = \"unrestricted\": its agents get every tool, any path and no permission checks"
                );
            }

            check_upstreams(&cfg).await;
            check_subscriptions(&cfg, &data_dir).await;

            let mut checked_agents = std::collections::BTreeSet::new();
            for profile in cfg.profiles.values() {
                for agent in &profile.allowed_agents {
                    if agent != "fake" {
                        checked_agents.insert(agent.clone());
                    }
                }
            }

            // Always check Pi's health if Pi is in allowed_agents or configured in [agents.pi]
            if checked_agents.contains("pi") || cfg.agents.contains_key("pi") {
                if !cfg.agents.contains_key("pi") {
                    println!("agent 'pi': unhealthy (no [agents.pi] section)");
                } else {
                    let pi_cfg = cfg.agents.get("pi").cloned().unwrap();
                    let key_resolver = std::sync::Arc::new(gateway::keys::KeyResolver::new());
                    let pi_adapter = gateway::adapters::pi::PiAdapter::new(
                        pi_cfg,
                        &data_dir,
                        key_resolver,
                        cfg.server.start_timeout_seconds,
                    );
                    let health = pi_adapter.health().await;
                    if health.available {
                        println!("agent 'pi': healthy");
                    } else {
                        let msg = health.message.as_deref().unwrap_or("unhealthy");
                        println!("agent 'pi': unhealthy ({msg})");
                    }
                }
            }

            // AGY: its health, and what a config check can know about its limits (decisions 6, 11).
            if let Some(agy_cfg) = cfg.agents.get("agy").cloned() {
                let agy = gateway::adapters::agy_acp::AgyAdapter::new(
                    agy_cfg.clone(),
                    &data_dir,
                    cfg.server.start_timeout_seconds,
                );
                let health = gateway::adapters::Adapter::health(&agy).await;
                if health.available {
                    println!("agent 'agy': healthy");
                } else {
                    let msg = health.message.as_deref().unwrap_or("unhealthy");
                    println!("agent 'agy': unhealthy ({msg})");
                }
                let rules = agy_cfg
                    .resolve_profile_dir("agy", &data_dir)
                    .join(".gemini")
                    .join("GEMINI.md");
                if rules.is_file() {
                    println!(
                        "note: agent 'agy': {} exists in its profile; AGY will also load it",
                        rules.display()
                    );
                }
            } else if checked_agents.contains("agy") {
                println!("agent 'agy': unhealthy (no [agents.agy] section)");
            }
            // Claude: its health only (the login shows on the first turn).
            if let Some(claude_cfg) = cfg.agents.get("claude").cloned() {
                let claude = gateway::adapters::claude::ClaudeAdapter::new(claude_cfg, &data_dir);
                let health = gateway::adapters::Adapter::health(&claude).await;
                if health.available {
                    println!("agent 'claude': healthy");
                } else {
                    let msg = health.message.as_deref().unwrap_or("unhealthy");
                    println!("agent 'claude': unhealthy ({msg})");
                }
            } else if checked_agents.contains("claude") {
                println!("agent 'claude': unhealthy (no [agents.claude] section)");
            }
            for (name, profile) in &cfg.profiles {
                if profile.allowed_agents.iter().any(|a| a == "agy")
                    && profile.tool_policy == gateway::policy::PolicyLevel::None
                {
                    println!(
                        "note: profile '{name}' allows agy with tool_policy = \"none\": AGY's web search runs without a permission request, so the gateway cannot block it"
                    );
                }
            }

            // Each agent's input list, so the flags are visible (decision 9).
            let mut named_agents: std::collections::BTreeSet<String> = cfg.agents.keys().cloned().collect();
            for profile in cfg.profiles.values() {
                named_agents.extend(profile.allowed_agents.iter().cloned());
            }
            for name in &named_agents {
                let default_input = name
                    .parse::<gateway::adapters::AgentKind>()
                    .map(|k| k.default_input())
                    .unwrap_or_else(|_| vec![gateway::adapters::Modality::Text]);
                let input = match cfg.agents.get(name) {
                    Some(a) => a.capabilities.effective_input(&default_input),
                    None => default_input,
                };
                let mut shown = vec![gateway::adapters::Modality::Text];
                shown.extend(
                    input
                        .into_iter()
                        .filter(|m| *m != gateway::adapters::Modality::Text),
                );
                let list: Vec<String> = shown.iter().map(ToString::to_string).collect();
                println!("agent '{name}': input [{}]", list.join(", "));
            }

            for agent in checked_agents {
                if agent == "pi" || agent == "agy" || agent == "claude" {
                    continue;
                }
                if is_command_on_path(&agent) {
                    println!("agent '{agent}': found on PATH");
                } else {
                    println!("agent '{agent}': not found on PATH");
                }
            }

            if cfg.gateway.agent_cooldown {
                let max_dur = std::time::Duration::from_secs(cfg.gateway.agent_cooldown_max_seconds);
                let cooldowns = gateway::router::read_active_cooldowns(
                    &data_dir.join(gateway::router::COOLDOWNS_FILENAME),
                    std::time::SystemTime::now(),
                );
                for (name, entry, remaining) in cooldowns {
                    let remaining = remaining.min(max_dur);
                    println!(
                        "agent '{name}': cooling down ({}), ends in {}",
                        entry.code,
                        gateway::router::format_remaining(remaining)
                    );
                }
            }
            Ok(())
        }
        Commands::Ask {
            prompt,
            model,
            policy,
            client_tool,
            no_stream,
            json,
            profile,
            config,
            url,
        } => {
            handle_ask(AskArgs {
                prompt,
                model,
                policy,
                client_tools: client_tool,
                no_stream,
                json,
                profile_name: profile,
                config,
                url,
            })
            .await
        }
    }
}

/// `gateway check` for the passthrough upstreams: name, host, the key sources, and whether each key
/// resolves now. It prints `ok` or the `KeyError` message, never a value, and makes no network call.
async fn check_upstreams(cfg: &Config) {
    let resolver = gateway::keys::KeyResolver::new();
    for (name, up) in &cfg.models {
        let host = reqwest::Url::parse(up.base_url())
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_default();
        let sources = up.key_sources().unwrap_or_default();
        if sources.is_empty() {
            println!("upstream '{name}': host {host}, no keys (no Authorization header is sent)");
            continue;
        }
        let kinds: Vec<&str> = sources.iter().map(gateway::keys::KeySource::kind).collect();
        let n = sources.len();
        println!(
            "upstream '{name}': host {host}, {n} key{} ({})",
            if n == 1 { "" } else { "s" },
            kinds.join(", ")
        );
        for (i, source) in sources.iter().enumerate() {
            let verdict = match resolver.resolve_source(source).await {
                Ok(_) => "ok".to_string(),
                Err(e) => e.to_string(),
            };
            println!("upstream '{name}': key {} ({}): {verdict}", i + 1, source.kind());
        }
    }
}

fn resolve_data_dir(override_dir: Option<PathBuf>, cfg: &Config) -> Result<PathBuf, String> {
    match override_dir {
        Some(d) => Ok(d),
        None => match cfg.data_dir() {
            Some(d) => Ok(d.to_path_buf()),
            None => config::default_data_dir().map_err(|e| format!("cannot determine data folder: {e}")),
        },
    }
}

/// `gateway check` for configured `[subscriptions.*]`: type, thinking mode, and token status
/// (`logged in (expires in ...)`, `expired (refreshable)`, or `not logged in`), never printing tokens.
async fn check_subscriptions(cfg: &Config, data_dir: &Path) {
    for (name, sub_cfg) in &cfg.subscriptions {
        let store = gateway::subscriptions::oauth::TokenStore::new(data_dir, name);
        let status = gateway::subscriptions::describe_subscription_status(&store).await;
        println!(
            "subscription '{name}': type {}, thinking {}, {status}",
            sub_cfg.kind.as_str(),
            sub_cfg.thinking.as_str()
        );
    }
}

async fn run_sub(
    config: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    action: SubAction,
) -> Result<(), String> {
    let cfg_path = resolve_config_path(config.as_deref())?;
    match action {
        SubAction::Add { name, kind, model } => {
            let opts = gateway::config_edit::subscriptions::AddSubscriptionOptions { kind, models: model };
            if gateway::config_edit::apply(
                &cfg_path,
                |text| gateway::config_edit::subscriptions::add_subscription(text, &name, &opts),
                &|_| Ok(()),
            )? {
                println!("Added subscription '{name}'. Log in with: gateway sub login {name}");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            return Ok(());
        }
        SubAction::Remove { name } => {
            let resolved_data_dir = match data_dir {
                Some(d) => d,
                None => {
                    let text = gateway::config_edit::read_config_text(&cfg_path)?;
                    let cfg = toml::from_str::<Config>(&text).ok();
                    match cfg.as_ref().and_then(Config::data_dir) {
                        Some(d) => d.to_path_buf(),
                        None => config::default_data_dir()
                            .map_err(|e| format!("cannot determine data folder: {e}"))?,
                    }
                }
            };
            let store = gateway::subscriptions::oauth::TokenStore::new(&resolved_data_dir, &name);
            let has_login = store.token_path().exists();
            if gateway::config_edit::apply(
                &cfg_path,
                |text| gateway::config_edit::subscriptions::remove_subscription(text, &name, has_login),
                &|_| Ok(()),
            )? {
                println!("Removed subscription '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            return Ok(());
        }
        _ => {}
    }

    let cfg = Config::load_from_path(&cfg_path)
        .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;
    let data_dir = resolve_data_dir(data_dir, &cfg)?;

    match action {
        SubAction::Add { .. } | SubAction::Remove { .. } => unreachable!(),
        SubAction::Login { name, headless } => {
            let sub_cfg = cfg.subscriptions.get(&name).ok_or_else(|| {
                format!(
                    "subscription '{name}' is not configured in '{}'",
                    cfg_path.display()
                )
            })?;
            let mut stdout = std::io::stdout();
            let (state, now) = match sub_cfg.kind {
                config::SubscriptionKind::Anthropic => {
                    let sub = gateway::subscriptions::anthropic::AnthropicSubscription::new(&name, &data_dir);
                    let state = if headless {
                        let mut stdin = std::io::BufReader::new(std::io::stdin());
                        sub.login_headless(&mut stdin, &mut stdout)
                            .await
                            .map_err(|e| e.to_string())?
                    } else {
                        let browser = gateway::subscriptions::oauth::SystemBrowserOpener;
                        sub.login(&browser, &mut stdout)
                            .await
                            .map_err(|e| e.to_string())?
                    };
                    (state, sub.store().now_unix())
                }
                config::SubscriptionKind::Antigravity => {
                    let sub =
                        gateway::subscriptions::antigravity::AntigravitySubscription::new(&name, &data_dir);
                    let state = if headless {
                        let mut stdin = std::io::BufReader::new(std::io::stdin());
                        sub.login_headless(&mut stdin, &mut stdout)
                            .await
                            .map_err(|e| e.to_string())?
                    } else {
                        let browser = gateway::subscriptions::oauth::SystemBrowserOpener;
                        sub.login(&browser, &mut stdout)
                            .await
                            .map_err(|e| e.to_string())?
                    };
                    (state, sub.store().now_unix())
                }
            };
            let rem =
                gateway::subscriptions::format_duration_short(state.expires_at_unix.saturating_sub(now));
            match state.eligibility.as_deref() {
                Some("validation_required") => {
                    println!(
                        "Logged in to subscription '{name}' (expires in {rem}), not eligible: verification required."
                    );
                }
                Some(other) if other != "ok" => {
                    println!(
                        "Logged in to subscription '{name}' (expires in {rem}), not eligible: {}.",
                        other.replace('_', " ")
                    );
                }
                _ => {
                    println!("Logged in to subscription '{name}' (expires in {rem}).");
                }
            }
            Ok(())
        }
        SubAction::Status => {
            if cfg.subscriptions.is_empty() {
                println!("No subscriptions configured.");
                return Ok(());
            }
            for (name, sub_cfg) in &cfg.subscriptions {
                let store = gateway::subscriptions::oauth::TokenStore::new(&data_dir, name);
                let status = gateway::subscriptions::describe_subscription_status(&store).await;
                println!("{name} ({}): {status}", sub_cfg.kind.as_str());
            }
            Ok(())
        }
        SubAction::Logout { name } => {
            if !cfg.subscriptions.contains_key(&name) {
                return Err(format!(
                    "subscription '{name}' is not configured in '{}'",
                    cfg_path.display()
                ));
            }
            let store = gateway::subscriptions::oauth::TokenStore::new(&data_dir, &name);
            let existed = store.logout().await.map_err(|e| e.to_string())?;
            if existed {
                println!("Logged out of subscription '{name}'.");
            } else {
                println!("Subscription '{name}' was not logged in.");
            }
            Ok(())
        }
    }
}

async fn run_usage(json: bool, config: Option<PathBuf>, data_dir: Option<PathBuf>) -> Result<(), String> {
    let cfg_path = resolve_config_path(config.as_deref())?;
    let cfg = Config::load_from_path(&cfg_path)
        .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;
    let data_dir = resolve_data_dir(data_dir, &cfg)?;

    let registry = gateway::subscriptions::SubscriptionRegistry::from_config(&cfg, &data_dir);
    let reports = registry.all_usage().await;
    if json {
        let formatted = serde_json::to_string_pretty(&reports).map_err(|e| format!("json error: {e}"))?;
        println!("{formatted}");
    } else {
        print!("{}", gateway::subscriptions::format_usage_reports(&reports));
    }
    Ok(())
}

fn run_traffic(action: TrafficAction) -> Result<(), String> {
    match action {
        TrafficAction::Clear { config, data_dir } => {
            let resolved_data_dir = match data_dir {
                Some(d) => d,
                None => match config {
                    Some(cfg_path) => {
                        let cfg = Config::load_from_path(&cfg_path)
                            .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;
                        resolve_data_dir(None, &cfg)?
                    }
                    None => {
                        let cfg_path = resolve_config_path(None)?;
                        if cfg_path.exists() {
                            let cfg = Config::load_from_path(&cfg_path).map_err(|e| {
                                format!("failed to load config at '{}': {e}", cfg_path.display())
                            })?;
                            resolve_data_dir(None, &cfg)?
                        } else {
                            config::default_data_dir()
                                .map_err(|e| format!("cannot determine data folder: {e}"))?
                        }
                    }
                },
            };
            let stats = gateway::traffic::clear_traffic_dir(&resolved_data_dir.join("traffic"))
                .map_err(|e| format!("failed to clear traffic files: {e}"))?;
            if stats.deleted_files == 0 {
                println!("No traffic files to clear.");
            } else {
                let noun = if stats.deleted_files == 1 { "file" } else { "files" };
                println!(
                    "Cleared {} traffic {noun} ({} bytes).",
                    stats.deleted_files, stats.freed_bytes
                );
            }
            Ok(())
        }
    }
}

async fn run_dashboard(
    show: bool,
    port: Option<u16>,
    config: Option<PathBuf>,
    data_dir: Option<PathBuf>,
) -> Result<(), String> {
    let cfg_path = resolve_config_path(config.as_deref())?;
    let cfg = Config::load_from_path(&cfg_path)
        .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;
    let data_dir = resolve_data_dir(data_dir, &cfg)?;
    let opener = gateway::subscriptions::oauth::SystemBrowserOpener;
    match gateway::dashboard::open_dashboard(&cfg_path, &cfg, &data_dir, port, show, &opener).await? {
        gateway::dashboard::DashboardOutcome::Url(url) => println!("{url}"),
        gateway::dashboard::DashboardOutcome::Opened(base_url) => println!("Opened {base_url}"),
    }
    Ok(())
}

fn workspace_overlap_check<'a>(path: &'a Path) -> impl Fn(&Config) -> Result<(), String> + 'a {
    move |cfg: &Config| -> Result<(), String> {
        let data_dir = match cfg.data_dir() {
            Some(d) => d.to_path_buf(),
            None => config::default_data_dir().map_err(|e| format!("cannot determine data folder: {e}"))?,
        };
        cfg.check_workspace_overlap(&protected_dirs(path, &data_dir), None)
            .map_err(|e| e.to_string())
    }
}

fn resolve_workspaces(raw: Vec<String>) -> Result<Vec<String>, String> {
    let mut out = Vec::with_capacity(raw.len());
    for w in raw {
        // A relative folder would depend on where `serve` starts, so store it absolute.
        let abs = std::path::absolute(&w).map_err(|e| format!("cannot resolve workspace '{w}': {e}"))?;
        out.push(abs.to_string_lossy().into_owned());
    }
    Ok(out)
}

fn run_profile(action: ProfileAction) -> Result<(), String> {
    use gateway::profiles;
    match action {
        ProfileAction::Add {
            name,
            from,
            policy,
            agents,
            default_agent,
            workspace,
            conversation_key,
            config,
        } => {
            let path = resolve_config_path(config.as_deref())?;
            let workspaces = resolve_workspaces(workspace)?;
            let opts = profiles::AddOptions {
                from,
                policy,
                agents,
                default_agent,
                workspaces,
                conversation_key,
            };
            // `add` also refuses what `serve` would refuse for a workspace folder.
            let overlap = workspace_overlap_check(&path);
            if profiles::apply(&path, |text| profiles::add_profile(text, &name, &opts), &overlap)? {
                println!("Added profile '{name}'. Get its token with: gateway token {name}");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
        ProfileAction::List { config } => {
            let path = resolve_config_path(config.as_deref())?;
            for row in profiles::list_profiles(&path)? {
                println!("{}", row.line());
            }
            Ok(())
        }
        ProfileAction::Show { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            let details = profiles::show_profile(&path, &name)?;
            println!("{}", details.format());
            Ok(())
        }
        ProfileAction::Set {
            name,
            policy,
            agents,
            default_agent,
            add_workspace,
            remove_workspace,
            add_model,
            remove_model,
            add_subscription,
            remove_subscription,
            alias,
            unalias,
            conversation_key,
            deadline,
            config,
        } => {
            let path = resolve_config_path(config.as_deref())?;
            let add_workspaces = resolve_workspaces(add_workspace)?;
            let remove_workspaces = resolve_workspaces(remove_workspace)?;
            let mut aliases = Vec::with_capacity(alias.len());
            for raw in alias {
                aliases.push(profiles::parse_alias_arg(&raw)?);
            }
            let opts = profiles::SetOptions {
                policy,
                agents,
                default_agent,
                add_workspaces,
                remove_workspaces,
                add_models: add_model,
                remove_models: remove_model,
                add_subscriptions: add_subscription,
                remove_subscriptions: remove_subscription,
                aliases,
                unaliases: unalias,
                conversation_key,
                deadline,
            };
            let overlap = workspace_overlap_check(&path);
            match profiles::apply_with_output(
                &path,
                |text| profiles::set_profile(text, &name, &opts),
                &overlap,
            )? {
                Some(widenings) => {
                    println!("Updated profile '{name}'.");
                    for line in widenings {
                        println!("{line}");
                    }
                    println!("{RESTART_NOTE}");
                }
                None => println!("Nothing changed."),
            }
            Ok(())
        }
        ProfileAction::Remove { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            if profiles::apply(&path, |text| profiles::remove_profile(text, &name), &|_| Ok(()))? {
                println!("Removed profile '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
        ProfileAction::Rotate { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            if profiles::apply(&path, |text| profiles::rotate_profile(text, &name), &|_| Ok(()))? {
                println!(
                    "Rotated the token for '{name}'. Clients using the old token will get 401 once serve restarts."
                );
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
    }
}

fn run_agent(action: AgentAction) -> Result<(), String> {
    use gateway::config_edit::{self, agents};
    match action {
        AgentAction::List { config } => {
            let path = resolve_config_path(config.as_deref())?;
            let rows = agents::list_agents(&path)?;
            if rows.is_empty() {
                println!("No agents configured.");
            } else {
                for row in rows {
                    println!("{}", row.line());
                }
            }
            Ok(())
        }
        AgentAction::Set {
            name,
            provider,
            model,
            key,
            profile_dir,
            load_profile_extensions,
            config,
        } => {
            let path = resolve_config_path(config.as_deref())?;
            let opts = agents::SetAgentOptions {
                provider,
                model,
                key,
                profile_dir,
                load_profile_extensions,
            };
            match config_edit::apply_with_output(
                &path,
                |text| agents::set_agent(text, &name, &opts),
                &|_| Ok(()),
            )? {
                Some(widenings) => {
                    println!("Updated agent '{name}'.");
                    for line in widenings {
                        println!("{line}");
                    }
                    println!("{RESTART_NOTE}");
                }
                None => println!("Nothing changed."),
            }
            Ok(())
        }
        AgentAction::Remove { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            if config_edit::apply(&path, |text| agents::remove_agent(text, &name), &|_| Ok(()))? {
                println!("Removed agent '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
    }
}

fn run_upstream(action: UpstreamAction) -> Result<(), String> {
    use gateway::config_edit::{self, upstreams};
    match action {
        UpstreamAction::List { config } => {
            let path = resolve_config_path(config.as_deref())?;
            let rows = upstreams::list_upstreams(&path)?;
            if rows.is_empty() {
                println!("No upstreams configured.");
            } else {
                for row in rows {
                    println!("{}", row.line());
                }
            }
            Ok(())
        }
        UpstreamAction::Add {
            name,
            base_url,
            key,
            model,
            config,
        } => {
            let path = resolve_config_path(config.as_deref())?;
            let opts = upstreams::AddUpstreamOptions {
                base_url,
                keys: key,
                models: model,
            };
            if config_edit::apply(&path, |text| upstreams::add_upstream(text, &name, &opts), &|_| {
                Ok(())
            })? {
                println!("Added upstream '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
        UpstreamAction::Remove { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            if config_edit::apply(&path, |text| upstreams::remove_upstream(text, &name), &|_| Ok(()))? {
                println!("Removed upstream '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
    }
}

fn run_chain(action: ChainAction) -> Result<(), String> {
    use gateway::config_edit::{self, chains};
    match action {
        ChainAction::List { config } => {
            let path = resolve_config_path(config.as_deref())?;
            let rows = chains::list_chains(&path)?;
            if rows.is_empty() {
                println!("No chains configured.");
            } else {
                for row in rows {
                    println!("{}", row.line());
                }
            }
            Ok(())
        }
        ChainAction::Set {
            name,
            entries,
            cooldown,
            allow,
            config,
        } => {
            let path = resolve_config_path(config.as_deref())?;
            let opts = chains::SetChainOptions {
                models: entries,
                cooldown_seconds: cooldown,
                allow,
            };
            match config_edit::apply_with_output(
                &path,
                |text| chains::set_chain(text, &name, &opts),
                &|_| Ok(()),
            )? {
                Some(outcome) => {
                    println!("Set chain '{name}'.");
                    for line in outcome.widenings {
                        println!("{line}");
                    }
                    if !outcome.unreachable_profiles.is_empty() {
                        println!(
                            "note: profiles that cannot reach chain '{name}': {} (pass --allow <profile> or update via `gateway profile set`)",
                            outcome.unreachable_profiles.join(", ")
                        );
                    }
                    println!("{RESTART_NOTE}");
                }
                None => println!("Nothing changed."),
            }
            Ok(())
        }
        ChainAction::Remove { name, config } => {
            let path = resolve_config_path(config.as_deref())?;
            if config_edit::apply(&path, |text| chains::remove_chain(text, &name), &|_| Ok(()))? {
                println!("Removed chain '{name}'.");
                println!("{RESTART_NOTE}");
            } else {
                println!("Nothing changed.");
            }
            Ok(())
        }
    }
}

struct AskArgs {
    prompt: String,
    model: Option<String>,
    policy: Option<String>,
    client_tools: Vec<String>,
    no_stream: bool,
    json: bool,
    profile_name: String,
    config: Option<PathBuf>,
    url: Option<String>,
}

async fn handle_ask(args: AskArgs) -> Result<(), String> {
    let cfg_path = resolve_config_path(args.config.as_deref())?;
    let cfg = Config::load_from_path(&cfg_path)
        .map_err(|e| format!("failed to load config at '{}': {e}", cfg_path.display()))?;

    let profile = cfg
        .profiles
        .get(&args.profile_name)
        .ok_or_else(|| format!("profile '{}' not found in config", args.profile_name))?;

    let token_str = profile.token.expose_secret();

    let base_url = match args.url {
        Some(u) => u.trim_end_matches('/').to_string(),
        None => {
            let host = if cfg.server.bind.contains(':') && !cfg.server.bind.starts_with('[') {
                format!("[{}]", cfg.server.bind)
            } else {
                cfg.server.bind.clone()
            };
            format!("http://{host}:{}", cfg.server.port)
        }
    };
    let endpoint = format!("{base_url}/v1/chat/completions");

    let tools: Option<Vec<serde_json::Value>> = if args.client_tools.is_empty() {
        None
    } else {
        Some(
            args.client_tools
                .into_iter()
                .map(|name| {
                    serde_json::json!({
                        "type": "function",
                        "function": {
                            "name": name,
                            "parameters": {
                                "type": "object",
                                "properties": {}
                            }
                        }
                    })
                })
                .collect(),
        )
    };

    let model = args.model.unwrap_or_else(|| cfg.gateway.model_name.clone());
    let mut request_body = serde_json::json!({
        "model": model,
        "messages": [
            {
                "role": "user",
                "content": args.prompt
            }
        ],
        "stream": !args.no_stream
    });

    if let Some(t) = tools {
        request_body["tools"] = serde_json::Value::Array(t);
    }
    if !args.no_stream {
        request_body["stream_options"] = serde_json::json!({
            "include_usage": true
        });
    }

    let client = reqwest::Client::new();
    let mut builder = client
        .post(&endpoint)
        .header("Authorization", format!("Bearer {token_str}"))
        .header("Content-Type", "application/json");
    if let Some(policy) = &args.policy {
        builder = builder.header(gateway::policy::POLICY_HEADER, policy.as_str());
    }
    let resp = builder
        .json(&request_body)
        .send()
        .await
        .map_err(|e| format!("failed to send request to {endpoint}: {e}"))?;

    let status = resp.status();
    if !status.is_success() {
        let err_text = resp
            .text()
            .await
            .unwrap_or_else(|_| "cannot read error response".to_string());
        return Err(format!("request failed with status {status}: {err_text}"));
    }

    if args.no_stream {
        let resp_bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("failed to read response body: {e}"))?;

        if args.json {
            let resp_str = String::from_utf8_lossy(&resp_bytes);
            println!("{resp_str}");
        } else {
            let parsed: gateway::api::types::ChatCompletionResponse =
                serde_json::from_slice(&resp_bytes).map_err(|e| format!("failed to parse response: {e}"))?;

            let mut printed_nonempty_text = false;
            let mut ended_with_newline = false;

            for choice in parsed.choices {
                if let Some(content) = choice.message.content
                    && !content.is_empty()
                {
                    print!("{content}");
                    printed_nonempty_text = true;
                    ended_with_newline = content.ends_with('\n');
                }
                if let Some(tool_calls) = choice.message.tool_calls {
                    if printed_nonempty_text && !ended_with_newline {
                        println!();
                        ended_with_newline = true;
                    }
                    for call in tool_calls {
                        let line = serde_json::to_string(&call).map_err(|e| e.to_string())?;
                        println!("{line}");
                    }
                }
            }

            if printed_nonempty_text && !ended_with_newline {
                println!();
            }
        }
    } else {
        use futures::StreamExt;
        use std::io::Write;

        let mut stream = resp.bytes_stream();
        let mut buffer = String::new();
        let mut printed_nonempty_text = false;
        let mut ended_with_newline = false;
        let mut pending_tools: std::collections::BTreeMap<usize, (Option<String>, Option<String>, String)> =
            std::collections::BTreeMap::new();

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| format!("stream error: {e}"))?;
            buffer.push_str(&String::from_utf8_lossy(&chunk));

            while let Some(pos) = buffer.find("\n\n") {
                let event = buffer[..pos].to_string();
                buffer.drain(..pos + 2);

                for line in event.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty() || trimmed.starts_with(':') {
                        continue;
                    }
                    if let Some(data) = trimmed.strip_prefix("data:") {
                        let data = data.trim();
                        if data == "[DONE]" {
                            break;
                        }
                        if let Ok(val) = serde_json::from_str::<serde_json::Value>(data)
                            && let Some(err) = val.get("error")
                        {
                            let msg = err
                                .get("message")
                                .and_then(|m| m.as_str())
                                .unwrap_or("unknown stream error");
                            return Err(format!("stream error: {msg}"));
                        }
                        if args.json {
                            println!("{data}");
                        } else if let Ok(chunk_val) =
                            serde_json::from_str::<gateway::api::types::ChatCompletionChunk>(data)
                        {
                            for choice in chunk_val.choices {
                                if let Some(content) = choice.delta.content
                                    && !content.is_empty()
                                {
                                    print!("{content}");
                                    let _ = std::io::stdout().flush();
                                    printed_nonempty_text = true;
                                    ended_with_newline = content.ends_with('\n');
                                }
                                if let Some(tool_calls) = choice.delta.tool_calls {
                                    for tc in tool_calls {
                                        let entry = pending_tools.entry(tc.index).or_insert((
                                            None,
                                            None,
                                            String::new(),
                                        ));
                                        if let Some(id) = tc.id {
                                            entry.0 = Some(id);
                                        }
                                        if let Some(func) = tc.function {
                                            if let Some(name) = func.name {
                                                entry.1 = Some(name);
                                            }
                                            if let Some(args) = func.arguments {
                                                entry.2.push_str(&args);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if printed_nonempty_text && !ended_with_newline {
            println!();
        }

        // Output any accumulated tool calls as one JSON line each
        for (_, (id, name, args)) in pending_tools {
            let tc = serde_json::json!({
                "id": id.unwrap_or_else(|| "call_0".to_string()),
                "type": "function",
                "function": {
                    "name": name.unwrap_or_default(),
                    "arguments": args,
                }
            });
            println!("{}", serde_json::to_string(&tc).unwrap_or_default());
        }
    }

    Ok(())
}
