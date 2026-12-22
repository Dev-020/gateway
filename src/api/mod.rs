//! HTTP API routing, error mapping, and middleware.

pub mod auth;
pub mod chat;
pub mod errors;
pub mod models;
pub mod sse;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};

use crate::adapters::{
    Adapter, AgentKind, agy_acp::AgyAdapter, claude::ClaudeAdapter, fake::FakeAdapter, pi::PiAdapter,
};
use crate::config::Config;
use crate::conversations::ConversationsManager;
use crate::dashboard::Dashboard;
use crate::keys::KeyResolver;
use crate::passthrough::{Passthrough, PassthroughOptions};
use crate::secret::SecretVault;
use crate::subscriptions::SubscriptionRegistry;
use crate::supervisor::Supervisor;
use crate::traffic::TrafficLog;
use errors::OpenAiErrorResponse;

/// Shared application state across API handlers and middleware.
pub struct AppState {
    pub config: Config,
    pub adapter: Arc<dyn Adapter>,
    pub supervisor: Supervisor,
    pub conversations: ConversationsManager,
    /// The models passthrough: the one HTTP client (native TLS), key rotation and model caches.
    pub passthrough: Passthrough,
    /// Configured subscription providers (`[subscriptions.*]`).
    pub subscriptions: Arc<SubscriptionRegistry>,
    /// Client-side traffic capture log (disabled unless `[dashboard] capture = true`).
    pub traffic: TrafficLog,
    /// Exact secrets held or resolved by the gateway, used for traffic redaction.
    pub secrets: SecretVault,
    /// The monitoring dashboard: `None` unless `[dashboard] enabled` on a loopback bind.
    pub dashboard: Option<Arc<Dashboard>>,
}

/// Fallback 404 handler returning an OpenAI-style error envelope.
async fn not_found_handler() -> impl IntoResponse {
    let (status, body) = OpenAiErrorResponse::route_not_found("The requested endpoint was not found.");
    (status, body)
}

/// Middleware ensuring 413 responses include `Connection: close`.
async fn body_limit_middleware(
    _state: State<Arc<AppState>>,
    req: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let mut res = next.run(req).await;
    if res.status() == StatusCode::PAYLOAD_TOO_LARGE {
        res.headers_mut()
            .insert(header::CONNECTION, header::HeaderValue::from_static("close"));
    }
    res
}

/// Construct the default Axum application router with a FakeAdapter.
///
/// `data_dir` is where empty work folders go (`<data_dir>/work/`); the caller resolves it.
pub fn router(config: Config, data_dir: std::path::PathBuf) -> Router {
    router_with_data_dir(config, data_dir)
}

/// Construct the default Axum application router with an explicit data directory.
pub fn router_with_data_dir(config: Config, data_dir: std::path::PathBuf) -> Router {
    let key_resolver = Arc::new(KeyResolver::new());
    let fake_adapter = Arc::new(FakeAdapter::default());
    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Fake, fake_adapter.clone());

    if let Some(pi_cfg) = config.agents.get("pi").cloned() {
        let pi_adapter = Arc::new(PiAdapter::new(
            pi_cfg,
            &data_dir,
            key_resolver.clone(),
            config.server.start_timeout_seconds,
        ));
        adapters.insert(AgentKind::Pi, pi_adapter);
    }

    if let Some(agy_cfg) = config.agents.get("agy").cloned() {
        let agy_adapter = Arc::new(AgyAdapter::new(
            agy_cfg,
            &data_dir,
            config.server.start_timeout_seconds,
        ));
        adapters.insert(AgentKind::Agy, agy_adapter);
    }

    if let Some(claude_cfg) = config.agents.get("claude").cloned() {
        adapters.insert(
            AgentKind::Claude,
            Arc::new(ClaudeAdapter::new(claude_cfg, &data_dir)),
        );
    }

    let supervisor = Supervisor::new_with_adapters(config.server.clone(), adapters);
    let conversations = ConversationsManager::new(config.clone(), supervisor.clone(), data_dir);
    let subscriptions = Arc::new(SubscriptionRegistry::from_config(
        &config,
        conversations.data_dir(),
    ));
    build_router_full(
        config,
        supervisor,
        conversations,
        fake_adapter,
        PassthroughOptions::default(),
        subscriptions,
        None,
        Some(key_resolver),
    )
}

/// Construct the Axum application router with a specific fake adapter (useful for testing cancellation).
pub fn router_with_fake(config: Config, fake: FakeAdapter, data_dir: std::path::PathBuf) -> Router {
    router_with_adapter(config, Arc::new(fake), data_dir)
}

/// Construct the Axum application router with an adapter and an explicit data directory.
pub fn router_with_adapter(
    config: Config,
    adapter: Arc<dyn Adapter>,
    data_dir: std::path::PathBuf,
) -> Router {
    let supervisor = Supervisor::new(config.server.clone(), adapter.clone());
    let conversations = ConversationsManager::new(config.clone(), supervisor.clone(), data_dir);
    router_with_conversations(config, supervisor, conversations, adapter)
}

/// The same as [`router_with_adapter`].
pub fn router_with_adapter_and_data_dir(
    config: Config,
    adapter: Arc<dyn Adapter>,
    data_dir: std::path::PathBuf,
) -> Router {
    router_with_adapter(config, adapter, data_dir)
}

/// The same as [`router_with_adapter`], with the passthrough's model-list cache lifetime set (the
/// default is 5 minutes); for tests.
pub fn router_with_adapter_and_model_ttl(
    config: Config,
    adapter: Arc<dyn Adapter>,
    data_dir: std::path::PathBuf,
    model_cache_ttl: std::time::Duration,
) -> Router {
    router_with_adapter_and_passthrough_options(
        config,
        adapter,
        data_dir,
        PassthroughOptions {
            model_cache_ttl,
            ..PassthroughOptions::default()
        },
    )
}

/// The same as [`router_with_adapter`], with the passthrough's cache lifetime and clock set; for
/// tests.
pub fn router_with_adapter_and_passthrough_options(
    config: Config,
    adapter: Arc<dyn Adapter>,
    data_dir: std::path::PathBuf,
    options: PassthroughOptions,
) -> Router {
    let supervisor = Supervisor::new(config.server.clone(), adapter.clone());
    let conversations = ConversationsManager::new(config.clone(), supervisor.clone(), data_dir);
    let subscriptions = Arc::new(SubscriptionRegistry::from_config(
        &config,
        conversations.data_dir(),
    ));
    build_router(config, supervisor, conversations, adapter, options, subscriptions)
}

/// Construct the Axum application router with an explicit [`SubscriptionRegistry`] (for tests).
pub fn router_with_subscriptions(
    config: Config,
    data_dir: std::path::PathBuf,
    subscriptions: Arc<SubscriptionRegistry>,
) -> Router {
    router_with_passthrough_and_subscriptions(config, data_dir, PassthroughOptions::default(), subscriptions)
}

/// Construct the Axum application router with explicit [`PassthroughOptions`] and
/// [`SubscriptionRegistry`] (for mixed-chain tests).
pub fn router_with_passthrough_and_subscriptions(
    config: Config,
    data_dir: std::path::PathBuf,
    options: PassthroughOptions,
    subscriptions: Arc<SubscriptionRegistry>,
) -> Router {
    let adapter: Arc<dyn Adapter> = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(config.server.clone(), adapter.clone());
    let conversations = ConversationsManager::new(config.clone(), supervisor.clone(), data_dir);
    build_router(config, supervisor, conversations, adapter, options, subscriptions)
}

/// Construct the Axum application router with custom supervisor and conversations manager.
pub fn router_with_conversations(
    config: Config,
    supervisor: Supervisor,
    conversations: ConversationsManager,
    adapter: Arc<dyn Adapter>,
) -> Router {
    let subscriptions = Arc::new(SubscriptionRegistry::from_config(
        &config,
        conversations.data_dir(),
    ));
    build_router(
        config,
        supervisor,
        conversations,
        adapter,
        PassthroughOptions::default(),
        subscriptions,
    )
}

/// Construct the Axum application router with an explicit [`TrafficLog`] (for tests).
pub fn router_with_traffic(
    config: Config,
    supervisor: Supervisor,
    conversations: ConversationsManager,
    adapter: Arc<dyn Adapter>,
    traffic: TrafficLog,
) -> Router {
    let subscriptions = Arc::new(SubscriptionRegistry::from_config(
        &config,
        conversations.data_dir(),
    ));
    build_router_full(
        config,
        supervisor,
        conversations,
        adapter,
        PassthroughOptions::default(),
        subscriptions,
        Some(traffic),
        None,
    )
}

/// Construct the Axum application router with explicit [`PassthroughOptions`],
/// [`SubscriptionRegistry`], and [`TrafficLog`] (for tests).
pub fn router_with_passthrough_subscriptions_and_traffic(
    config: Config,
    data_dir: std::path::PathBuf,
    options: PassthroughOptions,
    subscriptions: Arc<SubscriptionRegistry>,
    traffic: TrafficLog,
) -> Router {
    let adapter: Arc<dyn Adapter> = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(config.server.clone(), adapter.clone());
    let conversations = ConversationsManager::new(config.clone(), supervisor.clone(), data_dir);
    build_router_full(
        config,
        supervisor,
        conversations,
        adapter,
        options,
        subscriptions,
        Some(traffic),
        None,
    )
}

fn seed_secret_vault(config: &Config) -> SecretVault {
    let vault = SecretVault::new();
    for profile in config.profiles.values() {
        vault.insert(profile.token.expose_secret());
    }
    for up in config.models.values() {
        if let Ok(sources) = up.key_sources() {
            for src in &sources {
                if let Some(secret) = KeyResolver::try_resolve_static(src) {
                    vault.insert(secret.expose_secret());
                }
            }
        }
    }
    for agent in config.agents.values() {
        if let Ok(Some(src)) = agent.key_source()
            && let Some(secret) = KeyResolver::try_resolve_static(&src)
        {
            vault.insert(secret.expose_secret());
        }
    }
    vault
}

fn build_router(
    config: Config,
    supervisor: Supervisor,
    conversations: ConversationsManager,
    adapter: Arc<dyn Adapter>,
    options: PassthroughOptions,
    subscriptions: Arc<SubscriptionRegistry>,
) -> Router {
    build_router_full(
        config,
        supervisor,
        conversations,
        adapter,
        options,
        subscriptions,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_router_full(
    config: Config,
    supervisor: Supervisor,
    conversations: ConversationsManager,
    adapter: Arc<dyn Adapter>,
    options: PassthroughOptions,
    subscriptions: Arc<SubscriptionRegistry>,
    traffic_override: Option<TrafficLog>,
    pi_key_resolver: Option<Arc<KeyResolver>>,
) -> Router {
    let traffic = traffic_override
        .unwrap_or_else(|| TrafficLog::start(&conversations.data_dir().join("traffic"), &config.dashboard));
    let secrets = seed_secret_vault(&config);
    let passthrough = Passthrough::new(&config.models, options);
    passthrough.attach_secret_vault(secrets.clone());
    subscriptions.attach_secret_vault(secrets.clone());
    if let Some(resolver) = pi_key_resolver {
        resolver.attach_secret_vault(secrets.clone());
    }

    let dashboard = Dashboard::start(&config, conversations.data_dir(), &secrets);

    let shared_state = Arc::new(AppState {
        config,
        adapter,
        supervisor,
        conversations,
        passthrough,
        subscriptions,
        traffic,
        secrets,
        dashboard,
    });

    // Protected API routes including fallback so auth applies to all routes
    let api_routes = Router::new()
        .route("/v1/models", get(models::list_models))
        .route("/models", get(models::list_models))
        .route("/v1/chat/completions", post(chat::chat_completions))
        .route("/chat/completions", post(chat::chat_completions))
        .method_not_allowed_fallback(not_found_handler)
        .fallback(not_found_handler)
        .layer(middleware::from_fn_with_state(
            shared_state.clone(),
            auth::auth_middleware,
        ));

    let mut app = Router::new().merge(api_routes);
    // Not added when the dashboard is off, so its paths answer like any unknown path. They are
    // outside the profile authentication: the dashboard has its own token.
    if shared_state.dashboard.is_some() {
        app = app.merge(crate::dashboard::api::routes(shared_state.clone()));
    }
    app.layer(middleware::from_fn_with_state(
        shared_state.clone(),
        body_limit_middleware,
    ))
    .with_state(shared_state)
}
