//! Handlers for `GET /v1/models` and `GET /models`.
//!
//! Decision 7 (P1) and #013:
//! Returns `{"object":"list","data":[{"id":…,"object":"model","owned_by":"gateway"}]}`
//! with `<model_name>`, `<model_name>/<agent>` for each of the profile's `allowed_agents`,
//! and the profile's aliases. `model_name` is `[gateway] model_name` (default
//! [`crate::config::DEFAULT_MODEL_NAME`]).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    Json,
    extract::{Extension, State},
    response::IntoResponse,
};

use crate::api::AppState;
use crate::api::auth::AuthenticatedProfile;
use crate::api::types::{ModelCard, ModelListResponse};

pub async fn list_models(
    State(state): State<Arc<AppState>>,
    Extension(auth_profile): Extension<AuthenticatedProfile>,
) -> impl IntoResponse {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let model_name = &state.config.gateway.model_name;
    let mut model_ids = Vec::new();
    let mut seen = HashSet::new();

    // 1. `<model_name>` always present
    model_ids.push(model_name.clone());
    seen.insert(model_name.clone());

    // 2. `<model_name>/<agent>` for each allowed agent
    for agent in &auth_profile.profile.allowed_agents {
        let id = format!("{model_name}/{agent}");
        if seen.insert(id.clone()) {
            model_ids.push(id);
        }
    }

    // 3. Profile aliases (subscription and subscription-chain aliases are listed only when allowed)
    for (alias, target) in &auth_profile.profile.aliases {
        if !alias_visible_in_models(&state, &auth_profile.profile, target) {
            continue;
        }
        if seen.insert(alias.clone()) {
            model_ids.push(alias.clone());
        }
    }

    let mut data: Vec<ModelCard> = model_ids
        .into_iter()
        .map(|id| ModelCard {
            id,
            object: "model".to_string(),
            created: now,
            owned_by: "gateway".to_string(),
        })
        .collect();

    // 4. Passthrough models: each upstream the profile allows, fetched concurrently, in the
    //    config's order; filtered by the allowlist and deduplicated (first wins).
    let profile = &auth_profile.profile;
    let passthrough = &state.passthrough;
    let lists = futures::future::join_all(
        state
            .config
            .models
            .iter()
            .filter(|(name, _)| {
                profile
                    .models
                    .iter()
                    .any(|p| p.split('/').next() == Some(name.as_str()))
            })
            .map(|(name, up)| async move { (name, passthrough.model_ids(name, up).await) }),
    )
    .await;
    for (name, ids) in lists {
        for id in ids {
            let full = format!("{name}/{id}");
            if profile.allows_model(&full) && seen.insert(full.clone()) {
                data.push(ModelCard {
                    id: full,
                    object: "model".to_string(),
                    created: now,
                    owned_by: name.clone(),
                });
            }
        }
    }

    // 5. Subscription models: each configured subscription the profile allows, fetched
    //    concurrently, filtered by `allows_subscription` and deduplicated.
    let sub_lists = futures::future::join_all(
        state
            .subscriptions
            .iter()
            .filter(|(name, _)| {
                profile
                    .subscriptions
                    .iter()
                    .any(|p| p.split('/').next() == Some(*name))
            })
            .map(|(name, provider)| async move { (name, provider.model_ids().await) }),
    )
    .await;
    for (name, ids) in sub_lists {
        for id in ids {
            let full = format!("{name}/{id}");
            if profile.allows_subscription(&full) && seen.insert(full.clone()) {
                data.push(ModelCard {
                    id: full,
                    object: "model".to_string(),
                    created: now,
                    owned_by: name.to_string(),
                });
            }
        }
        // Exact level ids named in the profile's `subscriptions` list, right after this
        // subscription's plain ids, in the profile's order. Wildcards never list level ids.
        let prefix = format!("{name}/");
        let exact_ids: Vec<String> = profile
            .subscriptions
            .iter()
            .filter_map(|p| p.strip_prefix(&prefix))
            .filter(|id| !id.contains('*') && !id.is_empty())
            .map(str::to_string)
            .collect();
        if !exact_ids.is_empty()
            && let Some(provider) = state.subscriptions.get(name)
        {
            for id in provider.extra_model_ids(&exact_ids).await {
                let full = format!("{name}/{id}");
                if profile.allows_subscription(&full) && seen.insert(full.clone()) {
                    data.push(ModelCard {
                        id: full,
                        object: "model".to_string(),
                        created: now,
                        owned_by: name.to_string(),
                    });
                }
            }
        }
    }

    // 6. The fallback chains the profile allows, by name.
    for chain in state.config.chains.keys() {
        if profile.allows_model(chain) && seen.insert(chain.clone()) {
            data.push(ModelCard {
                id: chain.clone(),
                object: "model".to_string(),
                created: now,
                owned_by: "gateway".to_string(),
            });
        }
    }

    Json(ModelListResponse {
        object: "list".to_string(),
        data,
    })
}

fn alias_visible_in_models(state: &AppState, profile: &crate::config::ProfileConfig, target: &str) -> bool {
    if state.subscriptions.split(target).is_some() {
        return profile.allows_subscription(target);
    }
    if let Some(chain) = state.config.chains.get(target) {
        let has_subscription = chain
            .models
            .iter()
            .any(|entry| state.subscriptions.split(entry).is_some());
        if has_subscription {
            if !profile.allows_model(target) {
                return false;
            }
            return chain.models.iter().all(|entry| {
                if state.subscriptions.split(entry).is_some() {
                    profile.allows_subscription(entry)
                } else {
                    profile.allows_model(entry)
                }
            });
        }
    }
    true
}
