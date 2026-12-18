use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::http::{ApiClient, ApiRoutes};

// The dashboard constrains Codex to these model families and data-plane versions.
const CODEX_MODELS: [(&str, u32); 9] = [
    ("gpt-6.2-sol", 129),
    ("gpt-6.1-sol", 62),
    ("gpt-6-astra", 52),
    ("gpt-6-sol", 57),
    ("gpt-6-luna", 57),
    ("gpt-5.6-sol", 0),
    ("gpt-5.6-terra", 0),
    ("gpt-5.6-luna", 0),
    ("gpt-6.2-astra", 129),
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct ModelChoice {
    pub model: String,
    pub endpoint: Option<String>,
}

#[derive(Serialize)]
pub(super) struct ModelDiscovery {
    pub choices: Vec<ModelChoice>,
    pub default: Option<ModelChoice>,
}

#[derive(Deserialize)]
struct UserContext {
    orgs: BTreeMap<String, Organization>,
}

#[derive(Deserialize)]
struct Organization {
    can_use_built_in_models: Option<bool>,
    #[serde(default)]
    can_use_native_inference: bool,
    loop_defaults: Option<Defaults>,
}

#[derive(Deserialize)]
struct Defaults {
    provider: DefaultProvider,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum DefaultProvider {
    BuiltIn,
    Configured {
        #[serde(rename = "endpointUuid")]
        endpoint_id: String,
    },
}

#[derive(Deserialize)]
struct Provider {
    id: String,
    name: String,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    metadata: Option<ProviderMetadata>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ProviderMetadata {
    models: Option<Vec<String>>,
    scoped_models: Option<Vec<String>>,
    exclude_default_models: bool,
    custom_models: BTreeMap<String, Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ModelSpec {
    available_providers: Vec<String>,
    endpoint_types: Vec<String>,
}

#[derive(Deserialize)]
struct Version {
    ff_version: Option<u32>,
}

pub(super) async fn discover(client: ApiClient, routes: ApiRoutes) -> Result<ModelDiscovery> {
    let routes = routes.with_timeout(Duration::from_secs(10));
    // Use the authenticated app URL for dashboard actions.
    let app = client.app_url().trim_end_matches('/');
    let user_url = reqwest::Url::parse(&format!("{app}/api/actions/getUserContext"))?;
    let provider_url = reqwest::Url::parse(&format!("{app}/api/actions/queryPromptModels"))?;
    let user_args = json!({"auth_info": {"org_name": client.org_name()}, "function_args": {}});
    let provider_args = json!({
        "auth_info": {"org_name": client.org_name()},
        "function_args": {"org_name": client.org_name()},
    });
    let catalog_url = format!("{app}/api/models/model_list.json");
    let version_url = client.url("/version");
    let (user, providers, catalog, version) = tokio::join!(
        routes.post::<UserContext>(user_url, &user_args),
        routes.post::<Vec<Provider>>(provider_url, &provider_args),
        routes.get_public::<BTreeMap<String, ModelSpec>>(&catalog_url),
        routes.get_public::<Version>(&version_url),
    );
    let user = user.context("read the Loop organization model preferences")?;
    let org = user
        .orgs
        .get(client.org_name())
        .context("Loop organization is missing from the dashboard response")?;
    let providers = providers.context("read the configured Loop model providers")?;
    let catalog = catalog.context("read the Loop model catalog")?;
    Ok(select_models(
        org,
        &providers,
        &catalog,
        version
            .ok()
            .and_then(|version| version.ff_version)
            .unwrap_or(0),
    ))
}

fn select_models(
    org: &Organization,
    providers: &[Provider],
    catalog: &BTreeMap<String, ModelSpec>,
    version: u32,
) -> ModelDiscovery {
    let built_in = org
        .can_use_built_in_models
        .unwrap_or(org.can_use_native_inference);
    let mut ordered = Vec::new();
    for (family, min_version) in CODEX_MODELS {
        if version < min_version {
            continue;
        }
        let native = format!("braintrust/{family}");
        if built_in && catalog.contains_key(&native) {
            ordered.push((
                ModelChoice {
                    model: native,
                    endpoint: None,
                },
                None,
            ));
        }
        let mut configured = Vec::new();
        for provider in providers {
            if let Some(model) = provider.codex_model(family, version, catalog) {
                configured.push((
                    ModelChoice {
                        model,
                        endpoint: Some(provider.name.clone()),
                    },
                    Some(provider.id.as_str()),
                ));
            }
        }
        configured.sort_by(|(a, _), (b, _)| a.endpoint.cmp(&b.endpoint));
        ordered.extend(configured);
    }
    let default = ordered
        .iter()
        .find(|(_, id)| {
            match org
                .loop_defaults
                .as_ref()
                .map(|defaults| &defaults.provider)
            {
                Some(DefaultProvider::Configured { endpoint_id }) => {
                    *id == Some(endpoint_id.as_str())
                }
                Some(DefaultProvider::BuiltIn) => id.is_none(),
                None if built_in => id.is_none(),
                None => true,
            }
        })
        .map(|(choice, _)| choice.clone());
    let mut unique = BTreeSet::new();
    let choices = ordered
        .into_iter()
        .map(|(choice, _)| choice)
        .filter(|choice| unique.insert((choice.model.clone(), choice.endpoint.clone())))
        .collect();
    ModelDiscovery { choices, default }
}

impl Provider {
    fn codex_model(
        &self,
        family: &str,
        version: u32,
        catalog: &BTreeMap<String, ModelSpec>,
    ) -> Option<String> {
        let kind = self.kind.as_deref()?;
        let supports = |spec: &ModelSpec| {
            spec.available_providers
                .iter()
                .any(|provider| provider == kind)
                || (spec.available_providers.is_empty()
                    && spec.endpoint_types.iter().any(|provider| provider == kind))
        };
        let metadata = self.metadata.as_ref();
        let selected =
            metadata.and_then(|meta| meta.models.as_ref().filter(|names| !names.is_empty()));
        let scoped = metadata.and_then(|meta| meta.scoped_models.as_ref());
        let catalog_models = catalog
            .iter()
            .filter(|(name, spec)| {
                !name.starts_with("braintrust/")
                    && supports(spec)
                    && selected.is_none_or(|names| names.contains(name))
                    && scoped.is_none_or(|names| names.contains(name))
                    && !metadata.is_some_and(|meta| {
                        meta.exclude_default_models && selected.is_none() && scoped.is_none()
                    })
            })
            .map(|(name, _)| name.as_str());
        let custom = metadata
            .into_iter()
            .flat_map(|meta| meta.custom_models.keys())
            .filter(|name| selected.is_none_or(|names| names.contains(name)))
            .map(String::as_str);
        catalog_models
            .chain(custom)
            .filter(|name| {
                !name.chars().any(|ch| ch.is_whitespace() || ch.is_control())
                    && model_family(name) == family
            })
            .min_by_key(|name| *name != family)
            .map(|name| {
                if version < 82 && catalog.contains_key(name) {
                    family.into()
                } else {
                    name.into()
                }
            })
    }
}

fn model_family(name: &str) -> String {
    let name = name.rsplit('/').next().unwrap_or(name);
    if let Some(alias) = name.strip_prefix("databricks-") {
        return CODEX_MODELS
            .iter()
            .find(|(family, _)| family.replace('.', "-") == alias)
            .map_or_else(|| name.into(), |(family, _)| (*family).into());
    }
    name.split_once("openai.")
        .map_or(name, |(_, model)| model)
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn org_endpoint_preference_filters_and_ranks_the_catalog() {
        let org: Organization = serde_json::from_value(json!({
            "can_use_built_in_models": true,
            "loop_defaults": {"provider": {"kind": "configured", "endpointUuid": "test-provider"}}
        }))
        .unwrap();
        let providers = serde_json::from_value::<Vec<Provider>>(json!([
            {"id": "test-provider", "name": "test-endpoint", "type": "openai",
                "metadata": {"models": ["gpt-5.6-sol"]}}
        ]))
        .unwrap();
        let catalog = serde_json::from_value(json!({
            "gpt-5.6-sol": {"available_providers": ["openai"]},
            "gpt-6.2-sol": {"available_providers": ["openai"]},
            "braintrust/gpt-6.2-sol": {},
            "braintrust/gpt-5.6-sol": {}
        }))
        .unwrap();
        let discovery = select_models(&org, &providers, &catalog, 128);
        assert_eq!(
            discovery.default,
            Some(ModelChoice {
                model: "gpt-5.6-sol".into(),
                endpoint: Some("test-endpoint".into()),
            })
        );
        assert!(discovery
            .choices
            .iter()
            .any(|choice| choice.model == "braintrust/gpt-5.6-sol"));
        assert!(!discovery
            .choices
            .iter()
            .any(|choice| choice.model.contains("6.2")));
    }

    #[test]
    fn eligible_org_without_a_provider_preference_uses_built_in() {
        let org: Organization =
            serde_json::from_value(json!({"can_use_built_in_models": true})).unwrap();
        let catalog = serde_json::from_value(json!({"braintrust/gpt-6.2-sol": {}})).unwrap();
        let discovery = select_models(&org, &[], &catalog, 129);
        assert_eq!(discovery.default.unwrap().model, "braintrust/gpt-6.2-sol");
    }
}
