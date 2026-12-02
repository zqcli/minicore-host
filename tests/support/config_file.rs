//! Adapt in-process fixture values to file declarations; production has no legacy file loader.
use super::HostConfig;
use serde_json::{Map, Value, json};

pub fn declaration(config: &HostConfig) -> Value {
    let mut file = serde_json::to_value(config).unwrap();
    let mut providers = Map::new();
    for (name, provider) in &config.providers {
        let mut route = json!({
            "baseurl": provider.baseurl,
            "api": provider.api,
            "api_key": format!("${}", provider.api_key_env),
        });
        if let Some(timeout) = provider.request_timeout_ms {
            route["request_timeout_ms"] = json!(timeout);
        }
        if let Some(stream) = provider.stream {
            route["stream"] = json!(stream);
        }
        if let Some(network) = &provider.network {
            route["network"] = json!(network);
        }
        let headers = config.header_declarations(provider);
        if !headers.is_empty() {
            route["headers"] = json!(headers);
        }
        providers.insert(name.clone(), route);
    }
    let mut models = Vec::new();
    for entry in &config.models {
        let mut model = json!({
            "name": entry.model,
            "provider": entry.provider,
            "model": entry.provider_model,
            "reasoning": entry.supported_reasoning,
            "context_window": entry.context_window,
            "supports_tools": entry.supports_tools,
        });
        if let Some(default_reasoning) = entry.default_reasoning {
            model["default_reasoning"] = json!(default_reasoning);
        }
        if let Some(search) = entry.web_search {
            model["web_search"] = json!(search);
        }
        models.push(model);
    }
    file["providers"] = Value::Object(providers);
    file["models"] = Value::Array(models);
    file
}
