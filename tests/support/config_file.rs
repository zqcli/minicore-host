//! Adapt in-process fixture values to file declarations; production has no legacy file loader.
use super::HostConfig;
use serde_json::{Map, Value, json};

pub fn declaration(config: &HostConfig) -> Value {
    let mut file = serde_json::to_value(config).unwrap();
    file.as_object_mut().unwrap().remove("prompts");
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

pub fn write_host(directory: &std::path::Path, config: &HostConfig) {
    std::fs::create_dir_all(directory).unwrap();
    let mut file = declaration(config);
    let mut prompts = Map::new();
    let write_prompt = |prompts: &mut Map<String, Value>, key: &str, rel: &str, text: &str| {
        let path = directory.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        prompts.insert(key.into(), json!(rel));
    };
    if !config.prompts.host.is_empty() {
        write_prompt(
            &mut prompts,
            "host",
            "prompts/host.md",
            &config.prompts.host,
        );
    }
    if let Some(subagent) = &config.prompts.subagent {
        write_prompt(&mut prompts, "subagent", "prompts/subagent.md", subagent);
    }
    if let Some(compaction) = &config.prompts.compaction {
        write_prompt(
            &mut prompts,
            "compaction",
            "prompts/compaction.md",
            compaction,
        );
    }
    if let Some(continuation) = &config.prompts.compaction_continuation {
        write_prompt(
            &mut prompts,
            "compaction_continuation",
            "prompts/compaction-continuation.md",
            continuation,
        );
    }
    if !prompts.is_empty() {
        file["prompts"] = Value::Object(prompts);
    }
    std::fs::write(
        directory.join("host.json"),
        serde_json::to_vec(&file).unwrap(),
    )
    .unwrap();
}
