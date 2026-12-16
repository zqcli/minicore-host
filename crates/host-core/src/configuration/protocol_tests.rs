use super::*;
use serde_json::{Value, json};

fn provider_value(api: &str) -> Value {
    json!({
        "baseurl": "https://example.invalid/v1",
        "api": api,
        "api_key_env": "PRIVATE_FIXTURE_KEY_SOURCE",
        "request_timeout_ms": 20_000
    })
}

fn model_value() -> Value {
    json!({
        "model": "fixture/model",
        "provider": "fixture",
        "provider_model": "private-provider-model",
        "context_window": 128_000,
        "supported_reasoning": ["auto"],
        "supports_tools": true
    })
}

#[test]
fn protocol_is_required_and_never_guessed_from_an_endpoint() {
    for (name, api) in [
        ("chat_completions", ProviderApi::ChatCompletions),
        ("responses", ProviderApi::Responses),
    ] {
        let value = provider_value(name);
        let parsed: ProviderSettings = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(parsed.api, api);
        assert_eq!(serde_json::to_value(parsed).unwrap(), value);
    }
    let mut missing = provider_value("responses");
    missing.as_object_mut().unwrap().remove("api");
    missing["baseurl"] = json!("https://example.invalid/v1/responses");
    assert!(serde_json::from_value::<ProviderSettings>(missing).is_err());
    let external: ProviderSettings = serde_json::from_value(provider_value("auto")).unwrap();
    assert_eq!(external.api, ProviderApi::External("auto".parse().unwrap()));
    assert!(serde_json::from_value::<ProviderSettings>(provider_value("native")).is_err());
}

#[test]
fn discovery_exposes_model_capabilities_without_private_connection_configuration() {
    let provider: ProviderSettings = serde_json::from_value(provider_value("responses")).unwrap();
    let model: ModelSettings = serde_json::from_value(model_value()).unwrap();
    let config = HostConfig {
        providers: BTreeMap::from([("fixture".into(), provider.clone())]),
        models: vec![model.clone()],
        ..HostConfig::default()
    };
    let description = serde_json::to_value(config.model_description(&model)).unwrap();
    assert_eq!(description["model"], "fixture/model");
    assert_eq!(description["provider"], "fixture");
    assert_eq!(description["supports_web_search"], true);
    for name in [
        "api",
        "endpoint",
        "provider_model",
        "api_key_env",
        "request_timeout_ms",
        "stream",
        "web_search",
    ] {
        assert!(description.get(name).is_none());
    }
    let model_debug = format!("{model:?}");
    assert!(!model_debug.contains("private-provider-model"));
    let provider_debug = format!("{provider:?}");
    assert!(provider_debug.contains("Responses"));
    assert!(!provider_debug.contains("example.invalid"));
    assert!(!provider_debug.contains("PRIVATE_FIXTURE_KEY_SOURCE"));
}

#[test]
fn hosted_search_is_opt_in_and_protocol_capability_gated() {
    for (name, mode) in [
        ("live", WebSearchMode::Live),
        ("cached", WebSearchMode::Cached),
    ] {
        let mut data = model_value();
        data["web_search"] = json!(name);
        let model: ModelSettings = serde_json::from_value(data.clone()).unwrap();
        assert_eq!(model.web_search, Some(mode));
        assert_eq!(serde_json::to_value(&model).unwrap(), data);
        let provider: ProviderSettings =
            serde_json::from_value(provider_value("responses")).unwrap();
        let mut config = HostConfig {
            default_model: None,
            providers: BTreeMap::from([("fixture".into(), provider)]),
            models: vec![model],
            ..HostConfig::default()
        };
        assert!(config.validate().is_ok());
        config.providers.get_mut("fixture").unwrap().api = ProviderApi::ChatCompletions;
        assert!(config.validate().is_err());
    }
}

#[test]
fn stream_prefers_only_the_configured_responses_transport() {
    for (value, expected) in [("sse", ResponsesStream::Sse), ("wss", ResponsesStream::Wss)] {
        let mut data = provider_value("responses");
        data["stream"] = json!(value);
        let provider: ProviderSettings = serde_json::from_value(data.clone()).unwrap();
        assert_eq!(provider.stream, Some(expected));
        assert_eq!(serde_json::to_value(&provider).unwrap(), data);
        let mut config = HostConfig {
            default_model: None,
            providers: BTreeMap::from([("fixture".into(), provider)]),
            models: vec![serde_json::from_value(model_value()).unwrap()],
            ..HostConfig::default()
        };
        assert!(config.validate().is_ok());
        config.providers.get_mut("fixture").unwrap().api = ProviderApi::ChatCompletions;
        assert!(config.validate().is_err());
    }
    let mut invalid = provider_value("responses");
    invalid["stream"] = json!(true);
    assert!(serde_json::from_value::<ProviderSettings>(invalid).is_err());
}

#[test]
fn model_stream_round_trips_only_explicit_overrides() {
    let mut data = model_value();
    data["stream"] = Value::Null;
    let model: ModelSettings = serde_json::from_value(data.clone()).unwrap();
    assert_eq!(model.stream, None);
    assert_eq!(serde_json::to_value(model).unwrap(), model_value());

    let config = HostConfig {
        providers: BTreeMap::from([(
            "fixture".into(),
            serde_json::from_value(provider_value("responses")).unwrap(),
        )]),
        ..HostConfig::default()
    };
    for (value, expected) in [("sse", ResponsesStream::Sse), ("wss", ResponsesStream::Wss)] {
        data["stream"] = json!(value);
        let model: ModelSettings = serde_json::from_value(data.clone()).unwrap();
        assert_eq!(model.stream, Some(expected));
        assert_eq!(serde_json::to_value(&model).unwrap(), data);
        let description = serde_json::to_value(config.model_description(&model)).unwrap();
        assert_eq!(description["stream"], value);
    }
    for invalid in [json!(true), json!("ws")] {
        data["stream"] = invalid;
        assert!(serde_json::from_value::<ModelSettings>(data.clone()).is_err());
    }
}

#[test]
fn model_stream_requires_selectable_transport() {
    for provider in [provider_value("chat_completions"), json!({"api":"agy"})] {
        let mut config = HostConfig {
            providers: BTreeMap::from([(
                "fixture".into(),
                serde_json::from_value(provider).unwrap(),
            )]),
            models: vec![serde_json::from_value(model_value()).unwrap()],
            ..HostConfig::default()
        };
        config.validate().unwrap();
        for stream in [ResponsesStream::Sse, ResponsesStream::Wss] {
            config.models[0].stream = Some(stream);
            let fault = config.validate().unwrap_err();
            assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
            assert_eq!(
                fault.message(),
                "model fixture/model: stream requires a provider protocol that supports selectable stream transport"
            );
        }
    }
}

#[test]
fn built_in_compaction_prompt_defaults_match_between_config_and_engine() {
    let engine = crate::compaction::CompactionPrompts::default();
    assert_eq!(default_compaction_prompt(), engine.system);
    assert_eq!(
        default_compaction_continuation_prompt(),
        engine.continuation
    );
}
