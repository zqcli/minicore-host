use super::*;

fn sample_provider() -> ProviderSettings {
    ProviderSettings {
        baseurl: "https://provider.example/v1".into(),
        api: ProviderApi::Responses,
        api_key_env: "TEST_KEY".into(),
        stream: None,
        request_timeout_ms: None,
        network: None,
        headers: Vec::new(),
    }
}

fn sample_model(name: &str) -> ModelSettings {
    ModelSettings {
        model: name.parse().unwrap(),
        provider: "p".into(),
        provider_model: name.into(),
        stream: None,
        context_window: 128_000,
        supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::High],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    }
}

#[test]
fn model_stream_overrides_provider_only_for_responses() {
    use ResponsesStream::{Sse, Wss};
    let mut cfg = HostConfig {
        providers: BTreeMap::from([("p".into(), sample_provider())]),
        ..HostConfig::default()
    };
    let mut model = sample_model("p/first");
    for (provider, inherited) in [(None, Sse), (Some(Sse), Sse), (Some(Wss), Wss)] {
        cfg.providers.get_mut("p").unwrap().stream = provider;
        for (setting, expected) in [(None, inherited), (Some(Sse), Sse), (Some(Wss), Wss)] {
            model.stream = setting;
            assert_eq!(cfg.effective_model_stream(&model), Some(expected));
            assert_eq!(cfg.model_description(&model).stream, setting);
        }
    }
    for api in [
        ProviderApi::ChatCompletions,
        ProviderApi::External("agy".parse().unwrap()),
    ] {
        cfg.providers.get_mut("p").unwrap().api = api;
        assert_eq!(cfg.effective_model_stream(&model), None);
    }
}

#[test]
fn default_model_validation() {
    let mut cfg = HostConfig {
        providers: BTreeMap::from([("p".into(), sample_provider())]),
        models: vec![sample_model("p/first"), sample_model("p/second")],
        default_model: Some("p/missing".parse().unwrap()),
        ..HostConfig::default()
    };
    assert!(cfg.validate().is_err());

    cfg.default_model = Some("p/second".parse().unwrap());
    assert!(cfg.validate().is_ok());
}

#[test]
fn non_http_providers_have_no_network_or_timeout() {
    for api in [
        ProviderApi::External("agy".parse().unwrap()),
        ProviderApi::Extension("demo".parse().unwrap()),
    ] {
        let mut cfg = HostConfig::default();
        cfg.providers.insert(
            "p".into(),
            ProviderSettings {
                api,
                baseurl: String::new(),
                api_key_env: String::new(),
                ..sample_provider()
            },
        );
        cfg.validate().unwrap();
        let providers = cfg.provider_descriptions(&BTreeMap::from([("p".into(), "direct".into())]));
        assert_eq!(providers[0].default_network, None);
        assert_eq!(providers[0].active_network, None);
        assert_eq!(cfg.effective_network(&sample_model("p/model")), None);
        cfg.providers.get_mut("p").unwrap().network = Some("direct".into());
        assert_eq!(
            cfg.validate().unwrap_err().kind(),
            Some(FaultKind::HostConfigInvalid)
        );
        let provider = cfg.providers.get_mut("p").unwrap();
        provider.network = None;
        provider.request_timeout_ms = Some(1000);
        assert_eq!(
            cfg.validate().unwrap_err().kind(),
            Some(FaultKind::HostConfigInvalid)
        );
    }
}

#[test]
fn network_validation_reserves_direct_and_collects_env_names() {
    let mut cfg = HostConfig {
        providers: BTreeMap::from([("p".into(), sample_provider())]),
        models: vec![sample_model("p/first")],
        ..HostConfig::default()
    };
    cfg.network
        .insert("direct".into(), NetworkProfile::default());
    assert!(cfg.validate().is_err());

    cfg.network.clear();
    cfg.network.insert(
        "corp".into(),
        NetworkProfile {
            description: Some("Corporate HTTP proxy".into()),
            proxy: Some("$CORP_PROXY_URL".into()),
            no_proxy: Some("$CORP_NO_PROXY".into()),
            ca_cert_file: Some("$CORP_CA_FILE".into()),
            connect_timeout_ms: Some(5_000),
        },
    );
    cfg.default_network = Some("missing".into());
    assert!(cfg.validate().is_err());

    cfg.default_network = Some("corp".into());
    cfg.models[0].default_reasoning = Some(ReasoningPreference::Medium);
    assert!(
        cfg.validate().is_err(),
        "default_reasoning must belong to supported_reasoning"
    );
    cfg.models[0].default_reasoning = Some(ReasoningPreference::High);
    cfg.providers.insert(
        "p".into(),
        ProviderSettings {
            baseurl: "https://provider.example/v1".into(),
            api: ProviderApi::Responses,
            api_key_env: "TEST_KEY".into(),
            stream: Some(ResponsesStream::Wss),
            request_timeout_ms: Some(90_000),
            network: None,
            headers: vec![
                ProviderHeaderEntry::Pair {
                    name: HeaderStringSource::Env("DYN_HEADER_KEY".into()),
                    value: HeaderValueSource::Env("DYN_HEADER_VAL".into()),
                },
                ProviderHeaderEntry::EnvLine {
                    env: "RAW_HEADER_LINE".into(),
                },
            ],
        },
    );
    assert!(cfg.validate().is_ok());
    assert_eq!(
        cfg.models[0].effective_default_reasoning(),
        ReasoningPreference::High
    );
    assert_eq!(cfg.effective_network(&cfg.models[0]), Some("corp"));
    let desc = cfg.model_description(&cfg.models[0]);
    assert!(desc.supports_web_search);
    assert_eq!(desc.provider, "p");
    let providers = cfg.provider_descriptions(&BTreeMap::new());
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].default_network.as_deref(), Some("corp"));
    assert_eq!(providers[0].active_network, None);
    assert_eq!(providers[0].custom_header_count, 2);
    assert_eq!(providers[0].stream, Some(ResponsesStream::Wss));
    assert_eq!(
        cfg.credential_environment_names(),
        BTreeSet::from([
            "CORP_CA_FILE".into(),
            "CORP_NO_PROXY".into(),
            "CORP_PROXY_URL".into(),
            "DYN_HEADER_KEY".into(),
            "DYN_HEADER_VAL".into(),
            "RAW_HEADER_LINE".into(),
            "TEST_KEY".into(),
        ])
    );
}
