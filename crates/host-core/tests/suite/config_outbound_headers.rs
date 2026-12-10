//! Directory configuration tests for top-level `network`, `default_network`, `remote`,
//! provider-level `network` & Map/List `headers` with `$ENV_VAR`, `default_reasoning`,
//! and redaction.

use std::collections::{BTreeMap, BTreeSet};

use minicore_host_core::config::{
    HeaderStringSource, HeaderValueSource, ProviderHeaderEntry, load_config_directory,
};
use serde_json::json;

#[test]
fn directory_expands_networks_providers_headers_redacts_secrets_and_collects_env_exclusions() {
    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("corp-ca.pem");
    std::fs::write(
        &ca_path,
        b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let ca_str = ca_path.canonicalize().unwrap().to_str().unwrap().to_owned();

    let host_json = json!({
        "name": "Network Test Host",
        "default_network": "corp_http",
        "providers": {
            "openai_proxy": {
                "baseurl": "https://api.openai.com/v1",
                "api": "responses",
                "api_key": "$OPENAI_TEST_KEY",
                "network": "hk_socks",
                "headers": {
                    "X-Route": "provider-level",
                    "CF-Access-Client-Secret": "$CF_SECRET_ENV",
                    "$DYNAMIC_KEY_ENV": "$$literal-dollar"
                }
            },
            "local_direct": {
                "baseurl": "https://gateway.corp.example/v1",
                "api": "chat_completions",
                "api_key": "$CORP_TEST_KEY",
                "network": "direct",
                "headers": [
                    "User-Agent: MiniCore-Enterprise/1.0",
                    "$RAW_CORP_HEADER_LINE"
                ]
            },
            "inherited_default": {
                "baseurl": "https://api.example.com/v1",
                "api": "responses",
                "api_key": "$EXAMPLE_TEST_KEY"
            }
        },
        "models": [
            {
                "name": "openai_proxy/gpt-5.4",
                "provider": "openai_proxy",
                "model": "gpt-5.4",
                "context_window": 272000,
                "reasoning": ["auto", "high"],
                "default_reasoning": "high",
                "supports_tools": true
            },
            {
                "name": "local_direct/qwen",
                "provider": "local_direct",
                "model": "qwen-coder",
                "context_window": 128000,
                "reasoning": ["auto"],
                "supports_tools": true
            },
            {
                "name": "inherited_default/m1",
                "provider": "inherited_default",
                "model": "m1",
                "context_window": 64000,
                "reasoning": ["auto"],
                "supports_tools": false
            }
        ],
        "tools": [{"name": "bash"}, {"name": "agent"}],
        "workspace_roots": [],
        "network": {
            "corp_http": {
                "description": "Corporate HTTP gateway",
                "proxy": "http://alice:top-secret-pass@127.0.0.1:8080",
                "no_proxy": "$CORP_NO_PROXY_ENV",
                "ca_cert_file": ca_str,
                "connect_timeout_ms": 8000
            },
            "hk_socks": {
                "description": "Hong Kong SOCKS5 relay",
                "proxy": "$HK_SOCKS_URL_ENV",
                "ca_cert_file": "$HK_CA_FILE_ENV"
            }
        },
        "remote": {
            "listen": null,
            "access_key_env": null
        },
        "logging": {
            "level": "info",
            "output": {"kind": "stderr"}
        }
    });
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&host_json).unwrap(),
    )
    .unwrap();

    let loaded = load_config_directory(dir.path()).unwrap();
    let cfg = &loaded.host;

    // 1. Network resolution order: provider.network > default_network > "direct"
    assert_eq!(cfg.effective_network(&cfg.models[0]), "hk_socks");
    assert_eq!(cfg.effective_network(&cfg.models[1]), "direct");
    assert_eq!(cfg.effective_network(&cfg.models[2]), "corp_http");
    assert_eq!(cfg.models[0].provider, "openai_proxy");
    assert_eq!(
        cfg.models[0].default_reasoning,
        Some(minicore_host_protocol::ReasoningPreference::High)
    );
    assert_eq!(
        cfg.models[0].effective_default_reasoning(),
        minicore_host_protocol::ReasoningPreference::High
    );
    assert_eq!(
        cfg.models[1].effective_default_reasoning(),
        minicore_host_protocol::ReasoningPreference::Auto
    );
    assert_eq!(
        cfg.network["corp_http"].description.as_deref(),
        Some("Corporate HTTP gateway")
    );
    assert_eq!(
        cfg.network["hk_socks"].description.as_deref(),
        Some("Hong Kong SOCKS5 relay")
    );

    // 2. Provider descriptions expose sanitized custom_header_count and default/active network.
    let providers = cfg.provider_descriptions(&BTreeMap::new());
    assert_eq!(providers.len(), 3);
    let openai_provider = providers.iter().find(|p| p.name == "openai_proxy").unwrap();
    assert_eq!(openai_provider.default_network, "hk_socks");
    assert_eq!(openai_provider.active_network, "hk_socks");
    assert_eq!(openai_provider.custom_header_count, 3);
    let local_provider = providers.iter().find(|p| p.name == "local_direct").unwrap();
    assert_eq!(local_provider.default_network, "direct");
    assert_eq!(local_provider.custom_header_count, 2);

    // 3. Serialized HostConfig NEVER leaks inline proxy credentials or literal header values!
    let serialized = serde_json::to_string(cfg).unwrap();
    assert!(!serialized.contains("top-secret-pass"));
    assert!(!serialized.contains("alice:"));
    assert!(!serialized.contains("provider-level"));
    assert!(!serialized.contains("literal-dollar"));
    assert_eq!(
        cfg.network["corp_http"].proxy.as_deref(),
        Some("http://REDACTED@127.0.0.1:8080")
    );
    assert_eq!(
        cfg.inline_secrets.network_proxy("corp_http"),
        Some("http://alice:top-secret-pass@127.0.0.1:8080")
    );

    // 4. Provider headers stay exclusively on the provider (never duplicated onto models).
    let p_headers = &cfg.providers["openai_proxy"].headers;
    assert_eq!(p_headers.len(), 3);
    assert!(p_headers.iter().any(|h| matches!(
        h,
        ProviderHeaderEntry::Pair {
            name: HeaderStringSource::Literal(n),
            value: HeaderValueSource::Inline(idx),
        } if n == "X-Route" && cfg.inline_secrets.header_literal(*idx) == Some("provider-level")
    )));
    assert!(p_headers.iter().any(|h| matches!(
        h,
        ProviderHeaderEntry::Pair {
            name: HeaderStringSource::Env(e),
            value: HeaderValueSource::Inline(idx),
        } if e == "DYNAMIC_KEY_ENV" && cfg.inline_secrets.header_literal(*idx) == Some("$literal-dollar")
    )));

    // 5. Every $ENV_VAR across providers, networks, and headers is excluded from tool subprocesses!
    assert_eq!(
        cfg.credential_environment_names(),
        BTreeSet::from([
            "CF_SECRET_ENV".into(),
            "CORP_NO_PROXY_ENV".into(),
            "CORP_TEST_KEY".into(),
            "DYNAMIC_KEY_ENV".into(),
            "EXAMPLE_TEST_KEY".into(),
            "HK_CA_FILE_ENV".into(),
            "HK_SOCKS_URL_ENV".into(),
            "OPENAI_TEST_KEY".into(),
            "RAW_CORP_HEADER_LINE".into(),
        ])
    );
}

#[test]
fn directory_rejects_forbidden_headers_and_removed_legacy_fields() {
    for bad_header in ["Authorization: Bearer evil", "Host: evil.example"] {
        let dir = tempfile::tempdir().unwrap();
        let host_json = json!({
            "name": "Bad Header Host",
            "providers": {
                "p": {
                    "baseurl": "https://api.example.com/v1",
                    "api": "responses",
                    "api_key": "$TEST_KEY",
                    "headers": [bad_header]
                }
            },
            "models": [{
                "name": "p/m",
                "provider": "p",
                "model": "m",
                "context_window": 8192,
                "reasoning": ["auto"],
                "supports_tools": false
            }],
            "tools": [],
            "logging": {"level": "info", "output": {"kind": "stderr"}}
        });
        std::fs::write(
            dir.path().join("host.json"),
            serde_json::to_string_pretty(&host_json).unwrap(),
        )
        .unwrap();
        assert!(load_config_directory(dir.path()).is_err());
    }

    // Legacy fields (models[].headers, default_effort, provider.outbound, nested network.listen)
    // are strictly rejected under the canonical schema.
    let base = json!({
        "name": "Strict Host",
        "providers": {
            "p": {
                "baseurl": "https://api.example.com/v1",
                "api": "responses",
                "api_key": "$TEST_KEY"
            }
        },
        "models": [{
            "name": "p/m",
            "provider": "p",
            "model": "m",
            "context_window": 32000,
            "reasoning": ["low", "medium", "high"],
            "default_reasoning": "medium",
            "supports_tools": true
        }],
        "tools": [],
        "network": {
            "jp": {
                "description": "Tokyo proxy",
                "proxy": "http://127.0.0.1:8080"
            }
        },
        "logging": {"level": "info", "output": {"kind": "stderr"}}
    });

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&base).unwrap(),
    )
    .unwrap();
    let loaded = load_config_directory(dir.path()).unwrap();
    assert_eq!(
        loaded.host.models[0].effective_default_reasoning(),
        minicore_host_protocol::ReasoningPreference::Medium
    );

    // Invalid default_reasoning (not in reasoning list) must fail validation.
    let mut bad_reasoning = base.clone();
    bad_reasoning["models"][0]["default_reasoning"] = json!("max");
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&bad_reasoning).unwrap(),
    )
    .unwrap();
    assert!(load_config_directory(dir.path()).is_err());

    // Model-level headers are rejected (provider-only).
    let mut model_headers = base.clone();
    model_headers["models"][0]["headers"] = json!({"X-Model": "nope"});
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&model_headers).unwrap(),
    )
    .unwrap();
    assert!(load_config_directory(dir.path()).is_err());

    // Removed default_effort field is rejected.
    let mut old_effort = base.clone();
    old_effort["models"][0]
        .as_object_mut()
        .unwrap()
        .remove("default_reasoning");
    old_effort["models"][0]["default_effort"] = json!("medium");
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&old_effort).unwrap(),
    )
    .unwrap();
    assert!(load_config_directory(dir.path()).is_err());

    // Removed provider.outbound field is rejected.
    let mut old_outbound = base.clone();
    old_outbound["providers"]["p"]["outbound"] = json!("jp");
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&old_outbound).unwrap(),
    )
    .unwrap();
    assert!(load_config_directory(dir.path()).is_err());
}
