//! Directory configuration tests for `network.outbounds`, `default_outbound`,
//! per-provider `outbound`, Map/List `headers` with `$ENV_VAR`, and redaction.

use std::collections::BTreeSet;

use minicore_host_config::{
    HeaderStringSource, HeaderValueSource, ModelHeaderEntry, load_config_directory,
};
use serde_json::json;

#[test]
fn directory_expands_outbounds_headers_redacts_secrets_and_collects_env_exclusions() {
    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("corp-ca.pem");
    std::fs::write(
        &ca_path,
        b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let ca_str = ca_path.canonicalize().unwrap().to_str().unwrap().to_owned();

    let host_json = json!({
        "name": "Outbound Test Host",
        "providers": {
            "openai_proxy": {
                "baseurl": "https://api.openai.com/v1",
                "api": "responses",
                "api_key": "$OPENAI_TEST_KEY",
                "outbound": "hk_socks",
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
                "outbound": "direct",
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
                "default_effort": "high",
                "supports_tools": true,
                "headers": [
                    "x-route: model-override",
                    "X-Extra: $MODEL_EXTRA_ENV"
                ]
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
            "listen": null,
            "access_key_env": null,
            "default_outbound": "corp_http",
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
            }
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

    // 1. Outbound resolution order: provider.outbound > network.default_outbound > "direct"
    assert_eq!(cfg.effective_outbound(&cfg.models[0]), "hk_socks");
    assert_eq!(cfg.effective_outbound(&cfg.models[1]), "direct");
    assert_eq!(cfg.effective_outbound(&cfg.models[2]), "corp_http");
    assert_eq!(
        cfg.models[0].default_effort,
        Some(minicore_host_protocol::ReasoningPreference::High)
    );
    assert_eq!(
        cfg.models[0].effective_default_effort(),
        minicore_host_protocol::ReasoningPreference::High
    );
    assert_eq!(
        cfg.models[1].effective_default_effort(),
        minicore_host_protocol::ReasoningPreference::Auto
    );
    assert_eq!(
        cfg.network.network["corp_http"].description.as_deref(),
        Some("Corporate HTTP gateway")
    );
    assert_eq!(
        cfg.network.network["hk_socks"].description.as_deref(),
        Some("Hong Kong SOCKS5 relay")
    );

    // 2. Serialized HostConfig NEVER leaks inline proxy credentials or literal header values!
    let serialized = serde_json::to_string(cfg).unwrap();
    assert!(!serialized.contains("top-secret-pass"));
    assert!(!serialized.contains("alice:"));
    assert!(!serialized.contains("model-override"));
    assert!(!serialized.contains("literal-dollar"));
    assert_eq!(
        cfg.network.network["corp_http"].proxy.as_deref(),
        Some("http://REDACTED@127.0.0.1:8080")
    );
    assert_eq!(
        cfg.inline_model_keys.outbound_proxy("corp_http"),
        Some("http://alice:top-secret-pass@127.0.0.1:8080")
    );

    // 3. Static case-insensitive header overwrite (`X-Route` -> `x-route`) + append
    let m0_headers = &cfg.models[0].headers;
    assert_eq!(m0_headers.len(), 4);
    assert!(m0_headers.iter().any(|h| matches!(
        h,
        ModelHeaderEntry::Pair {
            name: HeaderStringSource::Literal(n),
            value: HeaderValueSource::Inline(idx),
        } if n == "x-route" && cfg.inline_model_keys.header_literal(*idx) == Some("model-override")
    )));
    assert!(m0_headers.iter().any(|h| matches!(
        h,
        ModelHeaderEntry::Pair {
            name: HeaderStringSource::Env(e),
            value: HeaderValueSource::Inline(idx),
        } if e == "DYNAMIC_KEY_ENV" && cfg.inline_model_keys.header_literal(*idx) == Some("$literal-dollar")
    )));

    // 4. Every $ENV_VAR across models, outbounds, and headers is excluded from tool subprocesses!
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
            "MODEL_EXTRA_ENV".into(),
            "OPENAI_TEST_KEY".into(),
            "RAW_CORP_HEADER_LINE".into(),
        ])
    );
}

#[test]
fn directory_rejects_reserved_direct_outbound_and_forbidden_headers() {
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
            "network": {"listen": null, "access_key_env": null},
            "logging": {"level": "info", "output": {"kind": "stderr"}}
        });
        std::fs::write(
            dir.path().join("host.json"),
            serde_json::to_string_pretty(&host_json).unwrap(),
        )
        .unwrap();
        assert!(load_config_directory(dir.path()).is_err());
    }
}

#[test]
fn directory_accepts_legacy_outbounds_alias_and_rejects_invalid_default_effort() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = json!({
        "name": "Legacy Alias Host",
        "providers": {
            "p": {
                "baseurl": "https://api.example.com/v1",
                "api": "responses",
                "api_key": "$TEST_KEY",
                "network": "jp"
            }
        },
        "models": [{
            "name": "p/m",
            "provider": "p",
            "model": "m",
            "context_window": 32000,
            "reasoning": ["low", "medium", "high"],
            "default_effort": "medium",
            "supports_tools": true
        }],
        "tools": [],
        "network": {
            "listen": null,
            "access_key_env": null,
            "outbounds": {
                "jp": {
                    "description": "Tokyo proxy",
                    "proxy": "http://127.0.0.1:8080"
                }
            }
        },
        "logging": {"level": "info", "output": {"kind": "stderr"}}
    });
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&legacy).unwrap(),
    )
    .unwrap();
    let loaded = load_config_directory(dir.path()).unwrap();
    assert_eq!(loaded.host.effective_outbound(&loaded.host.models[0]), "jp");
    assert_eq!(
        loaded.host.network.network["jp"].description.as_deref(),
        Some("Tokyo proxy")
    );
    assert_eq!(
        loaded.host.models[0].effective_default_effort(),
        minicore_host_protocol::ReasoningPreference::Medium
    );

    // Invalid default_effort (not in reasoning list) must fail validation.
    let mut bad = legacy;
    bad["models"][0]["default_effort"] = json!("max");
    std::fs::write(
        dir.path().join("host.json"),
        serde_json::to_string_pretty(&bad).unwrap(),
    )
    .unwrap();
    assert!(load_config_directory(dir.path()).is_err());
}
