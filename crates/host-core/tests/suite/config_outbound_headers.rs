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
    assert_eq!(cfg.effective_network(&cfg.models[0]), Some("hk_socks"));
    assert_eq!(cfg.effective_network(&cfg.models[1]), Some("direct"));
    assert_eq!(cfg.effective_network(&cfg.models[2]), Some("corp_http"));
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
    assert_eq!(openai_provider.default_network.as_deref(), Some("hk_socks"));
    assert_eq!(openai_provider.active_network, None);
    assert_eq!(openai_provider.custom_header_count, 3);
    let local_provider = providers.iter().find(|p| p.name == "local_direct").unwrap();
    assert_eq!(local_provider.default_network.as_deref(), Some("direct"));
    assert_eq!(local_provider.custom_header_count, 2);

    // 3. Serialized HostConfig NEVER leaks inline proxy credentials or literal header values!
    let serialized = serde_json::to_string(cfg).unwrap();
    assert!(!serialized.contains("top-secret-pass"));
    assert!(!serialized.contains("alice:"));
    assert!(!serialized.contains("provider-level"));
    assert!(!serialized.contains("literal-dollar"));
    assert_eq!(
        cfg.network["corp_http"].proxy.as_deref(),
        Some("http://127.0.0.1:8080")
    );
    assert_eq!(
        cfg.network["hk_socks"].proxy.as_deref(),
        Some("$HK_SOCKS_URL_ENV")
    );
    assert_eq!(
        cfg.inline_secrets
            .network_proxy("corp_http", cfg.network["corp_http"].proxy.as_deref()),
        Some("http://alice:top-secret-pass@127.0.0.1:8080")
    );
    for replacement in [
        None,
        Some("http://127.0.0.1:8081"),
        Some("$REPLACEMENT_PROXY"),
    ] {
        let mut modified = cfg.clone();
        modified.network.get_mut("corp_http").unwrap().proxy = replacement.map(str::to_owned);
        modified.validate().unwrap();
        assert_eq!(
            modified
                .inline_secrets
                .network_proxy("corp_http", modified.network["corp_http"].proxy.as_deref()),
            replacement
        );
    }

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
fn provider_file_rejects_network_fields_for_non_http_protocols() {
    use minicore_host_protocol::{FaultKind, ProviderApi};
    let dir = tempfile::tempdir().unwrap();
    for api in [
        ProviderApi::External("agy".parse().unwrap()),
        ProviderApi::Extension("demo".parse().unwrap()),
    ] {
        for (key, value) in [
            ("network", json!("direct")),
            ("request_timeout_ms", json!(500)),
        ] {
            let mut file = serde_json::to_value(minicore_host_core::HostConfig::default()).unwrap();
            file.as_object_mut().unwrap().remove("prompts");
            file["providers"] = json!({"demo":{"api":api, (key):value}});
            std::fs::write(dir.path().join("host.json"), file.to_string()).unwrap();
            let error = load_config_directory(dir.path()).unwrap_err();
            assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
            assert!(error.message().contains("non-HTTP"), "{error}");
        }
    }
}

#[test]
fn network_debug_masks_proxy_before_validation_including_malformed_input() {
    for proxy in [
        "http://alice:fixture@localhost:8080",
        "alice:fixture@[",
        "alice:fixture",
    ] {
        let profile = minicore_host_core::NetworkProfile {
            proxy: Some(proxy.into()),
            ..Default::default()
        };
        let debug = format!("{profile:?}");
        assert!(!debug.contains("alice"));
        assert!(!debug.contains("fixture"));
    }
}

#[tokio::test]
async fn file_proxy_auth_reaches_only_the_loopback_proxy() {
    use crate::support::resources::{answer, create, http_server::http, send, settled};
    use minicore_host_core::{Host, LogSettings, runtime_resources::HostResourceBuilder};
    use minicore_host_protocol::TurnOutcome;
    use tokio::{
        net::TcpListener,
        time::{Duration, timeout},
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let proxy = format!("http://user:pass@{address}");
    let dir = tempfile::tempdir().unwrap();
    let file = json!({
        "name":"Proxy fixture", "default_network":"local", "tools":[], "logging":LogSettings::default(),
        "network":{"local":{"proxy":proxy}},
        "providers":{"fixture":{"api":"chat_completions", "api_key":"synthetic-fixture",
            "baseurl":"http://127.0.0.1:1/v1"}},
        "models":[{"name":"custom/provider/chat", "provider":"fixture", "model":"model",
            "context_window":8192, "reasoning":["auto"], "supports_tools":true}]
    });
    std::fs::write(dir.path().join("host.json"), file.to_string()).unwrap();
    let config = load_config_directory(dir.path()).unwrap().host;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host = Host::memory_configured(builder.prepare(config).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let public_proxy = format!("http://{address}");
    for profiles in [
        host.network_list(&caller).unwrap(),
        host.config_get(&caller).unwrap().networks,
    ] {
        let local = profiles.iter().find(|p| p.name == "local").unwrap();
        assert_eq!(local.proxy.as_deref(), Some(public_proxy.as_str()));
        assert!(local.available);
    }

    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "probe");
    timeout(Duration::from_secs(10), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = http::read_request(&mut socket).await;
        assert!(request.head.lines().any(|line| {
            line.split_once(':').is_some_and(|(key, value)| {
                key.eq_ignore_ascii_case("proxy-authorization")
                    && value.trim() == "Basic dXNlcjpwYXNz"
            })
        }));
        http::write_sse(&mut socket, &answer("received")).await;
    })
    .await
    .unwrap();
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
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

#[tokio::test]
async fn inline_custom_headers_are_redacted_in_http_and_websocket_error_echoes() {
    use crate::support::resources::{create, http_server::http, send, settled};
    use minicore_host_core::{Host, LogSettings, runtime_resources::HostResourceBuilder};
    use minicore_host_protocol::TurnOutcome;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::{Duration, timeout},
    };

    const TOKEN: &str = "synthetic-inline-header-token-value";

    for (api, stream, is_ws) in [
        ("chat_completions", None, false),
        ("responses", Some("wss"), true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut provider = json!({
            "api": api,
            "api_key": "synthetic-fixture",
            "baseurl": format!("http://{address}/v1"),
            "headers": {
                "X-Custom-Token": TOKEN
            }
        });
        if let Some(stream) = stream {
            provider["stream"] = json!(stream);
        }
        let file = json!({
            "name": "Inline header redaction fixture",
            "tools": [],
            "logging": LogSettings::default(),
            "providers": { "fixture": provider },
            "models": [{
                "name": "custom/provider/chat",
                "provider": "fixture",
                "model": "model",
                "context_window": 8192,
                "reasoning": ["auto"],
                "supports_tools": false
            }]
        });
        std::fs::write(dir.path().join("host.json"), file.to_string()).unwrap();
        let config = load_config_directory(dir.path()).unwrap().host;
        let builder = HostResourceBuilder::builtins().unwrap();
        let host = Host::memory_configured(builder.prepare(config).await.unwrap()).unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();

        let target = create(&host, &caller, vec![], None).await;
        send(&host, &caller, &target, "probe");
        timeout(Duration::from_secs(10), async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let head = if is_ws {
                let mut bytes = Vec::new();
                let boundary = loop {
                    if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        break at + 4;
                    }
                    let mut chunk = [0; 4096];
                    let count = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(count, 0);
                    bytes.extend_from_slice(&chunk[..count]);
                };
                String::from_utf8(bytes[..boundary].to_vec()).unwrap()
            } else {
                http::read_request(&mut socket).await.head
            };
            assert!(head.lines().any(|line| {
                line.split_once(':').is_some_and(|(key, value)| {
                    key.eq_ignore_ascii_case("x-custom-token") && value.trim() == TOKEN
                })
            }));
            let body = if is_ws {
                format!("rejected {TOKEN}")
            } else {
                json!({"error": {"message": format!("rejected {TOKEN}")}}).to_string()
            };
            let content_type = if is_ws {
                "text/plain"
            } else {
                "application/json"
            };
            let response = format!(
                "HTTP/1.1 401 Unauthorized\r\nx-request-id: req-{TOKEN}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        })
        .await
        .unwrap();
        let turns = settled(&host, &caller, &target, 1).await;
        assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed));
        let fault = turns[0].fault.as_ref().expect("upstream rejection fault");
        let encoded = serde_json::to_string(fault).unwrap();
        assert!(
            !encoded.contains(TOKEN),
            "inline custom header leaked for {api}: {encoded}"
        );
        assert!(
            encoded.contains("[REDACTED]"),
            "expected redaction marker for {api}: {encoded}"
        );
    }
}
