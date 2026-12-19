use minicore_host_core::config::*;
use minicore_host_protocol::{FaultKind, SessionDefaults};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn write_json(path: &Path, value: &impl serde::Serialize) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn agent(key: &str, role: &str) -> Value {
    json!({
        "key":key,"name":"Shared display name","role":role,
        "session_defaults":SessionDefaults::default()
    })
}

fn default_host_file() -> Value {
    let mut host = serde_json::to_value(HostConfig::default()).unwrap();
    host.as_object_mut().unwrap().remove("prompts");
    host
}

fn minimal(root: &Path) {
    write_json(&root.join("host.json"), &default_host_file());
    write_json(
        &root.join("roles/code.json"),
        &json!({"name":"Different display name","description":"Role description"}),
    );
}

#[test]
fn extension_file_is_optional_strict_and_ignores_ui_payloads() {
    let root = tempfile::tempdir().unwrap();
    let host = root.path().join("host.json");
    let path = root.path().join("extensions.json");
    let load = || load_config_directory(root.path());
    let mut legacy = default_host_file();
    legacy["extensions"] = json!({});
    write_json(&host, &legacy);
    assert!(
        load()
            .unwrap_err()
            .message()
            .contains("unknown configuration field")
    );
    minimal(root.path());
    assert!(load().unwrap().host.extensions.is_empty());
    std::fs::create_dir(&path).unwrap();
    assert!(load().unwrap_err().message().contains("read configuration"));
    std::fs::remove_dir(&path).unwrap();
    for raw in [
        r#"{"extensions":{},"extensions":{}}"#,
        r#"{"extensions":{"demo":{"backend":{"settings":{"unused":true}}}}}"#,
        r#"{"extensions":{"demo":{},"demo":{}}}"#,
        r#"{"extensions":{"demo":{},"de\u006do":{}}}"#,
        r#"[{}]"#,
        r#"{"extensions":[]}"#,
        r#"{"extensions":{"demo":[true,[],{}]}}"#,
        r#"{"extensions":{"demo":{"backend":[]}}}"#,
        r#"{"extensions":{"demo":{"backend":{"grants":[true]}}}}"#,
        r#"{"extensions":{"demo":{"backend":{"required":[]}}}}"#,
        r#"{"extensions":{"demo":{"backend":{"kind":"process","process":["cmd",[],null]}}}}"#,
    ] {
        std::fs::write(&path, raw).unwrap();
        let error = load().unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid), "{raw}");
        assert!(
            error.message().contains("parse JSON configuration"),
            "{raw}"
        );
    }
    for extensions in [
        json!({"demo":{"backend":null}}),
        json!({"demo":{"backend":{"grants":null}}}),
        json!({"demo":{"backend":{"grants":{"quota":true}}}}),
        json!({"demo":{"backend":{"required":{"quota":true}}}}),
        json!({"demo":{"depends_on":["demo"]}}),
        json!({"demo":{"depends_on":["other","other"]}}),
        json!({"demo":{"depends_on":["other"]},"other":{"depends_on":["demo"]}}),
        json!({"demo":{"enabled":false,"backend":{"required":{"driver":true}}}}),
        json!({"demo":{"backend":{"kind":"process","process":{"command":"cmd","max_concurrency":0}}}}),
    ] {
        write_json(&path, &json!({"extensions":extensions}));
        let error = load().unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(error.message().contains("extensions.json"));
        assert!(!error.message().contains("host.json"));
    }
    write_json(
        &path,
        &json!({"extensions":{"panel":{"ui":{"unknown":[1]}},"demo":{"backend":{}}}}),
    );
    let first = load().unwrap().host;
    let mut invalid = first.clone();
    invalid
        .extensions
        .get_mut("demo")
        .unwrap()
        .backend
        .as_mut()
        .unwrap()
        .settings = serde_json::from_value(json!({"unused":true})).unwrap();
    assert_eq!(
        invalid.validate().unwrap_err().kind(),
        Some(FaultKind::HostConfigInvalid)
    );
    assert!(first.extensions["demo"].backend.is_some());
    assert!(first.extensions["panel"].backend.is_none());
    write_json(
        &path,
        &json!({"extensions":{"panel":{"ui":false},"demo":{"backend":{}}}}),
    );
    assert_eq!(first, load().unwrap().host);
    assert!(
        serde_json::to_value(first).unwrap()["extensions"]["panel"]
            .get("ui")
            .is_none()
    );
}

#[test]
fn process_logging_is_an_object_and_new_grants_are_opt_in() {
    let root = tempfile::tempdir().unwrap();
    minimal(root.path());
    let path = root.path().join("extensions.json");
    let load = |process: Value| {
        write_json(
            &path,
            &json!({"extensions":{
                "embedded":{"backend":{}},
                "explicit":{"backend":{"grants":{"driver_approval":true,"model_provider":true}}},
                "demo":{"backend":{"kind":"process","process":process}}
            }}),
        );
        load_config_directory(root.path()).map(|config| config.host)
    };
    let host = load(json!({"command":"cmd"})).unwrap();
    let builtin = &host.extensions["embedded"].backend.as_ref().unwrap().grants;
    assert!(builtin.driver && !builtin.driver_approval && !builtin.model_provider);
    let explicit = &host.extensions["explicit"].backend.as_ref().unwrap().grants;
    assert!(!explicit.driver && explicit.driver_approval && explicit.model_provider);
    let demo = host.extensions["demo"].backend.as_ref().unwrap();
    assert_eq!(demo.grants, ExtensionGrants::default());
    assert_eq!(
        demo.process.as_ref().unwrap().logging.kind,
        ProcessLogMode::None
    );
    for mode in ["none", "own", "host"] {
        let process = json!({"command":"cmd","logging":{"kind":mode}});
        let host = load(process).unwrap();
        let backend = host.extensions["demo"].backend.as_ref().unwrap();
        assert_eq!(
            serde_json::to_value(backend).unwrap()["process"]["logging"],
            json!({"kind":mode})
        );
    }
    for logging in [
        json!(null),
        json!("host"),
        json!(["host"]),
        json!({"kind":"file"}),
        json!({"kind":"own","path":"x"}),
    ] {
        assert!(load(json!({"command":"cmd","logging":logging})).is_err());
    }
}

#[test]
fn directory_does_not_echo_malformed_environment_references() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("host.json");
    let raw = "$TEST_FIXTURE_NOT_A_SECRET-invalid";
    let check = |host: &Value, field: &str| {
        write_json(&path, host);
        let fault = load_config_directory(root.path()).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(fault.message().contains(field));
        assert!(fault.message().contains("expected $ENV_VAR"));
        assert!(!fault.to_string().contains(raw));
        assert!(!serde_json::to_string(&fault).unwrap().contains(raw));
    };
    for field in ["proxy", "no_proxy", "ca_cert_file"] {
        let mut host = default_host_file();
        host["network"] = json!({"fixture":{(field):raw}});
        check(&host, field);
    }
    let mut host = default_host_file();
    host["providers"] = json!({"fixture":{
        "baseurl":"https://example.invalid/v1","api":"responses",
        "api_key":"$FIXTURE_KEY","headers":{"X-Fixture":raw}
    }});
    check(&host, "header value");
}

#[test]
fn active_team_member_limit_defaults_and_requires_a_positive_integer() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("host.json");
    let mut host = default_host_file();
    host.as_object_mut()
        .unwrap()
        .remove("max_active_team_members");
    write_json(&path, &host);
    assert_eq!(
        load_config_directory(root.path())
            .unwrap()
            .host
            .max_active_team_members
            .get(),
        12
    );
    assert_eq!(HostConfig::default().max_active_team_members.get(), 12);

    host["max_active_team_members"] = json!(24);
    write_json(&path, &host);
    assert_eq!(
        load_config_directory(root.path())
            .unwrap()
            .host
            .max_active_team_members
            .get(),
        24
    );

    for invalid in [json!(0), json!(-1), json!(1.5), Value::Null] {
        host["max_active_team_members"] = invalid;
        write_json(&path, &host);
        let error = load_config_directory(root.path()).unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(error.to_string().contains("parse JSON configuration"));
    }
}

#[test]
fn load_resolves_native_roles_stable_keys_and_ignores_frontend_files() {
    let root = tempfile::tempdir().unwrap();
    minimal(root.path());
    let mut first = agent("z-stable", "code");
    first["instructions"] = json!("Agent instructions");
    write_json(&root.path().join("agents/arbitrary-filename.json"), &first);
    write_json(
        &root.path().join("agents/z-file.json"),
        &agent("a-stable", "code"),
    );
    for relative in ["tui.json", "web.json", "agent-defaults.json", "config.toml"] {
        std::fs::write(root.path().join(relative), "not valid JSON").unwrap();
    }
    let loaded = load_config_directory(root.path()).unwrap();
    assert_eq!(loaded.directory, root.path().canonicalize().unwrap());
    assert_eq!(loaded.agents.len(), 2);
    assert_eq!(loaded.agents[0].key, "a-stable");
    assert_eq!(loaded.agents[1].key, "z-stable");
    assert_eq!(loaded.agents[0].name, loaded.agents[1].name);
    assert_eq!(loaded.agents[1].config.instructions, "Agent instructions");
    assert_eq!(loaded.agents[1].config.role.name, "Different display name");
    assert!(loaded.agents[1].config.role.instructions.is_empty());
    assert!(loaded.host.prompts.is_default());
    assert!(loaded.host.prompts.host.is_empty());
    let native = serde_json::to_value(&loaded.agents[1].config).unwrap();
    assert!(native.get("key").is_none());
    assert!(native["role"].is_object());
    std::fs::rename(
        root.path().join("agents/arbitrary-filename.json"),
        root.path().join("agents/renamed.json"),
    )
    .unwrap();
    assert_eq!(load_config_directory(root.path()).unwrap(), loaded);
}

#[test]
fn resolves_all_prompt_layers_relative_to_configuration_root() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let prompt = "# Lead\r\n\r\n协调任务。\r\n";
    std::fs::create_dir_all(root.join("prompts/roles")).unwrap();
    for (rel, text) in [
        ("prompts/host.md", "Host rules"),
        ("prompts/subagent.md", "Custom subagent protocol"),
        ("prompts/compaction.md", "Custom compaction prompt"),
        (
            "prompts/compaction-continuation.md",
            "Custom continuation directive",
        ),
        ("prompts/roles/lead.md", prompt),
        ("prompts/agent.md", "Agent rules"),
    ] {
        std::fs::write(root.join(rel), text).unwrap();
    }

    let mut host = default_host_file();
    host["prompts"] = json!({
        "host": "prompts/host.md",
        "subagent": "prompts/subagent.md",
        "compaction": "prompts/compaction.md",
        "compaction_continuation": "prompts/compaction-continuation.md"
    });
    write_json(&root.join("host.json"), &host);
    write_json(
        &root.join("roles/code.json"),
        &json!({"name":"Lead","description":"","instructions_file":"prompts/roles/lead.md"}),
    );
    let mut definition = agent("stable", "code");
    definition["instructions_file"] = json!("prompts/agent.md");
    write_json(&root.join("agents/a.json"), &definition);

    let loaded = load_config_directory(root).unwrap();
    assert_eq!(loaded.host.prompts.host, "Host rules");
    assert_eq!(
        loaded.host.prompts.subagent.as_deref(),
        Some("Custom subagent protocol")
    );
    assert_eq!(
        loaded.host.prompts.compaction.as_deref(),
        Some("Custom compaction prompt")
    );
    assert_eq!(
        loaded.host.prompts.compaction_continuation.as_deref(),
        Some("Custom continuation directive")
    );
    assert_eq!(loaded.agents[0].config.role.instructions, prompt);
    assert_eq!(loaded.agents[0].config.instructions, "Agent rules");

    // Empty subagent.md explicitly disables subagent protocol injection; null falls back to defaults.
    std::fs::write(root.join("prompts/subagent.md"), "").unwrap();
    host["prompts"] = json!({
        "host": null,
        "subagent": "prompts/subagent.md",
        "compaction": null,
        "compaction_continuation": null
    });
    write_json(&root.join("host.json"), &host);
    std::fs::write(root.join("roles/local.md"), "Updated").unwrap();
    write_json(
        &root.join("roles/code.json"),
        &json!({"name":"Lead","description":"","instructions_file":"roles/local.md"}),
    );
    let reloaded = load_config_directory(root).unwrap();
    assert!(reloaded.host.prompts.host.is_empty());
    assert_eq!(reloaded.host.prompts.subagent.as_deref(), Some(""));
    assert_eq!(reloaded.host.prompts.effective_subagent(), "");
    assert_eq!(reloaded.host.prompts.compaction, None);
    assert_eq!(
        reloaded.host.prompts.effective_compaction(),
        default_compaction_prompt()
    );
    assert_eq!(reloaded.host.prompts.compaction_continuation, None);
    assert_eq!(
        reloaded.host.prompts.effective_compaction_continuation(),
        default_compaction_continuation_prompt()
    );
    assert_eq!(reloaded.agents[0].config.role.instructions, "Updated");
}

#[test]
fn invalid_prompt_sources_fail_configuration_loading() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("config");
    minimal(&root);
    std::fs::write(temp.path().join("outside.md"), "not configuration").unwrap();
    let path = root.join("roles/code.json");
    for (fields, expected) in [
        (
            json!({"instructions":"","instructions_file":"lead.md"}),
            "not both",
        ),
        (
            json!({"instructions_file":"../outside.md"}),
            "inside the configuration directory",
        ),
        (json!({"instructions_file":"/lead.md"}), "relative .md path"),
        (
            json!({"instructions_file":"C:\\lead.md"}),
            "relative .md path",
        ),
        (json!({"instructions_file":"lead.txt"}), "relative .md path"),
        (json!({"instructions_file":"lead.md"}), "lead.md"),
        (json!({"instructions_file":null}), "parse JSON"),
        (json!({"instructions":null}), "parse JSON"),
    ] {
        let mut value = json!({"name":"Lead","description":""});
        value
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        write_json(&path, &value);
        let fault = load_config_directory(&root).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(fault.to_string().contains(expected), "{fault}");
    }
    write_json(&path, &json!({"name":"Lead","description":""}));

    // Blank compaction or compaction_continuation files are rejected.
    std::fs::create_dir_all(root.join("prompts")).unwrap();
    std::fs::write(root.join("prompts/blank.md"), "   \n\t ").unwrap();
    for field in ["compaction", "compaction_continuation"] {
        let mut host = default_host_file();
        host["prompts"] = json!({ field: "prompts/blank.md" });
        write_json(&root.join("host.json"), &host);
        let fault = load_config_directory(&root).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(fault.to_string().contains("nonblank"), "{fault}");
    }
}

#[test]
fn host_does_not_accept_the_retired_instruction_keys() {
    let root = tempfile::tempdir().unwrap();
    for field in [
        "instructions",
        "instructions_file",
        "framework_instructions",
        "framework_instructions_file",
    ] {
        let mut host = default_host_file();
        host[field] = json!("old");
        write_json(&root.path().join("host.json"), &host);
        let fault = load_config_directory(root.path()).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(
            fault.message().contains("unknown configuration field"),
            "{fault}"
        );
        assert!(fault.message().contains("line "), "{fault}");
    }
}

#[test]
fn required_host_and_missing_optional_directories_have_distinct_meaning() {
    let root = tempfile::tempdir().unwrap();
    let fault = load_config_directory(root.path()).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    assert!(fault.to_string().contains("host.json"));
    write_json(&root.path().join("host.json"), &default_host_file());
    let loaded = load_config_directory(root.path()).unwrap();
    assert!(loaded.agents.is_empty());
}

#[test]
fn missing_roles_duplicate_keys_and_path_references_are_errors() {
    let root = tempfile::tempdir().unwrap();
    minimal(root.path());
    let path = root.path().join("agents/a.json");
    for role in [
        "missing", "../code", "/code", "a/b", "a\\b", ".", "..", "C:\\code",
    ] {
        write_json(&path, &agent("stable", role));
        let fault = load_config_directory(root.path()).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(fault.to_string().contains("a.json"), "{fault}");
    }
    write_json(&path, &agent("stable", "code"));
    write_json(&root.path().join("agents/b.json"), &agent("stable", "code"));
    let fault = load_config_directory(root.path()).unwrap_err();
    assert!(
        fault
            .to_string()
            .contains("duplicate Agent configuration key")
    );
    for key in ["", " \t", "bad\0key"] {
        write_json(&path, &agent(key, "code"));
        assert!(load_config_directory(root.path()).is_err());
    }
}

#[test]
fn malformed_unknown_and_incomplete_native_json_never_fall_back() {
    let root = tempfile::tempdir().unwrap();
    minimal(root.path());
    let path = root.path().join("agents/a.json");
    write_json(&path, &agent("stable", "code"));
    for candidate in [
        {
            let mut value = agent("stable", "code");
            value["mode"] = json!("memory");
            value
        },
        {
            let mut value = agent("stable", "code");
            value["session_defaults"] = json!({"reasoning":"auto"});
            value
        },
        {
            let mut value = agent("stable", "code");
            value["instructions"] = Value::Null;
            value
        },
    ] {
        write_json(&path, &candidate);
        assert!(load_config_directory(root.path()).is_err());
    }
    std::fs::write(&path, "{broken").unwrap();
    let fault = load_config_directory(root.path()).unwrap_err();
    assert!(fault.to_string().contains("a.json"));
    assert!(fault.to_string().contains("parse JSON"));
    write_json(&path, &agent("stable", "code"));
    write_json(
        &root.path().join("roles/unused.json"),
        &json!({"name":"Unused","description":"","unknown":true}),
    );
    assert!(
        load_config_directory(root.path())
            .unwrap_err()
            .to_string()
            .contains("unused.json")
    );
    std::fs::remove_file(root.path().join("roles/unused.json")).unwrap();
    let mut host = default_host_file();
    host["ui"] = json!({});
    write_json(&root.path().join("host.json"), &host);
    assert!(
        load_config_directory(root.path())
            .unwrap_err()
            .to_string()
            .contains("host.json")
    );
}

#[test]
fn path_selection_uses_home_defaults_and_independent_explicit_paths() {
    let home = std::env::home_dir().unwrap();
    let root = home.join(".minicore");
    let paths = resolve_config_paths(None, None).unwrap();
    assert_eq!(paths.config_dir, root.join("config"));
    assert_eq!(paths.data_root, root.join("data"));
    let paths = resolve_config_paths(
        Some(Path::new("chosen-config")),
        Some(Path::new("chosen-data")),
    )
    .unwrap();
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(paths.config_dir, cwd.join("chosen-config"));
    assert_eq!(paths.data_root, cwd.join("chosen-data"));
    assert!(resolve_config_paths(Some(Path::new("")), None).is_err());
    let config = tempfile::tempdir().unwrap();
    let paths = resolve_config_paths(Some(config.path()), None).unwrap();
    assert_eq!(paths.config_dir, config.path());
    assert_eq!(paths.data_root, root.join("data"));
    let paths = resolve_config_paths(None, Some(config.path())).unwrap();
    assert_eq!(paths.config_dir, root.join("config"));
    assert_eq!(paths.data_root, config.path());
}

#[test]
fn scaffold_is_native_explicit_and_does_not_replace_existing_files() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let created = create_config_directory(root.path(), Some(workspace.path())).unwrap();
    assert_eq!(created.len(), 9);
    assert!(created.iter().all(|path| path.is_absolute()));
    for rel in [
        "host.json",
        "extensions.json",
        "prompts/host.md",
        "prompts/subagent.md",
        "prompts/compaction.md",
        "prompts/compaction-continuation.md",
        "prompts/roles/coding.md",
        "roles/coding.json",
        "agents/assistant.json",
    ] {
        assert!(root.path().join(rel).is_file(), "missing {rel}");
    }
    let loaded = load_config_directory(root.path()).unwrap();
    assert_eq!(loaded.host.prompts.host.trim(), default_host_prompt());
    assert_eq!(
        loaded.host.prompts.effective_subagent().trim(),
        default_subagent_prompt()
    );
    assert_eq!(
        loaded.host.prompts.effective_compaction().trim(),
        default_compaction_prompt()
    );
    assert_eq!(
        loaded
            .host
            .prompts
            .effective_compaction_continuation()
            .trim(),
        default_compaction_continuation_prompt()
    );
    assert_eq!(
        loaded.agents[0].config.role.instructions.trim(),
        default_coding_role_prompt()
    );
    let workspace = workspace.path().canonicalize().unwrap();
    assert_eq!(loaded.agents.len(), 1);
    assert_eq!(loaded.agents[0].key, "assistant");
    assert_eq!(
        PathBuf::from(
            &loaded.agents[0]
                .config
                .session_defaults
                .workspace
                .as_ref()
                .unwrap()
                .path
        ),
        workspace
    );
    assert_eq!(
        loaded.host.workspace_roots,
        vec![workspace.to_str().unwrap()]
    );
    assert!(
        matches!(loaded.host.logging.output, LogOutput::File { ref path } if Path::new(path) == std::env::home_dir().unwrap().join(".minicore/logs").canonicalize().unwrap().join("host.log"))
    );
    assert!(!root.path().join("tui.json").exists());
    assert!(!root.path().join("data").exists());
    std::fs::write(root.path().join("host.json"), "keep this user edit").unwrap();
    assert!(
        create_config_directory(root.path(), Some(&workspace))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("host.json")).unwrap(),
        "keep this user edit"
    );

    // The repository's example-config directory must also load cleanly.
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../example-config");
    let loaded_example = load_config_directory(&example).unwrap();
    assert_eq!(loaded_example.agents.len(), 1);
    assert_eq!(
        loaded_example.agents[0]
            .config
            .role
            .instructions
            .replace("\r\n", "\n")
            .trim(),
        default_coding_role_prompt()
    );
}

#[test]
fn host_prompts_omission_and_roundtrip_preserve_defaults() {
    let original = HostConfig::default();
    let mut wire = serde_json::to_value(&original).unwrap();
    assert_eq!(wire["prompts"], json!({"host": ""}));
    assert!(wire.get("instructions").is_none());
    assert_eq!(
        serde_json::from_value::<HostConfig>(wire.clone()).unwrap(),
        original
    );
    wire.as_object_mut().unwrap().remove("prompts");
    assert_eq!(
        serde_json::from_value::<HostConfig>(wire).unwrap(),
        original
    );
    let custom = HostConfig {
        prompts: HostPrompts {
            host: "Host rules".into(),
            subagent: Some("Subagent rules".into()),
            compaction: Some("Compact rules".into()),
            compaction_continuation: Some("Continue rules".into()),
        },
        ..HostConfig::default()
    };
    let wire = serde_json::to_value(&custom).unwrap();
    assert_eq!(wire["prompts"]["host"], "Host rules");
    assert_eq!(wire["prompts"]["subagent"], "Subagent rules");
    assert_eq!(wire["prompts"]["compaction"], "Compact rules");
    assert_eq!(wire["prompts"]["compaction_continuation"], "Continue rules");
    assert_eq!(serde_json::from_value::<HostConfig>(wire).unwrap(), custom);
}

#[test]
fn unreferenced_provider_files_still_use_canonical_validation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("host.json");
    let mut host = default_host_file();
    for (name, field, value, expected) in [
        (
            "invalid\nname",
            "baseurl",
            json!("https://provider.example.invalid/v1"),
            r#"provider name "invalid\nname" is invalid"#,
        ),
        ("unused", "baseurl", json!("not a URL"), "invalid baseurl"),
        (
            "unused",
            "request_timeout_ms",
            json!(0),
            "invalid request timeout",
        ),
        (
            "unused",
            "stream",
            json!("wss"),
            "stream requires a provider protocol",
        ),
        (
            "invalid\nname",
            "api_key",
            json!("$failed reference"),
            r#"provider "invalid\nname" has an invalid API key environment reference"#,
        ),
    ] {
        let mut provider = json!({
            "baseurl": "https://provider.example.invalid/v1",
            "api": "chat_completions",
            "api_key": "$MODEL_KEY"
        });
        provider[field] = value;
        host["providers"] = json!({(name): provider});
        write_json(&path, &host);
        let error = load_config_directory(dir.path()).unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn two_model_names_share_a_provider_and_secrets_do_not_serialize() {
    let dir = tempfile::tempdir().unwrap();
    let mut host = default_host_file();
    host["providers"] = json!({
        "proxy": {"baseurl":"https://gateway.example/private/v1/", "api":"responses",
                  "stream":"wss", "api_key":"fixture-secret-do-not-emit"},
        "direct": {"baseurl":"http://127.0.0.1:8080/internal/v1", "api":"chat_completions",
                   "api_key":"$GATEWAY_KEY"}
    });
    host["models"] = json!([
        {"name":"primary", "provider":"proxy", "model":"remote/one",
         "context_window":128000, "reasoning":["auto","high"], "supports_tools":true,
         "web_search":"cached"},
        {"name":"secondary", "provider":"proxy", "model":"remote/two", "stream":"sse",
         "context_window":64000, "reasoning":["auto"], "supports_tools":true},
        {"name":"local", "provider":"direct", "model":"remote/three",
         "context_window":16000, "reasoning":["auto"], "supports_tools":false}
    ]);
    let host_path = dir.path().join("host.json");
    write_json(&host_path, &host);
    let config = load_config_directory(dir.path()).unwrap().host;
    let proxy = &config.providers["proxy"];
    assert_eq!(
        proxy.endpoint().as_deref(),
        Some("https://gateway.example/private/v1/responses")
    );
    assert_eq!(proxy.stream, Some(ResponsesStream::Wss));
    assert_eq!(config.models[0].stream, None);
    assert_eq!(
        config.effective_model_stream(&config.models[0]),
        Some(ResponsesStream::Wss)
    );
    assert_eq!(
        config.effective_model_stream(&config.models[1]),
        Some(ResponsesStream::Sse)
    );
    assert_eq!(
        config.inline_secrets.provider_key("proxy"),
        Some("fixture-secret-do-not-emit")
    );
    for model in &config.models[..2] {
        assert_eq!(model.provider, "proxy");
        assert!(config.model_supports_web_search(model));
    }
    assert_eq!(config.models[0].provider_model, "remote/one");
    assert_eq!(config.models[1].provider_model, "remote/two");
    let direct = &config.providers["direct"];
    assert_eq!(
        direct.endpoint().as_deref(),
        Some("http://127.0.0.1:8080/internal/v1/chat/completions")
    );
    assert_eq!(direct.api_key_env, "GATEWAY_KEY");
    assert_eq!(config.models[2].provider, "direct");
    assert!(!config.model_supports_web_search(&config.models[2]));
    assert!(!format!("{config:?}").contains("fixture-secret-do-not-emit"));
    assert!(
        !serde_json::to_string(&config)
            .unwrap()
            .contains("fixture-secret-do-not-emit")
    );

    // Minimal agent files may omit execution boilerplate and inherit protocol defaults.
    write_json(
        &dir.path().join("roles/code.json"),
        &json!({"name":"Coder","description":""}),
    );
    write_json(
        &dir.path().join("agents/minimal.json"),
        &json!({
            "key": "minimal",
            "name": "Minimal",
            "role": "code",
            "session_defaults": {
                "model": "primary",
                "execution": {"approval": "auto"}
            }
        }),
    );
    let minimal_loaded = load_config_directory(dir.path()).unwrap();
    assert_eq!(
        minimal_loaded.agents[0].config.session_defaults.execution,
        minicore_host_protocol::ExecutionSettings {
            approval: minicore_host_protocol::ApprovalMode::Auto,
            ..Default::default()
        }
    );

    host["models"][2]["stream"] = json!("sse");
    write_json(&host_path, &host);
    let fault = load_config_directory(dir.path()).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    assert!(
        fault
            .message()
            .contains("model local: stream requires a provider protocol")
    );
    host["models"][2]["stream"] = Value::Null;
    host["models"][0]["provider"] = json!("missing");
    write_json(&host_path, &host);
    assert!(
        load_config_directory(dir.path())
            .unwrap_err()
            .to_string()
            .contains("unknown provider")
    );
    host["models"][0]["provider"] = json!("proxy");
    host["providers"]["proxy"]["api_key"] = json!("${INVALID ENV}");
    write_json(&host_path, &host);
    let error = load_config_directory(dir.path()).unwrap_err().to_string();
    assert!(error.contains("invalid API key environment reference"));
    assert!(!error.contains("INVALID ENV"));
}

#[test]
fn host_model_retries_are_bounded_extra_attempts_and_cannot_be_overridden() {
    let root = tempfile::tempdir().unwrap();
    minimal(root.path());
    let path = root.path().join("host.json");
    let mut host = default_host_file();
    host.as_object_mut().unwrap().remove("model_retries");
    write_json(&path, &host);
    assert_eq!(
        load_config_directory(root.path())
            .unwrap()
            .host
            .model_retries,
        1
    );
    for retries in 0..=3 {
        host["model_retries"] = json!(retries);
        write_json(&path, &host);
        assert_eq!(
            load_config_directory(root.path())
                .unwrap()
                .host
                .model_retries,
            retries
        );
    }
    for invalid in [json!(4), json!(-1), json!(1.5), Value::Null] {
        host["model_retries"] = invalid;
        write_json(&path, &host);
        assert!(load_config_directory(root.path()).is_err());
    }
    host["model_retries"] = json!(1);
    write_json(&path, &host);
    let mut declaration = agent("worker", "code");
    declaration["session_defaults"]["execution"]["model_retry_attempts"] = json!(4);
    write_json(&root.path().join("agents/worker.json"), &declaration);
    let fault = load_config_directory(root.path()).unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    assert!(
        fault.message().contains("unknown configuration field"),
        "{fault}"
    );
    assert!(fault.message().contains("worker.json"), "{fault}");
}
