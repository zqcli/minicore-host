use super::*;

#[tokio::test]
async fn agy_reasoning_requires_advertised_and_confirmed_selection() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    fs::create_dir_all(&workspace).unwrap();
    let mock_bin = write_mock_agy(root.path());
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = agy_host_config(&workspace);
    config.models[0]
        .supported_reasoning
        .extend([ReasoningPreference::Disabled, ReasoningPreference::Ultra]);
    let host = Host::open_configured(root.path().join("host-data"), config, |cfg| async {
        builder
            .prepare_with_credentials(cfg, empty_credentials())
            .await
            .map_err(|err| Fault::new(FaultKind::HostConfigInvalid, err.to_string()))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    for (name, env_key, reasoning, expected_fault) in [
        (
            "missing",
            Some("MOCK_AGY_NO_EFFORT"),
            ReasoningPreference::High,
            Some("did not advertise a selectable reasoning option"),
        ),
        (
            "ignored",
            Some("MOCK_AGY_IGNORE_EFFORT"),
            ReasoningPreference::High,
            Some("kept reasoning"),
        ),
        ("selected", None, ReasoningPreference::High, None),
        (
            "disabled",
            None,
            ReasoningPreference::Disabled,
            Some("does not support reasoning `disabled`"),
        ),
        (
            "ultra",
            None,
            ReasoningPreference::Ultra,
            Some("does not support reasoning `ultra`"),
        ),
        (
            "extended-disabled",
            Some("MOCK_AGY_EXTENDED_EFFORTS"),
            ReasoningPreference::Disabled,
            None,
        ),
        (
            "extended-ultra",
            Some("MOCK_AGY_EXTENDED_EFFORTS"),
            ReasoningPreference::Ultra,
            None,
        ),
        (
            "automatic",
            Some("MOCK_AGY_NO_EFFORT"),
            ReasoningPreference::Auto,
            None,
        ),
    ] {
        let log_path = root.path().join(format!("{name}.jsonl"));
        let mut config = agy_agent_config(
            &workspace,
            &mock_bin,
            &root.path().join("profile"),
            "agy/gemini-4-hydrogen",
            &log_path,
        );
        config.session_defaults.tools.clear();
        config.session_defaults.reasoning = reasoning;
        if let Some(key) = env_key {
            set_env(&mut config, key, "1");
        }
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: name.into(),
                    mode: StorageMode::Memory,
                    config,
                    default_session: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let target = SessionRef {
            agent_id: created.agent_id.unwrap(),
            session_id: created.session_id.unwrap(),
        };
        host.send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::Steer,
                    text: "Check the requested reasoning setting".into(),
                    in_reply_to: None,
                },
                target.clone(),
            ),
        )
        .unwrap();
        let turns = settled(&host, &caller, &target, 1).await;
        let prompted = read_log_events(&log_path)
            .iter()
            .any(|event| event["event"] == "session/prompt");
        if let Some(message) = expected_fault {
            assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed), "{name}");
            let fault = turns[0].fault.as_ref().unwrap();
            assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
            assert!(fault.message().contains(message), "{name}: {fault}");
            assert!(
                !prompted,
                "invalid configuration must fail before prompting"
            );
        } else {
            assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed), "{name}");
            assert!(prompted);
        }
    }
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
}

#[tokio::test]
async fn provider_requires_a_registered_driver_even_without_an_agent() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = agy_host_config(dir.path());
    config.providers.get_mut("agy").unwrap().api =
        ProviderApi::External("unregistered".parse().unwrap());
    let fault = HostResourceBuilder::builtins()
        .unwrap()
        .prepare(config)
        .await
        .err()
        .unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    assert!(fault.message().contains("unregistered"));
}
