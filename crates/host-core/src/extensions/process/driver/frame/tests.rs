use super::super::{Phase, source};
use super::*;
use crate::{
    ExternalAgentRunner,
    config::ProcessLogMode,
    extensions::{
        ExternalAgentCapabilities, ExternalDriverResolveRequest, ExternalSessionKey,
        process::{protocol::MAX_FRAME_BYTES, tests::transport, transport::Failure},
    },
};
use minicore_host_protocol::{HostIncarnation, SessionId};
use minicore_host_runtime::model::{ModelDescriptor, ReasoningPreference};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

fn runner(transport: Arc<ProcessTransport>, calls: Arc<AtomicUsize>) -> ProcessExternalAgentRunner {
    let team_calls = calls.clone();
    ProcessExternalAgentRunner {
        transport,
        instance_id: 42,
        capabilities: ExternalAgentCapabilities {
            system_prompt_append: true,
            ..Default::default()
        },
        resume_domain: None,
        ctx: ExternalDriverResolveRequest {
            environment_exclusions: Default::default(),
            recovery_scope: Some("scope-test".into()),
            key: ExternalSessionKey {
                host_incarnation: HostIncarnation::new().unwrap(),
                driver_id: "fixture".parse().unwrap(),
                session_id: SessionId::new().unwrap(),
                remote_generation: 7,
            },
            descriptor: ModelDescriptor::new(
                "test/model".parse().unwrap(),
                4096,
                BTreeSet::from([ReasoningPreference::Auto]),
                true,
            )
            .unwrap(),
            provider: "test".into(),
            provider_model: "model".into(),
            reasoning: Default::default(),
            approval: Default::default(),
            external_agent: None,
            workspace_cwd: "/tmp".into(),
            system_prompt_append_builder: Arc::new(move || {
                format!("prompt {}", calls.fetch_add(1, Ordering::SeqCst))
            }),
            team_snapshot_provider: Some(Arc::new(move || {
                Some(format!(
                    "team {}",
                    team_calls.fetch_add(1, Ordering::SeqCst)
                ))
            })),
            tool_specs: vec![],
            model_timeout: Duration::from_secs(10),
        },
        strict: true,
        idle: Some(Duration::from_secs(4)),
        usage: source("test".into(), None),
        phase: Mutex::new(Phase::New(None)),
        bootstrap: Mutex::new(None),
        on_abort: None,
    }
}

#[tokio::test]
async fn bootstrap_reservations_match_actual_frame_across_decimal_id_boundaries() {
    let transport = Arc::new(transport(ProcessLogMode::None).await);
    // Initialization used ID 1. Abandoned reservations must never be reused.
    let mut next = 2;
    for (id, extra) in [(9, 0), (10, 1), (99, 1), (100, 0)] {
        while next < id {
            let _ = transport.reserve_request_id();
            next += 1;
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let runner = runner(transport.clone(), calls.clone());
        runner
            .ctx
            .environment_exclusions
            .include(["AT_MEASURE".into()]);
        let turn = TurnId::new().unwrap();
        let fragments = ["quoted \"fragment\"\n".to_owned()];
        let mut measured = vec![];
        let prefix = "escaped\n\"你";
        runner
            .write_text_bootstrap_frame(&turn, prefix, &fragments, &mut measured)
            .unwrap();
        let prompt = format!(
            "{prefix}{}",
            "x".repeat(MAX_FRAME_BYTES + extra - measured.len())
        );
        runner
            .ctx
            .environment_exclusions
            .include(["AFTER_MEASURE".into()]);
        measured.clear();
        runner
            .write_text_bootstrap_frame(&turn, &prompt, &fragments, &mut measured)
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(measured.len(), MAX_FRAME_BYTES + extra);
        let mut frame = runner.bootstrap.lock().unwrap().take().unwrap();
        frame.set_prompt(prompt);
        let TurnFrame {
            reserved,
            token,
            params,
        } = frame;
        assert_eq!(token.len(), 40);
        assert_eq!(params["expected_recovery_scope"], "scope-test");
        assert_eq!(params["model_timeout_ms"], 10_000);
        assert_eq!(params["effective_idle_timeout_ms"], 4_000);
        assert_eq!(params["excluded_env_vars"], json!(["AT_MEASURE"]));
        let route = transport.register_turn_route(token.clone()).unwrap();
        assert_eq!(reserved.request(START, &params).id, id);
        assert_eq!(
            serde_json::to_vec(&reserved.request(START, &params)).unwrap(),
            measured
        );
        next += 1;
        let result = transport
            .driver_request_with_id::<_, Value>(
                reserved,
                START,
                &params,
                CancellationToken::new(),
                Some((token.clone(), Box::new(|| {}))),
                None,
            )
            .await;
        if extra == 1 {
            assert!(matches!(result, Err(Failure::Oversized)));
        } else {
            let response = result.unwrap();
            assert_eq!(response["frame_bytes"], MAX_FRAME_BYTES);
            assert_eq!(response["request_id"], id);
            assert_eq!(response["token"], token);
        }
        drop(route);
    }
    transport.shutdown().await.unwrap();
}
