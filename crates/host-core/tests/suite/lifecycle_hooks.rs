//! Native lifecycle hooks with the production Host, provider and tools.
use crate::support::{all_history, resources::*};
use minicore_host_core::{runtime_resources::HostResourceBuilder, *};
use minicore_host_protocol::*;
use minicore_host_runtime::tools::ToolResultOutcome;
use serde_json::json;
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::{Notify, mpsc};

async fn pending(host: &Host, caller: &CallerContext, target: &SessionRef) -> SessionSnapshot {
    let mut changes = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = host
                .session_state(caller, &SessionTarget::from(target))
                .unwrap();
            if !snapshot.data.pending_interactions.is_empty() {
                return snapshot;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("actual Runtime approval waiting point")
}

fn meta(hook_id: &str) -> HookMeta<'_> {
    HookMeta {
        priority: 0,
        extension_id: "test",
        hook_id,
    }
}

struct Prompt(&'static str, bool);
impl BeforePromptHook for Prompt {
    fn meta(&self) -> HookMeta<'_> {
        meta(self.0)
    }
    fn required(&self) -> bool {
        self.1
    }
    fn timeout(&self) -> Duration {
        Duration::from_millis(10)
    }
    fn before_prompt<'a>(
        &'a self,
        _: &'a PromptHookContext,
    ) -> HookFuture<'a, Result<Option<String>, String>> {
        Box::pin(async move {
            match self.0 {
                "timeout" => std::future::pending().await,
                "panic" => panic!("prompt hook"),
                "error" => Err("unavailable".into()),
                text => Ok(Some(text.into())),
            }
        })
    }
}

struct Gate(&'static str, Option<Arc<OnceLock<SessionId>>>);
impl BeforeToolcallHook for Gate {
    fn meta(&self) -> HookMeta<'_> {
        meta(self.0)
    }
    fn scope(&self) -> HookScope {
        self.1.as_ref().map_or(HookScope::All, |id| {
            HookScope::Session(id.get().unwrap().clone())
        })
    }
    fn timeout(&self) -> Duration {
        Duration::from_millis(10)
    }
    fn before_toolcall<'a>(
        &'a self,
        ctx: &'a ToolcallHookContext,
    ) -> HookFuture<'a, ToolcallGateDecision> {
        use ToolcallGateDecision::*;
        Box::pin(async move {
            match self.0 {
                "panic" => panic!("gate hook"),
                "timeout" => std::future::pending().await,
                "deny" => Deny {
                    reason: format!("blocked {}", ctx.tool_name),
                },
                "high" => RequireApproval {
                    prompt: "high".into(),
                    risk: ApprovalRisk::High,
                },
                "low" => RequireApproval {
                    prompt: "low".into(),
                    risk: ApprovalRisk::Low,
                },
                _ => Allow,
            }
        })
    }
}

struct Observer(
    mpsc::UnboundedSender<HookPoint>,
    Option<Arc<Notify>>,
    &'static str,
);
const POINTS: &[HookPoint] = &[
    HookPoint::SessionCreated,
    HookPoint::ToolcallDecided,
    HookPoint::ToolcallFinished,
    HookPoint::TurnFinished,
    HookPoint::SessionClosed,
];
impl ObserveHook for Observer {
    fn meta(&self) -> HookMeta<'_> {
        meta(self.2)
    }
    fn points(&self) -> &'static [HookPoint] {
        POINTS
    }
    fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()> {
        Box::pin(async move {
            self.0.send(ctx.point).unwrap();
            if let Some(release) = &self.1 {
                release.notified().await;
            }
        })
    }
}

struct Decisions(mpsc::UnboundedSender<ToolDecisionSource>);
impl ObserveHook for Decisions {
    fn meta(&self) -> HookMeta<'_> {
        meta("decisions")
    }
    fn points(&self) -> &'static [HookPoint] {
        &[HookPoint::ToolcallDecided]
    }
    fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()> {
        Box::pin(async move {
            let ObserveEvent::ToolcallDecided {
                decision_source, ..
            } = ctx.event.as_ref()
            else {
                panic!("unexpected observation")
            };
            self.0.send(*decision_source).unwrap();
        })
    }
}

async fn decision(rx: &mut mpsc::UnboundedReceiver<ToolDecisionSource>) -> ToolDecisionSource {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn fixture(server: &Server, hooks: Arc<HookRegistry>) -> (Arc<Host>, ConnectionHandle) {
    let mut cfg = config(&server.endpoint);
    cfg.tools = selection(&["write"]);
    let prepared = prepare(&HostResourceBuilder::builtins().unwrap(), cfg).await;
    let host = Host::memory_configured(prepared.with_hooks(hooks).unwrap()).unwrap();
    let conn = host.connect().unwrap();
    (host, conn)
}
fn write_call() -> String {
    tool_answer(
        "write-1",
        "write",
        json!({"path":"effect.txt","content":"written"}),
    )
}
async fn outcome(host: &Host, caller: &CallerContext, target: &SessionRef) -> ToolResultOutcome {
    let turns = settled(host, caller, target, 1).await;
    assert_eq!(
        turns[0].outcome,
        Some(TurnOutcome::Completed),
        "{:?}",
        turns[0].fault
    );
    all_history(host, caller, target)
        .await
        .unwrap()
        .into_iter()
        .find_map(|r| match r.item {
            HistoryItemData::ToolResult { result, .. } => Some(result.outcome),
            _ => None,
        })
        .expect("tool result")
}

#[tokio::test]
async fn ordered_prompt_skips_optional_failures_and_rejects_whole_oversize_fragments() {
    let mut hooks = HookRegistry::new().with_prompt_budget(8);
    for name in [
        "first",
        "timeout",
        "panic",
        "error",
        "oversized",
        "four",
        "尾",
    ] {
        hooks = hooks
            .with_before_prompt(Arc::new(Prompt(name, false)))
            .unwrap();
    }
    let mut server = Server::start(vec![(answer("ok"), None)]).await;
    let (host, conn) = fixture(&server, Arc::new(hooks)).await;
    let caller = conn.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "go");
    let request = server.request().await;
    let messages = request["messages"].as_array().unwrap();
    let prefix: Vec<_> = messages
        .iter()
        .take_while(|m| m["role"] == "system")
        .map(|m| m["content"].as_str().unwrap())
        .collect();
    assert!(prefix.ends_with(&["first", "尾"]), "{prefix:?}");
    assert!(!prefix.contains(&"four") && !prefix.contains(&"oversized"));
    assert_eq!(
        settled(&host, &caller, &target, 1).await[0].outcome,
        Some(TurnOutcome::Completed)
    );
}

#[tokio::test]
async fn required_prompt_timeout_fails_before_model() {
    let server = Server::start(vec![]).await;
    let hooks = HookRegistry::new()
        .with_before_prompt(Arc::new(Prompt("timeout", true)))
        .unwrap();
    let (host, conn) = fixture(&server, Arc::new(hooks)).await;
    let caller = conn.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "go");
    let turns = settled(&host, &caller, &target, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed));
    assert_eq!(turns[0].requests, 0);
    assert!(
        turns[0]
            .fault
            .as_ref()
            .unwrap()
            .to_string()
            .contains("timed out")
    );
}

#[tokio::test]
async fn auto_cannot_override_merged_approval_and_observers_receive_the_same_lifecycle() {
    let (tx, mut decisions) = mpsc::unbounded_channel();
    let mut hooks = HookRegistry::new()
        .with_observe(Arc::new(Decisions(tx)))
        .unwrap();
    let mut receivers = vec![];
    for name in ["events1", "events2"] {
        let (tx, rx) = mpsc::unbounded_channel();
        receivers.push(rx);
        hooks = hooks
            .with_observe(Arc::new(Observer(tx, None, name)))
            .unwrap();
    }
    for name in ["high", "low", "allow"] {
        hooks = hooks
            .with_before_toolcall(Arc::new(Gate(name, None)))
            .unwrap();
    }
    let server = Server::start(vec![(write_call(), None), (answer("done"), None)]).await;
    let dir = tempfile::tempdir().unwrap();
    let (host, conn) = fixture(&server, Arc::new(hooks)).await;
    let caller = conn.caller();
    let target = create(&host, &caller, selection(&["write"]), workspace(dir.path())).await;
    send(&host, &caller, &target, "write");
    let snapshot = pending(&host, &caller, &target).await;
    let waiting = &snapshot.data.pending_interactions[0];
    let InteractionRequestData::Approval { prompt, risk } = &waiting.request;
    assert_eq!(prompt, "high\nlow");
    assert_eq!(*risk, ApprovalRisk::High);
    assert!(!dir.path().join("effect.txt").exists());
    host.answer_interaction(
        &caller,
        InteractionAnswerRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            interaction_id: waiting.interaction_id.clone(),
            decision: ApprovalDecision::AllowOnce,
        },
    )
    .unwrap();
    assert_eq!(
        outcome(&host, &caller, &target).await,
        ToolResultOutcome::Success
    );
    assert!(dir.path().join("effect.txt").exists());
    assert_eq!(decision(&mut decisions).await, ToolDecisionSource::User);
    host.session_close(
        &caller,
        SessionCloseRequest {
            binding: BindingExpectation::Current {},
            target: target.into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    for mut receiver in receivers {
        for point in POINTS {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap(),
                Some(*point)
            );
        }
    }
}

#[tokio::test]
async fn deny_panic_and_timeout_are_fail_closed_and_session_scoped() {
    for name in ["deny", "panic", "timeout"] {
        let id = Arc::new(OnceLock::new());
        let hooks = HookRegistry::new()
            .with_before_toolcall(Arc::new(Gate("high", Some(id.clone()))))
            .unwrap()
            .with_before_toolcall(Arc::new(Gate(name, Some(id.clone()))))
            .unwrap()
            .with_before_toolcall(Arc::new(Gate("allow", None)))
            .unwrap();
        let server = Server::start(vec![
            (write_call(), None),
            (answer("done"), None),
            (write_call(), None),
            (answer("done"), None),
        ])
        .await;
        let dir = tempfile::tempdir().unwrap();
        let (host, conn) = fixture(&server, Arc::new(hooks)).await;
        let caller = conn.caller();
        let first = create(&host, &caller, selection(&["write"]), workspace(dir.path())).await;
        id.set(first.session_id.clone()).unwrap();
        let receipt = host
            .create_session_async(
                &caller,
                SessionCreate {
                    operation_id: OperationId::new().unwrap(),
                    target: AgentRef {
                        host_id: host.info(&caller).unwrap().host_id,
                        agent_id: first.agent_id.clone(),
                    },
                    mode: None,
                    overrides: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let second = SessionRef {
            agent_id: first.agent_id.clone(),
            session_id: receipt.session_id.unwrap(),
        };
        send(&host, &caller, &first, "blocked");
        assert_eq!(
            outcome(&host, &caller, &first).await,
            ToolResultOutcome::Denied
        );
        assert!(!dir.path().join("effect.txt").exists());
        send(&host, &caller, &second, "allowed");
        assert_eq!(
            outcome(&host, &caller, &second).await,
            ToolResultOutcome::Success
        );
        assert!(dir.path().join("effect.txt").exists());
    }
}

#[tokio::test]
async fn reload_freezes_turn_hooks_and_reports_the_deciding_generation() {
    for observe_first in [false, true] {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut server = Server::start(vec![
            (write_call(), Some(gate.clone())),
            (answer("done"), None),
            (write_call(), None),
            (answer("done"), None),
        ])
        .await;
        let dir = tempfile::tempdir().unwrap();
        let (tx, mut first) = mpsc::unbounded_channel();
        let mut hooks = HookRegistry::new();
        if observe_first {
            hooks.register_observe(Arc::new(Decisions(tx))).unwrap();
        }
        let (host, conn) = fixture(&server, Arc::new(hooks)).await;
        let caller = conn.caller();
        let target = create(&host, &caller, selection(&["write"]), workspace(dir.path())).await;
        send(&host, &caller, &target, "first");
        server.request().await;
        let (tx, mut second) = mpsc::unbounded_channel();
        let hooks = HookRegistry::new()
            .with_before_toolcall(Arc::new(Gate("deny", None)))
            .unwrap()
            .with_observe(Arc::new(Decisions(tx)))
            .unwrap();
        let mut cfg = config(&server.endpoint);
        cfg.tools = selection(&["write"]);
        let candidate = prepare(&HostResourceBuilder::builtins().unwrap(), cfg)
            .await
            .with_hooks(Arc::new(hooks))
            .unwrap();
        assert!(matches!(
            host.reload_configuration(&caller, 0, candidate)
                .await
                .unwrap(),
            HostReloadResult::Applied {
                config_revision: 1,
                ..
            }
        ));
        gate.add_permits(1);
        assert_eq!(
            outcome(&host, &caller, &target).await,
            ToolResultOutcome::Success
        );
        if observe_first {
            assert_eq!(decision(&mut first).await, ToolDecisionSource::HostPolicy);
        }
        send(&host, &caller, &target, "second");
        settled(&host, &caller, &target, 2).await;
        assert_eq!(decision(&mut second).await, ToolDecisionSource::Gate);
        let results = all_history(&host, &caller, &target)
            .await
            .unwrap()
            .into_iter()
            .filter_map(|r| match r.item {
                HistoryItemData::ToolResult { result, .. } => Some(result.outcome),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            results,
            [ToolResultOutcome::Success, ToolResultOutcome::Denied]
        );
    }
}

#[tokio::test]
async fn saturated_observer_never_backpressures_turn() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (fast, mut decisions) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let hooks = Arc::new(
        HookRegistry::new()
            .with_observe_queue_capacity(1)
            .with_observe(Arc::new(Decisions(fast)))
            .unwrap()
            .with_observe(Arc::new(Observer(tx, Some(release.clone()), "events")))
            .unwrap(),
    );
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(vec![(write_call(), None), (answer("done"), None)]).await;
    let (host, conn) = fixture(&server, hooks.clone()).await;
    let caller = conn.caller();
    let target = create(&host, &caller, selection(&["write"]), workspace(dir.path())).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap(),
        Some(HookPoint::SessionCreated)
    );
    send(&host, &caller, &target, "go");
    assert_eq!(
        outcome(&host, &caller, &target).await,
        ToolResultOutcome::Success
    );
    assert_eq!(hooks.dropped_observations(), 2);
    assert_eq!(
        decision(&mut decisions).await,
        ToolDecisionSource::HostPolicy
    );
    assert_eq!(
        hooks.dropped_observations_by_hook(),
        std::collections::BTreeMap::from([
            (("test".into(), "events".into()), 2),
            (("test".into(), "decisions".into()), 0),
        ])
    );
    release.notify_one();
    assert_eq!(rx.recv().await, Some(HookPoint::ToolcallDecided));
    release.notify_one();
}

#[tokio::test]
async fn native_prompt_cancellation_is_not_a_cleanup_failure() {
    struct Wait(Notify);
    impl BeforePromptHook for Wait {
        fn meta(&self) -> HookMeta<'_> {
            meta("wait")
        }
        fn before_prompt<'a>(
            &'a self,
            _: &'a PromptHookContext,
        ) -> HookFuture<'a, Result<Option<String>, String>> {
            Box::pin(async move {
                self.0.notify_one();
                std::future::pending().await
            })
        }
    }
    let wait = Arc::new(Wait(Notify::new()));
    let hooks = HookRegistry::new()
        .with_before_prompt(wait.clone())
        .unwrap();
    let server = Server::start(vec![]).await;
    let (host, conn) = fixture(&server, Arc::new(hooks)).await;
    let caller = conn.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "wait");
    tokio::time::timeout(Duration::from_secs(5), wait.0.notified())
        .await
        .unwrap();
    let turn_id = host
        .session_state(&caller, &SessionTarget::from(&target))
        .unwrap()
        .data
        .active_turn_id
        .unwrap();
    host.turn_cancel(
        &caller,
        TurnCancelRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            turn_id,
            operation_id: OperationId::new().unwrap(),
            keep_inbox: false,
        },
    )
    .unwrap();
    let turns = settled(&host, &caller, &target, 1).await;
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Cancelled));
    assert!(
        turns[0].cleanup_faults.is_empty(),
        "{:?}",
        turns[0].cleanup_faults
    );
}

fn prompt_context() -> PromptHookContext {
    PromptHookContext {
        host_id: HostId::new().unwrap(),
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
        source: AgentSource::Native,
        workspace: None,
        cancellation: Default::default(),
    }
}

#[tokio::test]
async fn required_budget_is_reserved_without_reordering_or_repeating_callbacks() {
    struct Fragment(
        HookMeta<'static>,
        &'static str,
        bool,
        mpsc::UnboundedSender<&'static str>,
    );
    impl BeforePromptHook for Fragment {
        fn meta(&self) -> HookMeta<'_> {
            self.0
        }
        fn required(&self) -> bool {
            self.2
        }
        fn before_prompt<'a>(
            &'a self,
            _: &'a PromptHookContext,
        ) -> HookFuture<'a, Result<Option<String>, String>> {
            Box::pin(async move {
                self.3.send(self.1).unwrap();
                Ok(Some(self.1.into()))
            })
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut hooks = HookRegistry::new().with_prompt_budget(7);
    for (priority, extension_id, hook_id, text, required) in [
        (2, "a", "z", "Z", false),
        (1, "b", "a", "尾", true),
        (1, "a", "b", "abc", false),
        (1, "a", "a", "超限", false),
    ] {
        hooks = hooks
            .with_before_prompt(Arc::new(Fragment(
                HookMeta {
                    priority,
                    extension_id,
                    hook_id,
                },
                text,
                required,
                tx.clone(),
            )))
            .unwrap();
    }
    assert_eq!(
        hooks.run_before_prompt(&prompt_context()).await.unwrap(),
        ["abc", "尾", "Z"]
    );
    for expected in ["超限", "abc", "尾", "Z"] {
        assert_eq!(rx.try_recv().unwrap(), expected);
    }
    assert!(rx.try_recv().is_err());
    assert!(
        hooks
            .with_before_prompt(Arc::new(Fragment(
                HookMeta {
                    priority: 99,
                    extension_id: "a",
                    hook_id: "a"
                },
                "dup",
                true,
                tx
            )))
            .is_err()
    );
}

#[tokio::test]
async fn required_fragments_fail_closed_when_their_combined_size_exceeds_budget() {
    let hooks = HookRegistry::new()
        .with_prompt_budget(5)
        .with_before_prompt(Arc::new(Prompt("abc", true)))
        .unwrap()
        .with_before_prompt(Arc::new(Prompt("尾", true)))
        .unwrap();
    assert!(
        hooks
            .run_before_prompt(&prompt_context())
            .await
            .unwrap_err()
            .to_string()
            .contains("byte budget")
    );
}

#[test]
fn duplicate_gate_and_observer_keys_are_refused() {
    let gate = Arc::new(Gate("allow", None));
    let observer = Arc::new(Observer(mpsc::unbounded_channel().0, None, "allow"));
    let hooks = HookRegistry::new()
        .with_before_toolcall(gate.clone())
        .unwrap()
        .with_observe(observer.clone())
        .unwrap();
    assert!(hooks.with_before_toolcall(gate).is_err());
    assert!(
        HookRegistry::new()
            .with_observe(observer.clone())
            .unwrap()
            .with_observe(observer)
            .is_err()
    );
}

#[tokio::test]
async fn session_creation_observer_distinguishes_forks() {
    struct Created(mpsc::UnboundedSender<(SessionId, SessionCreateReason)>);
    impl ObserveHook for Created {
        fn meta(&self) -> HookMeta<'_> {
            meta("created")
        }
        fn points(&self) -> &'static [HookPoint] {
            &[HookPoint::SessionCreated]
        }
        fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()> {
            Box::pin(async move {
                if let ObserveEvent::SessionCreated { source, reason, .. } = ctx.event.as_ref() {
                    self.0.send((source.session_id.clone(), *reason)).unwrap();
                }
            })
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let hooks = HookRegistry::new()
        .with_observe(Arc::new(Created(tx)))
        .unwrap();
    let server = Server::start(vec![]).await;
    let (host, conn) = fixture(&server, Arc::new(hooks)).await;
    let caller = conn.caller();
    let target = create(&host, &caller, vec![], None).await;
    let fork = host
        .session_fork(
            &caller,
            &SessionTarget::from(&target),
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                anchor: None,
                placement: SessionForkPlacement::Child,
            },
        )
        .await
        .unwrap()
        .data;
    for expected in [
        (target.session_id, SessionCreateReason::Created),
        (fork.session.session_id, SessionCreateReason::Forked),
    ] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
}

#[tokio::test]
async fn concurrent_calls_share_one_approval_slot_and_drop_releases_it() {
    use crate::support::local_tools as local;
    use minicore_host_runtime::{PendingInteraction, tools::*};
    use tokio::sync::{Mutex, oneshot};
    struct ApprovalOwner {
        queue: Arc<Mutex<()>>,
        requested: mpsc::UnboundedSender<(PendingInteraction, oneshot::Sender<ApprovalDecision>)>,
        finished: mpsc::UnboundedSender<InteractionId>,
    }
    impl ToolBatchHost for ApprovalOwner {
        fn interaction_queue(&self) -> Option<Arc<Mutex<()>>> {
            Some(self.queue.clone())
        }
        fn observe(&self, _: ToolBatchEvent) {}
        fn request_interaction(
            &self,
            request: PendingInteraction,
            reply: oneshot::Sender<ApprovalDecision>,
        ) -> Result<(), ToolBatchStop> {
            self.requested.send((request, reply)).unwrap();
            Ok(())
        }
        fn finish_interaction(&self, id: InteractionId) {
            self.finished.send(id).unwrap();
        }
    }
    struct Ask;
    impl ToolPolicy for Ask {
        fn decide(&self, _: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
            ToolDecision::require_approval(ApprovalRequest::new("allow?", ApprovalRisk::Low)?)
        }
    }
    let (requested, mut requests) = mpsc::unbounded_channel();
    let (finished, mut finishes) = mpsc::unbounded_channel();
    let owner = ApprovalOwner {
        queue: Arc::default(),
        requested,
        finished,
    };
    let (root, tools, _) = local::fixture().await;
    let config = local::tool_config(&tools, &["write"], None);
    let context = local::batch_context(&Default::default());
    let call = |id: &str| local::tool_call(id, "write", json!({"path":id,"content":"ok"}));
    let (a, b) = (call("first"), call("second"));
    let mut first = Box::pin(run_tool_call(
        config.tools(),
        Some(&Ask),
        &a,
        &context,
        &owner,
    ));
    let mut second = Box::pin(run_tool_call(
        config.tools(),
        Some(&Ask),
        &b,
        &context,
        &owner,
    ));
    assert!(futures_util::poll!(&mut first).is_pending());
    let (pending, stale) = requests.try_recv().unwrap();
    assert!(futures_util::poll!(&mut second).is_pending());
    assert!(requests.try_recv().is_err());
    drop(first);
    assert_eq!(finishes.try_recv().unwrap(), pending.interaction_id);
    assert!(stale.is_closed());
    assert!(futures_util::poll!(&mut second).is_pending());
    let (pending, reply) = requests.try_recv().unwrap();
    assert_eq!(pending.tool_call_id.as_str(), "second");
    reply.send(ApprovalDecision::AllowOnce).unwrap();
    assert_eq!(second.await.result.outcome, ToolResultOutcome::Success);
    assert_eq!(finishes.try_recv().unwrap(), pending.interaction_id);
    tools.finish().await;
    assert!(!root.path().join("first").exists());
    assert!(root.path().join("second").exists());
}
