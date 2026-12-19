//! A process reports facts and requests Host execution; the Host owns history and IDs.
mod callbacks;
mod frame;
mod history;
use crate::resources::{ExternalPrepareOutcome, ExternalTurnHistoryMode, ExternalTurnSettlement};
use history::{Phase, TurnReply};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

use super::transport::OnDispatch;
use super::{
    fault::{compaction_fault, driver_turn_fault},
    protocol::{DriverCaps, present},
    transport::{Failure, ProcessTransport, fault},
};
use crate::{
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
    ExternalAgentTurnRequest,
    extensions::{
        ExternalAgentCapabilities, ExternalAgentDriver, ExternalConfigChangeEffect,
        ExternalDriverResolveRequest, ExternalResumeDomain, ExternalSessionKey, invalid,
    },
};
use callbacks::{CallbackError, Turn};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    CompactionOutcome, ExtensionHealthState, ExtensionId, ExternalAgentConfig, ExternalAgentId,
    ExternalCompaction, ExternalContextSnapshot, Fault, FaultKind,
};
use minicore_host_runtime::model::{
    ModelCredentialSource, ModelDescriptor, ModelUsageSource, Usage,
};
use serde::Deserialize;
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

pub(crate) struct ProcessExternalAgentDriver {
    id: ExternalAgentId,
    instance_id: u64,
    caps: DriverCaps,
    transport: Arc<ProcessTransport>,
}

impl ProcessExternalAgentDriver {
    pub(crate) fn extension_instance_id(&self) -> u64 {
        self.instance_id
    }
    pub(super) fn new(
        id: &ExtensionId,
        instance_id: u64,
        transport: Arc<ProcessTransport>,
        caps: &DriverCaps,
    ) -> Result<Self, Fault> {
        Ok(Self {
            id: id
                .as_str()
                .parse()
                .map_err(|_| invalid("invalid process driver ID"))?,
            instance_id,
            caps: caps.clone(),
            transport,
        })
    }

    pub(crate) fn resolve_turn_with_commit(
        &self,
        req: ExternalDriverResolveRequest,
        on_dispatch: OnDispatch,
        on_abort: Box<dyn Fn() + Send + Sync>,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        self.resolve_turn_inner(req, Some(on_dispatch), Some(on_abort))
    }

    pub(crate) fn compact_session_with_commit(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
        on_dispatch: Option<OnDispatch>,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(async move {
            let error = |failure| compaction_fault(self.id.as_str(), failure);
            if !self.caps.compaction {
                return Err(Fault::new(
                    FaultKind::SessionCompactionFailed,
                    "process driver does not support compaction",
                ));
            }
            let params = json!({
                "session_id":req.session_id,"remote_generation":req.remote_generation,"remote_session_id":req.external_session.session_id,
                "workspace":cwd.to_str().ok_or_else(|| error(Failure::Protocol))?,
                "model":provider_model,"external_agent":req.config.external_agent,
            });
            let cancel = req.cancellation.child_token();
            let reap_failed = || {
                req.record_unconfirmed_cleanup(
                    Fault::new(
                        FaultKind::HostLifecycleUnavailable,
                        Failure::ReapFailed.to_string(),
                    )
                    .ensure_diagnostic_id(),
                );
                error(Failure::ReapFailed)
            };
            let request = self.transport.driver_request::<_, CompactReply>(
                "driver.session.compact",
                &params,
                cancel.clone(),
                None,
                on_dispatch,
            );
            tokio::pin!(request);
            let reply = match timeout(self.transport.call_timeout, &mut request).await {
                Ok(Err(Failure::CancelledBeforeSend)) => {
                    return Ok(ExternalAgentCompactionResult {
                        outcome: CompactionOutcome::Cancelled {},
                        context: None,
                        usage: None,
                        usage_source: None,
                    });
                }
                Ok(Err(Failure::ReapFailed)) => return Err(reap_failed()),
                Ok(result) => result.map_err(error)?,
                Err(_) => {
                    cancel.cancel();
                    // A late confirmed checkpoint or token charge is still real.
                    match request.await {
                        Ok(reply) => reply,
                        Err(Failure::ReapFailed) => return Err(reap_failed()),
                        Err(_) => return Err(error(Failure::Timeout)),
                    }
                }
            };
            let outcome = match (reply.outcome.as_str(), reply.compaction) {
                ("compacted", Some(compaction)) if compaction.validate().is_ok() => {
                    CompactionOutcome::ExternalCompacted { compaction }
                }
                ("unchanged", None) => CompactionOutcome::Unchanged {},
                ("cancelled", None) => CompactionOutcome::Cancelled {},
                ("failed", None) => CompactionOutcome::Failed {
                    fault: Fault::new(
                        FaultKind::SessionCompactionFailed,
                        format!("[ext:{}] external compaction failed", self.id),
                    ),
                },
                _ => {
                    let reason = self.transport.invalid_response();
                    self.transport
                        .wait_reaped()
                        .await
                        .map_err(|_| reap_failed())?;
                    return Err(error(reason));
                }
            };
            Ok(ExternalAgentCompactionResult {
                outcome,
                context: reply.context.map(|context| ExternalContextSnapshot {
                    model: req.config.model,
                    external_session_id: req.external_session.session_id,
                    used_tokens: context.used_tokens,
                    window_tokens: context.window_tokens,
                }),
                usage: reply.usage,
                usage_source: Some(source(provider)),
            })
        })
    }

    fn resolve_turn_inner(
        &self,
        req: ExternalDriverResolveRequest,
        on_dispatch: Option<OnDispatch>,
        on_abort: Option<Box<dyn Fn() + Send + Sync>>,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        Box::pin(async move {
            if req.key.driver_id != self.id
                || self.transport.health().state != ExtensionHealthState::Ready
            {
                return Err(fault("process driver unavailable"));
            }
            Ok(Arc::new(ProcessExternalAgentRunner {
                transport: self.transport.clone(),
                instance_id: self.instance_id,
                capabilities: self.capabilities(),
                resume_domain: self.caps.resume_domain.clone(),
                usage: source(req.provider.clone()),
                ctx: req,
                phase: Mutex::new(Phase::New(on_dispatch)),
                bootstrap: Mutex::new(None),
                on_abort,
            }) as Arc<dyn ExternalAgentRunner>)
        })
    }
}

fn source(provider: String) -> ModelUsageSource {
    ModelUsageSource {
        provider,
        credential: ModelCredentialSource::External,
    }
}

#[derive(Deserialize)]
struct ContextUsage {
    used_tokens: u64,
    window_tokens: Option<u64>,
}

#[derive(Deserialize)]
struct CompactReply {
    outcome: String,
    #[serde(default, deserialize_with = "present")]
    compaction: Option<ExternalCompaction>,
    usage: Option<Usage>,
    context: Option<ContextUsage>,
}

impl ExternalAgentDriver for ProcessExternalAgentDriver {
    fn id(&self) -> &ExternalAgentId {
        &self.id
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        ExternalAgentCapabilities {
            system_prompt_append: self.caps.system_prompt_append,
            dynamic_prompt_fragments: self.caps.dynamic_prompt_fragments,
            compaction: self.caps.compaction,
            approval: self.caps.approval,
            resume_capability: self.caps.resume_capability,
            structured_history_replay: self.caps.structured_history_replay,
            chunked_history_import: self.caps.chunked_history_import,
            separate_session_prepare: self.caps.separate_session_prepare,
        }
    }
    fn resume_domain_policy(&self) -> ExternalResumeDomain {
        match self.caps.resume_capability {
            minicore_host_protocol::ExternalResumeCapability::None => {
                ExternalResumeDomain::Required(None)
            }
            _ if self.caps.resume_domain.is_none() => ExternalResumeDomain::Unscoped,
            _ => ExternalResumeDomain::Required(self.caps.resume_domain.clone()),
        }
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        Ok(raw.cloned())
    }
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        if old == new {
            ExternalConfigChangeEffect::PreserveRemote
        } else {
            ExternalConfigChangeEffect::InvalidateRemote
        }
    }
    fn resolve_turn(
        &self,
        req: ExternalDriverResolveRequest,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        self.resolve_turn_inner(req, None, None)
    }
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        self.compact_session_with_commit(req, cwd, provider, provider_model, None)
    }
    fn close_session(&self, key: &ExternalSessionKey) {
        self.transport
            .close_session(&key.session_id, key.remote_generation);
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
        // ProcessExtensionInstance is the sole process lifecycle owner.
        Box::pin(async { Ok(()) })
    }
}

struct ProcessExternalAgentRunner {
    transport: Arc<ProcessTransport>,
    instance_id: u64,
    capabilities: ExternalAgentCapabilities,
    resume_domain: Option<String>,
    ctx: ExternalDriverResolveRequest,
    usage: ModelUsageSource,
    phase: Mutex<Phase>,
    bootstrap: Mutex<Option<frame::TurnFrame>>,
    on_abort: Option<Box<dyn Fn() + Send + Sync>>,
}

impl ExternalAgentRunner for ProcessExternalAgentRunner {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.ctx.descriptor
    }
    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.usage)
    }
    fn extension_instance_id(&self) -> Option<u64> {
        Some(self.instance_id)
    }
    fn text_bootstrap_limit_bytes(&self) -> u64 {
        super::protocol::MAX_FRAME_BYTES as u64
    }
    fn write_text_bootstrap_frame(
        &self,
        turn_id: &minicore_host_protocol::TurnId,
        packed_prompt: &str,
        prompt_fragments: &[String],
        writer: &mut dyn std::io::Write,
    ) -> serde_json::Result<()> {
        self.measure_text_bootstrap_frame(turn_id, packed_prompt, prompt_fragments, writer)
    }
    fn prepare_session<'a>(
        &'a self,
        request: &'a ExternalAgentTurnRequest,
    ) -> BoxFuture<'a, ExternalPrepareOutcome> {
        Box::pin(self.prepare(request))
    }
    fn run_turn(&self, request: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
        Box::pin(self.execute(request))
    }
}

fn rejected() -> Fault {
    Fault::new(
        FaultKind::TurnModelRequestFailed,
        "invalid or interrupted process Turn",
    )
}

async fn budget(mut remaining: Duration, mut approval: watch::Receiver<bool>) {
    loop {
        let paused = *approval.borrow_and_update();
        let since = Instant::now();
        tokio::select! {
            biased;
            _ = sleep(remaining), if !paused => return,
            changed = approval.changed() => {
                if !paused {
                    remaining = remaining.saturating_sub(since.elapsed());
                }
                if changed.is_err() {
                    return sleep(remaining).await;
                }
            }
        }
    }
}

impl ProcessExternalAgentRunner {
    fn team_snapshot(&self) -> Option<String> {
        self.ctx.team_snapshot_provider.as_ref().and_then(|f| f())
    }

    async fn run(
        &self,
        mut req: ExternalAgentTurnRequest,
        import_id: Option<String>,
        on_dispatch: Option<OnDispatch>,
        attempted: Arc<AtomicBool>,
    ) -> Result<TurnReply, Fault> {
        let text_bootstrap = matches!(
            req.history_mode,
            ExternalTurnHistoryMode::TextBootstrap { .. }
        );
        let mut frame = self.start_frame(&req, import_id)?;
        let prompt = match req.history_mode {
            ExternalTurnHistoryMode::TextBootstrap { packed_prompt } => packed_prompt,
            _ => req.prompt_text,
        };
        frame.set_prompt(prompt);
        let frame::TurnFrame {
            reserved,
            token,
            params,
        } = frame;
        let mut route = self.transport.register_turn_route(token)?;
        let error = |failure| match failure {
            Failure::Oversized if text_bootstrap => history::capacity(),
            _ => driver_turn_fault(self.ctx.key.driver_id.as_str(), failure),
        };
        let cancel = CancellationToken::new();
        let (started_tx, mut started_rx) = oneshot::channel();
        let sink = req.sink.clone();
        let written = Box::new(move || {
            sink.mark_business_input_dispatched();
            let _ = started_tx.send(());
        });
        let on_dispatch: OnDispatch = Box::new(move || {
            let replaced = match on_dispatch {
                Some(commit) => commit()?,
                None => [None, None],
            };
            // A partial write is ambiguous even if no flush acknowledgement arrives.
            attempted.store(true, Ordering::Release);
            Ok(replaced)
        });
        let request = self.transport.driver_request_with_id::<_, TurnReply>(
            reserved,
            frame::START,
            &params,
            cancel.clone(),
            Some((route.token.clone(), written)),
            Some(on_dispatch),
        );
        let start = async {
            let result = request.await;
            if let Err(Failure::ReapFailed) = &result {
                req.sink
                    .record_unconfirmed_cleanup(fault(Failure::ReapFailed).ensure_diagnostic_id());
            }
            result
        };
        tokio::pin!(start);
        let mut turn = Turn::new(self, req.sink.as_ref(), req.loop_id);
        let overloaded = route.overloaded.clone();
        let token = route.token.clone();
        let callbacks = req.cancellation.child_token();
        let process = async {
            loop {
                let callback = tokio::select! {
                    biased;
                    _ = callbacks.cancelled() => return Err(rejected()),
                    next = route.rx.recv() => next.ok_or_else(rejected)?,
                };
                let result = {
                    let work = turn.accept(&callback, callbacks.child_token());
                    tokio::pin!(work);
                    tokio::select! {
                        biased;
                        _ = callbacks.cancelled() => {
                            drop(route);
                            if let Err(CallbackError::Sink(fault)) = work.await {
                                return Err(fault);
                            }
                            return Err(rejected());
                        }
                        result = &mut work => result,
                    }
                };
                if turn.completed {
                    drop(route);
                    let id = callback.id.as_ref().ok_or_else(rejected)?;
                    return self.transport.reply(id, result.ok()).map_err(error);
                }
                match result {
                    Ok(value) => {
                        if let Some(id) = &callback.id {
                            self.transport.reply(id, Some(value)).map_err(error)?;
                        }
                    }
                    Err(reason) => {
                        if let Some(id) = &callback.id {
                            self.transport.reply(id, None).map_err(error)?;
                        }
                        match reason {
                            CallbackError::Sink(fault) => return Err(fault),
                            CallbackError::Invalid if callback.id.is_none() => {
                                return Err(rejected());
                            }
                            CallbackError::Invalid => {}
                        }
                    }
                }
            }
        };
        let result = {
            tokio::pin!(process);
            let deadline = budget(self.ctx.model_timeout, req.approval_active);
            tokio::pin!(deadline);
            let mut started = false;
            let mut steer_pending = false;
            loop {
                let reason = tokio::select! {
                    biased;
                    _ = req.cancellation.cancelled() => rejected(),
                    _ = overloaded.cancelled() => error(Failure::Protocol),
                    _ = &mut deadline => error(Failure::Timeout),
                    result = &mut start => {
                        callbacks.cancel();
                        let _ = process.await;
                        break Err(result.err().map(error).unwrap_or_else(rejected));
                    }
                    result = &mut process => {
                        if result.is_ok() {
                            // claim_terminal also cancels the Turn token. Its successful
                            // callback still owns the final RPC handshake.
                            if let Ok(reply) = timeout(self.transport.call_timeout, &mut start).await {
                                break reply.map_err(error);
                            }
                        }
                        cancel.cancel();
                        if let Err(Failure::ReapFailed) = start.await {
                            break Err(error(Failure::ReapFailed));
                        }
                        break Err(result.err().unwrap_or_else(|| error(Failure::Timeout)));
                    }
                    written = &mut started_rx, if !started => {
                        if written.is_err() { error(Failure::Io) } else {
                            started = true;
                            continue;
                        }
                    }
                    () = std::future::ready(()), if started && steer_pending => {
                        steer_pending = false;
                        match self.transport.send_turn_notification(
                            "driver.turn.steer_available", json!({"callback_token":token}),
                        ) {
                            Ok(()) => continue,
                            Err(reason) => error(reason),
                        }
                    }
                    Some(()) = req.steer_rx.recv() => {
                        steer_pending = true;
                        continue;
                    }
                };
                // Revoke and drain the admitted callback alongside the original
                // RPC. Neither the next Turn nor a reload may race a slow stop.
                callbacks.cancel();
                cancel.cancel();
                let (_, terminal) = tokio::join!(biased; process, start);
                if let Err(Failure::ReapFailed) = terminal {
                    break Err(error(Failure::ReapFailed));
                }
                break Err(reason);
            }
        };
        if result.is_err() {
            turn.close_tools(req.cancellation.is_cancelled()).await?;
        }
        result
    }
}
