//! A process reports facts and requests Host execution; the Host owns history and IDs.
mod callbacks;
mod compact;
mod frame;
mod history;
mod idle;
mod inspect;
mod run;
use crate::resources::{ExternalPrepareOutcome, ExternalTurnHistoryMode, ExternalTurnSettlement};
use history::{Phase, TurnReply};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

use super::{
    fault::{compaction_fault, driver_turn_fault},
    protocol::{DriverCaps, present},
    transport::{Failure, LONG_CANCEL_GRACE, OnDispatch, ProcessTransport, fault},
};
use crate::{
    ExternalAgentCompactionRequest, ExternalAgentCompactionResult, ExternalAgentRunner,
    ExternalAgentTurnRequest,
    extensions::{
        ExternalAgentCapabilities, ExternalAgentDriver, ExternalConfigChangeEffect,
        ExternalDriverResolveRequest, ExternalDriverRuntimeInspect, ExternalResumeDomain,
        ExternalSessionKey, invalid,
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

fn grace(strict: bool) -> Duration {
    if strict {
        Duration::from_secs(10)
    } else {
        LONG_CANCEL_GRACE
    }
}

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
        runtime: ExternalDriverRuntimeInspect,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        self.resolve_turn_inner(req, Some(on_dispatch), Some(on_abort), runtime)
    }

    fn resolve_turn_inner(
        &self,
        req: ExternalDriverResolveRequest,
        on_dispatch: Option<OnDispatch>,
        on_abort: Option<Box<dyn Fn() + Send + Sync>>,
        runtime: ExternalDriverRuntimeInspect,
    ) -> BoxFuture<'_, Result<Arc<dyn ExternalAgentRunner>, Fault>> {
        Box::pin(async move {
            if req.recovery_scope != runtime.recovery_scope {
                return Err(rejected());
            }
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
                usage: source(req.provider.clone(), runtime.profile_name),
                strict: self.caps.strict_recovery,
                idle: self
                    .caps
                    .idle_timeout
                    .then_some(runtime.idle_timeout.unwrap_or(req.model_timeout)),
                ctx: req,
                phase: Mutex::new(Phase::New(on_dispatch)),
                bootstrap: Mutex::new(None),
                on_abort,
            }) as Arc<dyn ExternalAgentRunner>)
        })
    }
}

fn source(provider: String, profile: Option<String>) -> ModelUsageSource {
    ModelUsageSource {
        provider,
        credential: profile.map_or(
            ModelCredentialSource::External,
            ModelCredentialSource::Profile,
        ),
    }
}

#[derive(Deserialize)]
struct ContextUsage {
    used_tokens: u64,
    window_tokens: Option<u64>,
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
    fn supports_async_config_inspect(&self) -> bool {
        self.caps.strict_recovery
    }
    fn normalize_config_async<'a>(
        &'a self,
        raw: Option<&'a ExternalAgentConfig>,
    ) -> BoxFuture<'a, Result<Option<ExternalAgentConfig>, Fault>> {
        Box::pin(self.validate_config(raw))
    }
    fn inspect_runtime_async<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a crate::ToolEnvironmentExclusions,
    ) -> BoxFuture<'a, Result<ExternalDriverRuntimeInspect, Fault>> {
        Box::pin(self.inspect_runtime(config, exclusions))
    }
    fn resume_domain_policy(&self) -> ExternalResumeDomain {
        if self.caps.strict_recovery && self.caps.resume_domain.is_none() {
            return ExternalResumeDomain::Unscoped;
        }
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
        Box::pin(async move {
            let mut req = req;
            let runtime = self
                .inspect_runtime(req.external_agent.as_ref(), &req.environment_exclusions)
                .await?;
            if req.recovery_scope.is_none() {
                req.recovery_scope = runtime.recovery_scope.clone();
            }
            self.resolve_turn_inner(req, None, None, runtime).await
        })
    }
    fn compact_session(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(async move {
            let mut req = req;
            let runtime = self
                .inspect_runtime(
                    req.config.external_agent.as_deref(),
                    &req.environment_exclusions,
                )
                .await?;
            if req.recovery_scope.is_none() {
                req.recovery_scope = runtime.recovery_scope.clone();
            }
            self.compact_session_with_commit(req, cwd, provider, provider_model, None, runtime)
                .await
        })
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
    strict: bool,
    idle: Option<Duration>,
    usage: ModelUsageSource,
    phase: Mutex<Phase>,
    bootstrap: Mutex<Option<frame::TurnFrame>>,
    on_abort: Option<Box<dyn Fn() + Send + Sync>>,
}

impl ExternalAgentRunner for ProcessExternalAgentRunner {
    fn recovery_scope(&self) -> Option<&str> {
        self.ctx.recovery_scope.as_deref()
    }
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
