//! Prepare permits only live environment queries. History imports have no callback
//! route and cannot be reused even if their future is dropped mid-request.
use super::{
    ExternalAgentTurnRequest, ExternalPrepareOutcome, ExternalTurnHistoryMode,
    ExternalTurnSettlement, Failure, OnDispatch, ProcessExternalAgentRunner, ProcessTransport,
    driver_turn_fault, fault, rejected,
};
use crate::resources::RemoteContinuityEvidence;
use minicore_host_protocol::{
    AgentSource, ExternalHistoryEntry, ExternalResumeCapability, ExternalSessionRef, Fault,
    FaultKind, OperationId, RemoteDeliveryState, SessionId,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::time::sleep;

pub(super) enum Phase {
    New(Option<OnDispatch>),
    Prepared(Option<String>),
    Consumed,
}

#[derive(Deserialize)]
pub(super) struct TurnReply {
    delivery: RemoteDeliveryState,
    continuity_confirmed: bool,
    remote_session_id: Option<String>,
}

impl TurnReply {
    fn checked_delivery(&self, attempted: bool) -> Result<RemoteDeliveryState, Fault> {
        let delivery = self.delivery;
        if (self.continuity_confirmed && delivery != RemoteDeliveryState::Delivered)
            || (attempted && delivery == RemoteDeliveryState::NotDispatched)
        {
            return Err(rejected());
        }
        Ok(delivery)
    }
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum PrepareReply {
    Ready { remote_session_id: Option<String> },
    RemoteSessionNotFound { reason: String },
    Failed { reason: String },
}

fn validate_prepared_identity(resume: Option<&str>, reported: Option<&str>) -> Result<(), Fault> {
    if resume.is_some() && resume != reported {
        return Err(Fault::new(
            FaultKind::SessionConfigConflict,
            "external prepare did not confirm the requested remote session",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct Ack {}

#[derive(Serialize)]
struct Batch<'a> {
    session_id: &'a SessionId,
    remote_generation: u64,
    import_id: &'a str,
    entries: &'a [ExternalHistoryEntry],
}

pub(super) fn capacity() -> Fault {
    Fault::new(
        FaultKind::SessionHistoryCapacityExceeded,
        "external history exceeds the process extension frame limit",
    )
}

/// Armed after the Host has accepted cleanup responsibility, before the first
/// setup RPC. No async work or Session lock is required to revoke the route.
struct Candidate<'a>(Option<&'a ProcessExternalAgentRunner>);
impl Drop for Candidate<'_> {
    fn drop(&mut self) {
        if let Some(runner) = self.0 {
            runner.abort_candidate();
        }
    }
}
impl Candidate<'_> {
    fn release(mut self) {
        self.0 = None;
    }
}

impl Drop for ProcessExternalAgentRunner {
    fn drop(&mut self) {
        if matches!(self.phase.get_mut().unwrap(), Phase::Prepared(_)) {
            self.abort_candidate();
        }
    }
}

impl ProcessExternalAgentRunner {
    fn abort_candidate(&self) {
        if let Some(close) = &self.on_abort {
            close();
        } else {
            self.transport
                .close_session(&self.ctx.key.session_id, self.ctx.key.remote_generation);
        }
    }

    fn candidate(&self, commit: Option<OnDispatch>) -> Result<Candidate<'_>, Fault> {
        if let Some(commit) = commit {
            drop(commit()?);
        }
        Ok(Candidate(Some(self)))
    }

    fn consume(&self) -> Phase {
        std::mem::replace(&mut *self.phase.lock().unwrap(), Phase::Consumed)
    }

    pub(super) fn reference(&self, session_id: String) -> Result<ExternalSessionRef, Fault> {
        if session_id.trim().is_empty() || session_id.contains('\0') {
            return Err(rejected());
        }
        Ok(ExternalSessionRef {
            external_agent: AgentSource::External(self.ctx.key.driver_id.clone()),
            session_id,
            resume_domain: self.resume_domain.clone(),
        })
    }

    pub(super) fn resume_id<'a>(
        &self,
        req: &'a ExternalAgentTurnRequest,
    ) -> Result<Option<&'a str>, Fault> {
        if req.session_id != self.ctx.key.session_id
            || req.remote_generation != self.ctx.key.remote_generation
        {
            return Err(rejected());
        }
        match &req.history_mode {
            ExternalTurnHistoryMode::Resume { reference } => {
                if self.capabilities.resume_capability == ExternalResumeCapability::None
                    || self.reference(reference.session_id.clone())? != *reference
                {
                    return Err(rejected());
                }
                Ok(Some(&reference.session_id))
            }
            ExternalTurnHistoryMode::StructuredBootstrap { .. }
                if !self.capabilities.structured_history_replay =>
            {
                Err(rejected())
            }
            _ => Ok(None),
        }
    }

    pub(super) fn session_params(&self, resume: Option<&str>) -> Result<Value, Fault> {
        Ok(
            json!({"session_id":self.ctx.key.session_id,"remote_generation":self.ctx.key.remote_generation,
            "model":self.ctx.provider_model,"workspace":self.ctx.workspace_cwd.to_str().ok_or_else(rejected)?,
            "excluded_env_vars":self.ctx.environment_exclusions.names(),
            "model_timeout_ms":self.ctx.model_timeout.as_millis() as u64,
            "external_agent":self.ctx.external_agent,"resume_remote_session_id":resume}),
        )
    }

    async fn setup<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        req: &ExternalAgentTurnRequest,
        method: &'static str,
        params: &P,
    ) -> Result<R, Failure> {
        self.setup_with_callbacks(req, method, params, None, std::future::pending())
            .await
    }

    async fn setup_with_callbacks<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        req: &ExternalAgentTurnRequest,
        method: &'static str,
        params: &P,
        token: Option<String>,
        callbacks: impl Future<Output = Failure>,
    ) -> Result<R, Failure> {
        let cancel = req.cancellation.child_token();
        let request = self.transport.driver_request(
            method,
            params,
            cancel.clone(),
            token.map(|token| (token, Box::new(|| {}) as Box<dyn FnOnce() + Send>)),
            None,
        );
        tokio::pin!(request);
        let terminal = tokio::select! {
            biased;
            result = &mut request => Ok(result),
            _ = sleep(self.transport.call_timeout) => Err(Failure::Timeout),
            failure = callbacks => Err(failure),
        };
        let result = match terminal {
            Ok(result) => result,
            Err(reason) => {
                cancel.cancel();
                match request.await {
                    Err(Failure::ReapFailed) => Err(Failure::ReapFailed),
                    _ => Err(reason),
                }
            }
        };
        if matches!(result, Err(Failure::ReapFailed)) {
            req.sink
                .record_unconfirmed_cleanup(fault(Failure::ReapFailed).ensure_diagnostic_id());
        }
        if req.cancellation.is_cancelled() && result.is_ok() {
            return Err(Failure::Stopped);
        }
        result
    }

    pub(super) async fn prepare(&self, req: &ExternalAgentTurnRequest) -> ExternalPrepareOutcome {
        match self.probe(req).await {
            Ok(outcome) => outcome,
            Err(fault) => ExternalPrepareOutcome::Failed(fault),
        }
    }

    async fn probe(&self, req: &ExternalAgentTurnRequest) -> Result<ExternalPrepareOutcome, Fault> {
        if !self.capabilities.separate_session_prepare {
            return Ok(ExternalPrepareOutcome::Ready);
        }
        let resume = self.resume_id(req)?;
        let mut params = self.session_params(resume)?;
        let token = ProcessTransport::turn_token()?;
        let mut route = self.transport.register_compact_route(token.clone())?;
        params["callback_token"] = json!(token);
        let commit = {
            let mut phase = self.phase.lock().unwrap();
            let Phase::New(commit) = &mut *phase else {
                return Err(rejected());
            };
            let commit = commit.take();
            *phase = Phase::Consumed;
            commit
        };
        let candidate = self.candidate(commit)?;
        let callbacks = async {
            loop {
                let callback = tokio::select! {
                    biased;
                    _ = route.overloaded.cancelled() => return Failure::Protocol,
                    next = route.rx.recv() => match next {
                        Some(callback) => callback,
                        None => return Failure::Stopped,
                    },
                };
                let Some(id) = &callback.id else {
                    return Failure::Protocol;
                };
                // The compact route rejects business callbacks at admission.
                let value = (!req.cancellation.is_cancelled()
                    && !callback.cancellation().is_cancelled())
                .then(|| json!({"excluded_env_vars":self.ctx.environment_exclusions.names()}));
                if let Err(reason) = self.transport.reply(id, value) {
                    return reason;
                }
            }
        };
        let reply: PrepareReply = self
            .setup_with_callbacks(
                req,
                "driver.session.prepare",
                &params,
                Some(token),
                callbacks,
            )
            .await
            .map_err(|e| driver_turn_fault(self.ctx.key.driver_id.as_str(), e))?;
        drop(route);
        match reply {
            PrepareReply::Ready { remote_session_id } => {
                validate_prepared_identity(resume, remote_session_id.as_deref())?;
                if let Some(id) = remote_session_id {
                    req.sink.register_provisional_remote(self.reference(id)?);
                }
                *self.phase.lock().unwrap() = Phase::Prepared(resume.map(str::to_owned));
                candidate.release();
                Ok(ExternalPrepareOutcome::Ready)
            }
            PrepareReply::RemoteSessionNotFound { reason } if resume.is_some() => {
                Ok(ExternalPrepareOutcome::RemoteSessionNotFound { reason })
            }
            PrepareReply::Failed { reason } => {
                Err(Fault::new(FaultKind::TurnModelRequestFailed, reason))
            }
            _ => Err(rejected()),
        }
    }

    async fn import(
        &self,
        req: &ExternalAgentTurnRequest,
        entries: &[ExternalHistoryEntry],
    ) -> Result<String, Fault> {
        let id = OperationId::new().map_err(fault)?.to_string();
        let mut begin = self.session_params(None)?;
        begin["import_id"] = json!(id);
        begin["entry_count"] = json!(entries.len());
        let error = |reason| match reason {
            Failure::Oversized => capacity(),
            _ => driver_turn_fault(self.ctx.key.driver_id.as_str(), reason),
        };
        self.setup::<_, Ack>(req, "driver.history.import.begin", &begin)
            .await
            .map_err(error)?;
        let mut offset = 0;
        let mut size = entries.len();
        loop {
            let batch = Batch {
                session_id: &req.session_id,
                remote_generation: req.remote_generation,
                import_id: &id,
                entries: &entries[offset..offset + size],
            };
            match self
                .setup::<_, Ack>(req, "driver.history.import.batch", &batch)
                .await
            {
                // Oversized is produced by bounded JSON encoding before admission.
                // No remotely visible batch or business input is ever retried.
                Err(Failure::Oversized) if self.capabilities.chunked_history_import && size > 1 => {
                    size /= 2;
                    continue;
                }
                result => {
                    result.map_err(error)?;
                }
            }
            offset += size;
            if offset == entries.len() {
                break;
            }
            size = (entries.len() - offset).min(size.saturating_mul(2));
        }
        let commit = json!({"session_id":self.ctx.key.session_id,"remote_generation":self.ctx.key.remote_generation,"import_id":id});
        self.setup::<_, Ack>(req, "driver.history.import.commit", &commit)
            .await
            .map_err(error)?;
        Ok(id)
    }

    pub(super) async fn execute(&self, req: ExternalAgentTurnRequest) -> ExternalTurnSettlement {
        let attempted = Arc::new(AtomicBool::new(false));
        let result = self.dispatch(req, attempted.clone()).await;
        match result {
            Ok((delivery, continuity)) => ExternalTurnSettlement {
                result: Ok(()),
                delivery,
                continuity,
            },
            Err(fault) if attempted.load(Ordering::Acquire) => ExternalTurnSettlement {
                result: Err(fault),
                delivery: RemoteDeliveryState::UncertainOrInterrupted,
                continuity: RemoteContinuityEvidence::None,
            },
            Err(fault) => ExternalTurnSettlement::not_dispatched(fault),
        }
    }

    async fn dispatch(
        &self,
        req: ExternalAgentTurnRequest,
        attempted: Arc<AtomicBool>,
    ) -> Result<(RemoteDeliveryState, RemoteContinuityEvidence), Fault> {
        let resume = self.resume_id(&req)?;
        let (mut commit, mut candidate) = match self.consume() {
            Phase::New(commit) if !self.capabilities.separate_session_prepare => (commit, None),
            Phase::Prepared(saved) => {
                let guard = Candidate(Some(self));
                if saved.as_deref() != resume {
                    return Err(rejected());
                }
                (None, Some(guard))
            }
            _ => return Err(rejected()),
        };
        let mut import_id = None;
        if let ExternalTurnHistoryMode::StructuredBootstrap { entries } = &req.history_mode {
            if candidate.is_none() {
                candidate = Some(self.candidate(commit.take())?);
            }
            import_id = Some(self.import(&req, entries).await?);
        }
        let reply = self.run(req, import_id, commit, attempted.clone()).await?;
        let delivery = reply.checked_delivery(attempted.load(Ordering::Acquire))?;
        let reference = if delivery == RemoteDeliveryState::Delivered {
            reply
                .remote_session_id
                .map(|id| self.reference(id))
                .transpose()?
        } else {
            None
        };
        let continuity = if reply.continuity_confirmed {
            let capability = self.capabilities.resume_capability;
            if capability == ExternalResumeCapability::None {
                return Err(rejected());
            }
            RemoteContinuityEvidence::Confirmed {
                reference: reference.ok_or_else(rejected)?,
                capability,
            }
        } else {
            RemoteContinuityEvidence::None
        };
        if let Some(candidate) = candidate {
            candidate.release();
        }
        Ok((delivery, continuity))
    }
}

#[test]
fn successful_rpc_cannot_retract_dispatch_or_confirm_uncertain_delivery() {
    use RemoteDeliveryState::{Delivered, NotDispatched, UncertainOrInterrupted};
    for invalid in [
        r#"{"continuity_confirmed":false}"#,
        r#"{"delivery":null,"continuity_confirmed":false}"#,
    ] {
        assert!(serde_json::from_str::<TurnReply>(invalid).is_err());
    }
    let mut reply: TurnReply =
        serde_json::from_str(r#"{"delivery":"delivered","continuity_confirmed":false}"#).unwrap();
    assert_eq!(reply.checked_delivery(true).unwrap(), Delivered);
    reply.delivery = NotDispatched;
    assert_eq!(reply.checked_delivery(false).unwrap(), NotDispatched);
    assert!(reply.checked_delivery(true).is_err());
    reply.continuity_confirmed = true;
    assert!(reply.checked_delivery(false).is_err());
    reply.delivery = UncertainOrInterrupted;
    assert!(reply.checked_delivery(true).is_err());
    reply.continuity_confirmed = false;
    assert_eq!(
        reply.checked_delivery(true).unwrap(),
        UncertainOrInterrupted
    );
}

#[test]
fn resume_prepare_requires_the_exact_remote_identity() {
    for reported in [None, Some(""), Some("other"), Some("expected ")] {
        assert_eq!(
            validate_prepared_identity(Some("expected"), reported)
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionConfigConflict)
        );
    }
    validate_prepared_identity(Some("expected"), Some("expected")).unwrap();
    validate_prepared_identity(None, Some("new")).unwrap();
}
