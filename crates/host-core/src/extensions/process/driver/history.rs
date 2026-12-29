//! A runner admits a single Turn and confirms continuity only after delivery.
use super::{
    ExternalAgentTurnRequest, ExternalTurnHistoryMode, ExternalTurnSettlement, OnDispatch,
    ProcessExternalAgentRunner, rejected,
};
use crate::resources::RemoteContinuityEvidence;
use minicore_host_protocol::{
    AgentSource, ExternalResumeCapability, ExternalSessionRef, Fault, FaultKind,
    RemoteDeliveryState,
};
use serde::Deserialize;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub(super) enum Phase {
    New(Option<OnDispatch>),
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

pub(super) fn capacity() -> Fault {
    Fault::new(
        FaultKind::SessionHistoryCapacityExceeded,
        "external history exceeds the process extension frame limit",
    )
}

impl ProcessExternalAgentRunner {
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
                if self.reference(reference.session_id.clone())? != *reference {
                    return Err(rejected());
                }
                Ok(Some(&reference.session_id))
            }
            ExternalTurnHistoryMode::StructuredBootstrap { .. } => Err(rejected()),
            _ => Ok(None),
        }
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
        let Phase::New(commit) =
            std::mem::replace(&mut *self.phase.lock().unwrap(), Phase::Consumed)
        else {
            return Err(rejected());
        };
        let reply = self.run(req, commit, attempted.clone()).await?;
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
            RemoteContinuityEvidence::Confirmed {
                reference: reference.ok_or_else(rejected)?,
                capability: ExternalResumeCapability::Durable,
            }
        } else {
            RemoteContinuityEvidence::None
        };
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
