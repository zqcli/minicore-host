use super::*;
use crate::ActivityEvent;
pub use minicore_host_runtime::ToolDecisionSource;
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionCreateReason {
    Created,
    Forked,
}

/// Internal only. No hook-specific event is serialized to subscribers.
pub enum ObserveEvent {
    SessionCreated {
        source: SessionIdentity,
        reason: SessionCreateReason,
        mode: StorageMode,
        agent_source: AgentSource,
        recorded_at: Timestamp,
    },
    ToolcallDecided {
        source: ToolCallIdentity,
        decision_source: ToolDecisionSource,
        decision: ToolcallGateDecision,
    },
    ToolFinished {
        source: ToolCallIdentity,
        data: Box<crate::ToolFinishedData>,
    },
    TurnFinished {
        source: TurnIdentity,
        data: Box<crate::TurnStateData>,
    },
    SessionClosed {
        source: SessionIdentity,
        data: Box<crate::SessionStateData>,
    },
}

pub struct ObserveHookContext {
    pub point: HookPoint,
    pub event: Arc<ObserveEvent>,
}

pub trait ObserveHook: Send + Sync + 'static {
    fn meta(&self) -> HookMeta<'_>;
    fn points(&self) -> &'static [HookPoint];
    fn scope(&self) -> HookScope {
        HookScope::All
    }
    fn on_event<'a>(&'a self, ctx: &'a ObserveHookContext) -> HookFuture<'a, ()>;
}

struct Sink {
    id: (String, String),
    dropped: Arc<AtomicU64>,
    points: &'static [HookPoint],
    scope: HookScope,
    tx: mpsc::Sender<ObserveHookContext>,
}

pub(crate) struct ObserveDispatcher {
    _stop: tokio_util::sync::DropGuard,
    sinks: Vec<Sink>,
}

impl HookRegistry {
    pub(crate) fn dispatcher(&self) -> Result<Option<Arc<ObserveDispatcher>>, Fault> {
        if self.observers.is_empty() {
            return Ok(None);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "observation hooks require a Tokio runtime",
            )
        })?;
        let mut sinks = Vec::new();
        let stop = CancellationToken::new();
        for hook in &self.observers {
            let (tx, mut rx) = mpsc::channel(self.capacity);
            let meta = hook.meta();
            let id = (meta.extension_id.into(), meta.hook_id.into());
            sinks.push(Sink {
                dropped: self.dropped[&id].clone(),
                id,
                points: hook.points(),
                scope: hook.scope(),
                tx,
            });
            let hook = hook.clone();
            let stop = stop.clone();
            runtime.spawn(async move {
                while let Some(ctx) = rx.recv().await {
                    if stop.is_cancelled() { break; }
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        result = AssertUnwindSafe(async { hook.on_event(&ctx).await }).catch_unwind() => {
                            if result.is_err() { tracing::warn!(hook = hook.meta().hook_id, "observer panicked"); }
                        }
                    }
                }
            });
        }
        Ok(Some(Arc::new(ObserveDispatcher {
            _stop: stop.drop_guard(),
            sinks,
        })))
    }
}

impl ObserveDispatcher {
    pub(crate) fn activity(&self, activity: &ActivityEvent) {
        self.publish(match activity {
            ActivityEvent::ToolFinished { source, data } => ObserveEvent::ToolFinished {
                source: source.clone(),
                data: data.clone(),
            },
            ActivityEvent::TurnFinished { source, data } => ObserveEvent::TurnFinished {
                source: source.clone(),
                data: data.clone(),
            },
            ActivityEvent::SessionClosed { source, data } => ObserveEvent::SessionClosed {
                source: source.clone(),
                data: data.clone(),
            },
            _ => return,
        });
    }
    pub(crate) fn publish(&self, event: ObserveEvent) {
        let event = Arc::new(event);
        let (point, session) = match event.as_ref() {
            ObserveEvent::SessionCreated { source, .. } => (HookPoint::SessionCreated, source),
            ObserveEvent::ToolcallDecided { source, .. } => {
                (HookPoint::ToolcallDecided, &source.turn.session)
            }
            ObserveEvent::ToolFinished { source, .. } => {
                (HookPoint::ToolcallFinished, &source.turn.session)
            }
            ObserveEvent::TurnFinished { source, .. } => (HookPoint::TurnFinished, &source.session),
            ObserveEvent::SessionClosed { source, .. } => (HookPoint::SessionClosed, source),
        };
        for sink in &self.sinks {
            if sink.points.contains(&point)
                && sink.scope.matches(&session.agent_id, &session.session_id)
                && let Err(error) = sink.tx.try_send(ObserveHookContext {
                    point,
                    event: event.clone(),
                })
            {
                let dropped = sink.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(extension = sink.id.0, hook = sink.id.1, dropped, %error, "observation dropped");
            }
        }
    }
}
