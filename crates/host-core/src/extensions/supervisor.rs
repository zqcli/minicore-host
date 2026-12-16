//! One root admission per Turn. Clones share its lifetime, including during drain.
use super::{ExtensionInstance, ExtensionInstanceId};
use futures_util::FutureExt;
use minicore_host_protocol::{Fault, FaultKind};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct GenerationId(pub u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GenerationState {
    Preparing,
    Active,
    Aborted,
    Draining,
    Reaping,
    Closed,
    Failed,
}

pub struct GenerationAdmission {
    id: GenerationId,
    status: Mutex<(GenerationState, usize)>,
    drained: Notify,
    cancel: CancellationToken,
}

impl GenerationAdmission {
    pub fn id(&self) -> GenerationId {
        self.id
    }
    pub fn state(&self) -> GenerationState {
        self.status.lock().unwrap().0
    }
    pub fn acquire(self: &Arc<Self>) -> Result<GenerationLease, Fault> {
        let mut status = self.status.lock().unwrap();
        if status.0 != GenerationState::Active {
            return Err(unavailable());
        }
        status.1 += 1;
        Ok(GenerationLease(Arc::new(RootLease(self.clone()))))
    }
    fn stop(&self) {
        let mut status = self.status.lock().unwrap();
        status.0 = match status.0 {
            GenerationState::Active => GenerationState::Draining,
            GenerationState::Preparing => GenerationState::Aborted,
            other => other,
        };
    }
    async fn drain(&self) {
        loop {
            let notified = self.drained.notified();
            if self.status.lock().unwrap().1 == 0 {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Clone)]
pub struct GenerationLease(Arc<RootLease>);
struct RootLease(Arc<GenerationAdmission>);
impl GenerationLease {
    pub fn cancellation(&self) -> CancellationToken {
        self.0.0.cancel.child_token()
    }
    pub fn id(&self) -> GenerationId {
        self.0.0.id
    }
}
impl Drop for RootLease {
    fn drop(&mut self) {
        let mut status = self.0.status.lock().unwrap();
        status.1 -= 1;
        if status.1 == 0 {
            self.0.drained.notify_waiters();
        }
    }
}

struct GenerationSlot {
    admission: Arc<GenerationAdmission>,
    resources: Option<Weak<dyn crate::ResourceResolver>>,
    reaper_started: bool,
}
struct InstanceSlot {
    instance: Arc<dyn ExtensionInstance>,
    settings_key: Option<String>,
    used_by_generations: BTreeSet<GenerationId>,
}
#[derive(Default)]
struct State {
    generations: BTreeMap<GenerationId, GenerationSlot>,
    instances: BTreeMap<ExtensionInstanceId, InstanceSlot>,
    closed: BTreeMap<ExtensionInstanceId, Weak<dyn ExtensionInstance>>,
    stopping: bool,
    forced: bool,
    signalling: bool,
    fault: Option<Fault>,
}

#[derive(Default)]
pub struct ExtensionRuntimeSupervisor {
    state: Mutex<State>,
    changed: Notify,
}
fn unavailable() -> Fault {
    Fault::new(
        FaultKind::HostLifecycleUnavailable,
        "extension generation no longer admits work",
    )
}
fn panicked() -> Fault {
    Fault::new(
        FaultKind::HostInternalUnexpected,
        "extension shutdown panicked",
    )
}

impl ExtensionRuntimeSupervisor {
    /// Instance IDs name physical instances. Changed settings require a fresh instance.
    pub fn prepare(
        &self,
        id: GenerationId,
        instances: &[(Arc<dyn ExtensionInstance>, Option<String>)],
    ) -> Result<Arc<GenerationAdmission>, Fault> {
        self.reserve(id, instances, None)
    }

    // Host reloads accepted before force still own save/publication, but
    // inherit cancellation and never open root admission.
    pub(crate) fn reserve(
        &self,
        id: GenerationId,
        instances: &[(Arc<dyn ExtensionInstance>, Option<String>)],
        resources: Option<Weak<dyn crate::ResourceResolver>>,
    ) -> Result<Arc<GenerationAdmission>, Fault> {
        let mut unique = BTreeMap::new();
        for (instance, key) in instances {
            if unique
                .insert(instance.instance_id(), (instance, key))
                .is_some()
            {
                return Err(crate::configuration::invalid(
                    "duplicate extension instance",
                ));
            }
        }
        let mut state = self.state.lock().unwrap();
        if (state.stopping && resources.is_none()) || state.generations.contains_key(&id) {
            return Err(unavailable());
        }
        let forced = state.forced;
        let mut notify = Vec::new();
        state.closed.retain(|_, weak| weak.strong_count() != 0);
        for (&instance_id, &(instance, key)) in &unique {
            if state.closed.contains_key(&instance_id)
                || state.instances.get(&instance_id).is_some_and(|slot| {
                    slot.used_by_generations.is_empty()
                        || !Arc::ptr_eq(&slot.instance, instance)
                        || &slot.settings_key != key
                })
            {
                return Err(crate::configuration::invalid(
                    "incompatible or retired extension instance",
                ));
            }
        }
        for (instance_id, (instance, key)) in unique {
            if forced && !state.instances.contains_key(&instance_id) {
                notify.push(instance.clone());
            }
            state
                .instances
                .entry(instance_id)
                .or_insert_with(|| InstanceSlot {
                    instance: instance.clone(),
                    settings_key: key.clone(),
                    used_by_generations: BTreeSet::new(),
                })
                .used_by_generations
                .insert(id);
        }
        let admission = Arc::new(GenerationAdmission {
            id,
            status: Mutex::new((GenerationState::Preparing, 0)),
            drained: Notify::new(),
            cancel: CancellationToken::new(),
        });
        state.generations.insert(
            id,
            GenerationSlot {
                admission: admission.clone(),
                resources: resources.clone(),
                reaper_started: false,
            },
        );
        drop(state);
        if forced {
            admission.cancel.cancel();
            self.signal(notify, resources.and_then(|r| r.upgrade()).into_iter());
        }
        Ok(admission)
    }

    pub fn activate(&self, generation: &GenerationAdmission) -> Result<(), Fault> {
        let state = self.state.lock().unwrap();
        let slot = state
            .generations
            .get(&generation.id)
            .ok_or_else(unavailable)?;
        if !std::ptr::eq(slot.admission.as_ref(), generation) || slot.reaper_started {
            return Err(unavailable());
        }
        let mut status = generation.status.lock().unwrap();
        if state.stopping && slot.resources.is_some() {
            status.0 = GenerationState::Draining;
            return Ok(());
        }
        if status.0 != GenerationState::Preparing {
            return Err(unavailable());
        }
        status.0 = GenerationState::Active;
        Ok(())
    }

    /// Start one owned reaper; no waiter owns the cleanup future.
    pub fn retire(self: &Arc<Self>, id: GenerationId) {
        let admission = {
            let mut state = self.state.lock().unwrap();
            let Some(slot) = state.generations.get_mut(&id) else {
                return;
            };
            if slot.reaper_started {
                return;
            }
            slot.admission.stop();
            slot.reaper_started = true;
            slot.admission.clone()
        };
        let owner = self.clone();
        tokio::spawn(async move { owner.reap(admission).await });
    }

    async fn reap(&self, admission: Arc<GenerationAdmission>) {
        admission.drain().await;
        admission.status.lock().unwrap().0 = GenerationState::Reaping;
        let closing = {
            let mut state = self.state.lock().unwrap();
            state
                .instances
                .iter_mut()
                .filter_map(|(&key, slot)| {
                    (slot.used_by_generations.remove(&admission.id)
                        && slot.used_by_generations.is_empty())
                    .then(|| (key, slot.instance.clone()))
                })
                .collect::<Vec<_>>()
        };
        let mut failed = false;
        for (id, instance) in closing {
            let result = AssertUnwindSafe(async { instance.shutdown().await })
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(panicked()));
            let mut state = self.state.lock().unwrap();
            if let Err(fault) = result {
                failed = true;
                state.fault.get_or_insert(fault);
            } else {
                state.instances.remove(&id);
                state.closed.insert(id, Arc::downgrade(&instance));
            }
        }
        let mut state = self.state.lock().unwrap();
        admission.status.lock().unwrap().0 = if failed {
            GenerationState::Failed
        } else {
            GenerationState::Closed
        };
        state.generations.remove(&admission.id);
        self.changed.notify_waiters();
    }

    pub fn begin_graceful_shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.stopping = true;
        for slot in state.generations.values() {
            slot.admission.stop();
        }
    }

    pub fn begin_force_shutdown(&self) {
        let (tokens, instances, resources) = {
            let mut state = self.state.lock().unwrap();
            if state.forced {
                return;
            }
            state.stopping = true;
            state.forced = true;
            state.signalling = true;
            let tokens = state
                .generations
                .values()
                .map(|slot| {
                    slot.admission.stop();
                    slot.admission.cancel.clone()
                })
                .collect::<Vec<_>>();
            let resources = state
                .generations
                .values()
                .filter_map(|slot| slot.resources.as_ref()?.upgrade())
                .collect::<Vec<_>>();
            (
                tokens,
                state
                    .instances
                    .values()
                    .map(|slot| slot.instance.clone())
                    .collect::<Vec<_>>(),
                resources,
            )
        };
        for token in tokens {
            token.cancel();
        }
        self.signal(instances, resources.into_iter());
        self.state.lock().unwrap().signalling = false;
        self.changed.notify_waiters();
    }

    fn signal(
        &self,
        instances: Vec<Arc<dyn ExtensionInstance>>,
        resources: impl Iterator<Item = Arc<dyn crate::ResourceResolver>>,
    ) {
        for resolver in resources {
            if catch_unwind(AssertUnwindSafe(|| resolver.begin_force_shutdown())).is_err() {
                self.state
                    .lock()
                    .unwrap()
                    .fault
                    .get_or_insert_with(panicked);
            }
        }
        for instance in instances {
            if catch_unwind(AssertUnwindSafe(|| instance.begin_force_shutdown())).is_err() {
                self.state
                    .lock()
                    .unwrap()
                    .fault
                    .get_or_insert_with(panicked);
            }
        }
    }

    pub async fn shutdown(self: &Arc<Self>) -> Result<(), Fault> {
        self.begin_graceful_shutdown();
        let ids = self
            .state
            .lock()
            .unwrap()
            .generations
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for id in ids {
            self.retire(id);
        }
        loop {
            let changed = self.changed.notified();
            {
                let state = self.state.lock().unwrap();
                if state.generations.is_empty() && !state.signalling {
                    return state.fault.clone().map_or(Ok(()), Err);
                }
            }
            changed.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extensions::ExtensionHealth;
    use futures_util::future::BoxFuture;
    use minicore_host_protocol::{ExtensionHealthState, ExtensionId, ExtensionKind};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    struct Probe {
        id: ExtensionId,
        stops: AtomicUsize,
        abort: CancellationToken,
        fault: Option<Fault>,
    }
    impl Probe {
        fn new(fault: Option<Fault>) -> Arc<Self> {
            Arc::new(Self {
                id: "probe".parse().unwrap(),
                stops: AtomicUsize::new(0),
                abort: CancellationToken::new(),
                fault,
            })
        }
    }
    impl ExtensionInstance for Probe {
        fn instance_id(&self) -> ExtensionInstanceId {
            ExtensionInstanceId(1)
        }
        fn extension_id(&self) -> &ExtensionId {
            &self.id
        }
        fn kind(&self) -> ExtensionKind {
            ExtensionKind::Builtin
        }
        fn health(&self) -> ExtensionHealth {
            ExtensionHealth {
                state: ExtensionHealthState::Ready,
                detail: None,
            }
        }
        fn begin_force_shutdown(&self) {
            self.abort.cancel();
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>> {
            Box::pin(async move {
                self.stops.fetch_add(1, Ordering::SeqCst);
                self.fault.clone().map_or(Ok(()), Err)
            })
        }
    }
    fn activate(
        supervisor: &ExtensionRuntimeSupervisor,
        id: u64,
        probe: &Arc<Probe>,
    ) -> Arc<GenerationAdmission> {
        let admission = supervisor
            .prepare(GenerationId(id), &[(probe.clone(), None)])
            .unwrap();
        assert!(admission.acquire().is_err());
        supervisor.activate(&admission).unwrap();
        admission
    }

    #[tokio::test]
    async fn shared_instance_closes_once_after_last_lease() {
        let supervisor = Arc::new(ExtensionRuntimeSupervisor::default());
        let probe = Probe::new(None);
        let first = activate(&supervisor, 1, &probe);
        let root = first.acquire().unwrap();
        assert!(
            supervisor
                .prepare(GenerationId(2), &[(probe.clone(), Some("changed".into()))])
                .is_err()
        );
        let second = activate(&supervisor, 2, &probe);
        supervisor.retire(first.id());
        assert!(first.acquire().is_err());
        let child = root.clone();
        drop(root);
        supervisor.begin_graceful_shutdown();
        assert!(!child.cancellation().is_cancelled());
        assert!(second.acquire().is_err());
        supervisor.retire(second.id());
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let changed = supervisor.changed.notified();
                if second.state() == GenerationState::Closed {
                    break;
                }
                changed.await;
            }
        })
        .await
        .unwrap();
        assert_eq!(probe.stops.load(Ordering::SeqCst), 0);
        drop(child);
        supervisor.shutdown().await.unwrap();
        supervisor.shutdown().await.unwrap();
        assert_eq!(first.state(), GenerationState::Closed);
        assert_eq!(probe.stops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn force_cancels_business_and_instance_before_awaiting_lease() {
        let supervisor = Arc::new(ExtensionRuntimeSupervisor::default());
        let probe = Probe::new(None);
        let generation = activate(&supervisor, 1, &probe);
        let lease = generation.acquire().unwrap();
        let abort = probe.abort.clone();
        let work = tokio::spawn(async move {
            lease.cancellation().cancelled().await;
            abort.cancelled().await;
            drop(lease);
        });
        let shutdown = supervisor.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        supervisor.begin_force_shutdown();
        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .unwrap()
            .unwrap();
        work.await.unwrap();
        assert_eq!(probe.stops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn host_force_cancels_before_reap_and_keeps_failure_visible() {
        use minicore_host_protocol::{
            HostLifecycle, HostShutdownRequest, HostShutdownStrategy, OperationId,
        };
        let probe = Probe::new(Some(Fault::new(
            FaultKind::HostInternalUnexpected,
            "probe failed",
        )));
        let candidate = crate::runtime_resources::HostResourceBuilder::builtins()
            .unwrap()
            .prepare(crate::HostConfig::default())
            .await
            .unwrap()
            .with_extension_instance(probe.clone(), None);
        let host = crate::Host::memory_configured(candidate).unwrap();
        let (_, lease) = host.configuration.acquire_generation().unwrap();
        let control = host.process_control();
        control
            .shutdown(HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            })
            .unwrap();
        assert!(lease.cancellation().is_cancelled());
        assert!(probe.abort.is_cancelled());
        assert_eq!(probe.stops.load(Ordering::SeqCst), 0);
        drop(lease);
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut state = control.snapshot().unwrap();
            while state.shutdown_fault.is_none() {
                assert_eq!(state.lifecycle, HostLifecycle::Stopping);
                state = control.changed(&state).await.unwrap();
            }
            assert_eq!(state.lifecycle, HostLifecycle::Stopping);
            assert_eq!(
                state.shutdown_fault.unwrap().kind(),
                Some(FaultKind::HostInternalUnexpected)
            );
        })
        .await
        .unwrap();
        assert_eq!(probe.stops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn failed_reap_preserves_fault_and_never_retries() {
        let supervisor = Arc::new(ExtensionRuntimeSupervisor::default());
        let fault = Fault::new(FaultKind::HostInternalUnexpected, "probe shutdown failed");
        let probe = Probe::new(Some(fault.clone()));
        let generation = activate(&supervisor, 1, &probe);
        assert_eq!(supervisor.shutdown().await, Err(fault.clone()));
        assert_eq!(generation.state(), GenerationState::Failed);
        assert_eq!(supervisor.shutdown().await, Err(fault));
        assert_eq!(probe.stops.load(Ordering::SeqCst), 1);
    }
}
