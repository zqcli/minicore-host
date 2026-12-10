use super::*;
use tracing::{Instrument, instrument::WithSubscriber};

impl Host {
    pub(crate) fn ensure_retirement_watch(&self) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut s = self.lock_state();
        if matches!(
            s.lifecycle,
            HostLifecycle::Stopping | HostLifecycle::Stopped
        ) {
            return;
        }
        s.retirement_epoch = s
            .retirement_epoch
            .checked_add(1)
            .expect("retirement generation exhausted");
        if s.retirement_watch
            .as_ref()
            .is_some_and(|t| !t.is_finished())
        {
            return;
        }
        let (owner, changed) = (self.self_weak.clone(), Arc::clone(&self.changed));
        s.retirement_watch = Some(
            rt.spawn(
                async move {
                    loop {
                        let notified = changed.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        let Some(host) = owner.upgrade() else {
                            return;
                        };
                        let (agents, epoch) = {
                            let s = host.lock_state();
                            if matches!(
                                s.lifecycle,
                                HostLifecycle::Stopping | HostLifecycle::Stopped
                            ) {
                                return;
                            }
                            (
                                s.agents.values().cloned().collect::<Vec<_>>(),
                                s.retirement_epoch,
                            )
                        };
                        for a in &agents {
                            a.reap_closed_sessions_owned()
                                .instrument(a.diagnostic_context().span())
                                .await;
                        }
                        host.remove_retired_agents_owned();
                        if !agents.iter().any(|a| a.memory_retirement_pending_owned()) {
                            let task = {
                                let mut s = host.lock_state();
                                if s.retirement_epoch != epoch {
                                    continue;
                                }
                                s.retirement_watch.take()
                            };
                            drop(task);
                            return;
                        }
                        drop((agents, host));
                        notified.await;
                    }
                }
                .with_current_subscriber(),
            ),
        );
    }

    pub(super) fn remove_retired_agents_owned(&self) {
        let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
        let retired: Vec<_> = agents
            .into_iter()
            .filter_map(|a| a.retired_mode_owned().map(|m| (a, m)))
            .collect();
        let removed: Vec<_> = {
            let mut s = self.lock_state();
            retired
                .iter()
                .filter_map(|(a, m)| {
                    s.agents
                        .get(&a.id)
                        .is_some_and(|c| Arc::ptr_eq(c, a))
                        .then(|| s.agents.remove(&a.id).map(|a| (a, *m)))
                        .flatten()
                })
                .collect()
        };
        let diags: Vec<_> = removed
            .iter()
            .map(|(a, m)| self.agent_removed_record(&a.id, *m))
            .collect();
        drop((removed, retired));
        crate::diagnostics::emit(diags);
    }
}
