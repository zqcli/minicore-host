use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use minicore_host_protocol::{Fault, FaultKind};
use std::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

type Cleanup = JoinHandle<Result<(), Fault>>;
type Drain = Shared<BoxFuture<'static, Result<(), Vec<Fault>>>>;

#[derive(Default)]
struct State {
    stopped: bool,
    tasks: Vec<Cleanup>,
    drain: Option<Drain>,
}

/// Admission stops before cleanup registration closes. Draining cancels only
/// business I/O; cleanup handles are always joined, even after a peer fails.
#[derive(Default)]
pub struct ShutdownTracker {
    io: CancellationToken,
    state: Mutex<State>,
}

impl ShutdownTracker {
    pub fn business_token(&self) -> Option<CancellationToken> {
        let state = self.state.lock().expect("shutdown tracker poisoned");
        (!state.stopped).then(|| self.io.child_token())
    }

    pub fn stop_new_business(&self) {
        self.state
            .lock()
            .expect("shutdown tracker poisoned")
            .stopped = true;
    }

    /// After the drain fence the caller retains ownership and must join the task.
    pub fn register_cleanup(&self, handle: Cleanup) -> Result<(), Cleanup> {
        let mut state = self.state.lock().expect("shutdown tracker poisoned");
        if state.drain.is_some() {
            return Err(handle);
        }
        state.tasks.push(handle);
        Ok(())
    }

    pub async fn cancel_and_drain(&self) -> Result<(), Vec<Fault>> {
        let drain = {
            let mut state = self.state.lock().expect("shutdown tracker poisoned");
            state.stopped = true;
            // Keep one shared join so losing a waiter cannot detach the tasks
            // or make the next waiter observe an empty, successful drain.
            if state.drain.is_none() {
                let tasks = std::mem::take(&mut state.tasks);
                state.drain = Some(join_all(tasks).boxed().shared());
            }
            state.drain.as_ref().expect("initialized").clone()
        };
        self.io.cancel();
        drain.await
    }
}

async fn join_all(tasks: Vec<Cleanup>) -> Result<(), Vec<Fault>> {
    let mut faults = Vec::new();
    for task in tasks {
        let fault = match task.await {
            Ok(Ok(())) => continue,
            Ok(Err(fault)) => fault,
            Err(_) => Fault::new(
                FaultKind::HostInternalUnexpected,
                "extension cleanup did not finish normally",
            ),
        };
        faults.push(fault.ensure_diagnostic_id());
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cleanup_stays_open_until_drain_and_waits_for_io_cancellation() {
        let tracker = ShutdownTracker::default();
        let token = tracker.business_token().unwrap();
        tracker.stop_new_business();
        assert!(tracker.business_token().is_none());
        assert!(!token.is_cancelled());
        tracker
            .register_cleanup(tokio::spawn(async move {
                token.cancelled().await;
                Ok(())
            }))
            .unwrap();
        tracker.cancel_and_drain().await.unwrap();
        let late = tracker
            .register_cleanup(tokio::spawn(async { Ok(()) }))
            .unwrap_err();
        late.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn concurrent_waiters_see_all_cleanup_failures() {
        let tracker = ShutdownTracker::default();
        tracker
            .register_cleanup(tokio::spawn(async {
                Err(Fault::new(
                    FaultKind::HostInternalUnexpected,
                    "cleanup failed",
                ))
            }))
            .unwrap();
        tracker
            .register_cleanup(tokio::spawn(async { panic!("cleanup panicked") }))
            .unwrap();
        let (a, b) = tokio::join!(tracker.cancel_and_drain(), tracker.cancel_and_drain());
        assert_eq!(a, b);
        let faults = a.unwrap_err();
        assert_eq!(faults.len(), 2);
        assert!(faults.iter().all(|f| f.diagnostic_id().is_some()));
    }
}
