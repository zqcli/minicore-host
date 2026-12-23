use super::*;

// Cold extension startup and session negotiation precede prompt dispatch.
// Allow at least the ACP handshake budget even with sub-second model limits.
const MIN_SETUP: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum Deadline {
    Running(Instant),
    Paused,
    // The latest prompt has replied. Older replies share one fixed deadline.
    Settling(Instant),
}

#[derive(Clone)]
pub(super) struct Clock {
    idle: Option<Duration>,
    deadline: watch::Sender<Deadline>,
}

impl Clock {
    pub(super) fn new(
        model: Duration,
        idle: Option<Duration>,
        approval: watch::Receiver<bool>,
    ) -> (Self, impl Future<Output = ()>) {
        let setup = idle.map_or(model, |limit| model.max(limit).max(MIN_SETUP));
        let (deadline, mut rx) = watch::channel(Deadline::Running(Instant::now() + setup));
        let wait = async move {
            if idle.is_none() {
                return budget(model, approval).await;
            }
            loop {
                let deadline = *rx.borrow_and_update();
                let at = match deadline {
                    Deadline::Running(at) | Deadline::Settling(at) => at,
                    Deadline::Paused => {
                        if rx.changed().await.is_err() {
                            return;
                        }
                        continue;
                    }
                };
                tokio::select! {
                    biased;
                    changed = rx.changed() => if changed.is_err() {return;},
                    _ = tokio::time::sleep_until(at) => return,
                }
            }
        };
        (Self { idle, deadline }, wait)
    }

    fn update(&self, next: impl FnOnce(Duration) -> Deadline) {
        if let Some(idle) = self.idle {
            self.deadline.send_if_modified(|deadline| {
                if matches!(deadline, Deadline::Settling(_)) {
                    return false;
                }
                *deadline = next(idle);
                true
            });
        }
    }

    pub(super) fn progress(&self) {
        if let Some(idle) = self.idle {
            self.deadline.send_if_modified(|deadline| {
                let Deadline::Running(at) = deadline else {
                    return false;
                };
                *at = Instant::now() + idle;
                true
            });
        }
    }

    pub(super) fn settle_older(&self) {
        self.update(|idle| Deadline::Settling(Instant::now() + idle));
    }

    // Only try_complete can hand off to a new wave after all older replies settle.
    pub(super) fn next_wave(&self) {
        if let Some(idle) = self.idle {
            self.deadline
                .send_replace(Deadline::Running(Instant::now() + idle));
        }
    }

    pub(super) fn busy(&self, busy: bool) {
        self.update(|idle| {
            if busy {
                Deadline::Paused
            } else {
                Deadline::Running(Instant::now() + idle)
            }
        });
    }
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

#[tokio::test(start_paused = true)]
async fn older_prompt_replies_get_one_nonrenewable_idle_budget() {
    use tokio::time::advance;
    let (_tx, approval) = watch::channel(false);
    let idle = Duration::from_secs(1);
    let (clock, deadline) = Clock::new(idle, Some(idle), approval);
    tokio::pin!(deadline);
    clock.progress();
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(Duration::from_millis(800)).await;
    clock.settle_older();
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(Duration::from_millis(800)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.progress();
    clock.busy(true);
    clock.busy(false);
    clock.settle_older();
    advance(Duration::from_millis(201)).await;
    assert!(futures_util::poll!(&mut deadline).is_ready());
}

#[tokio::test(start_paused = true)]
async fn next_wave_restores_idle_progress_and_busy_after_settlement() {
    use tokio::time::advance;
    let (_tx, approval) = watch::channel(false);
    let idle = Duration::from_secs(1);
    let (clock, deadline) = Clock::new(idle, Some(idle), approval);
    tokio::pin!(deadline);
    clock.settle_older();
    let fixed = Instant::now() + idle;
    advance(Duration::from_millis(800)).await;
    clock.progress();
    assert!(matches!(*clock.deadline.borrow(), Deadline::Settling(at) if at == fixed));
    clock.next_wave();
    advance(Duration::from_millis(800)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.progress();
    advance(Duration::from_millis(800)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.busy(true);
    advance(idle * 2).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.busy(false);
    advance(Duration::from_millis(999)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(Duration::from_millis(2)).await;
    assert!(futures_util::poll!(&mut deadline).is_ready());
}

#[tokio::test(start_paused = true)]
async fn short_model_budget_does_not_cut_off_setup_or_extend_dispatched_idle() {
    use tokio::time::advance;
    let (_tx, approval) = watch::channel(false);
    let (clock, deadline) = Clock::new(
        Duration::from_millis(500),
        Some(Duration::from_secs(1)),
        approval,
    );
    tokio::pin!(deadline);
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(Duration::from_secs(2)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.progress(); // turn.dispatched
    advance(Duration::from_millis(750)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(Duration::from_millis(251)).await;
    assert!(futures_util::poll!(&mut deadline).is_ready());
}

#[tokio::test(start_paused = true)]
async fn setup_and_idle_are_separate_and_paused_progress_cannot_restart_the_clock() {
    use tokio::time::advance;
    let (_tx, approval) = watch::channel(false);
    let idle = Duration::from_secs(2);
    let (clock, deadline) = Clock::new(Duration::from_secs(10), Some(idle), approval);
    tokio::pin!(deadline);
    advance(Duration::from_secs(9)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.progress();
    advance(Duration::from_millis(1500)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.busy(true);
    clock.progress();
    advance(Duration::from_secs(20)).await;
    assert!(futures_util::poll!(&mut deadline).is_pending());
    clock.busy(false);
    assert!(futures_util::poll!(&mut deadline).is_pending());
    advance(idle + Duration::from_millis(1)).await;
    assert!(futures_util::poll!(&mut deadline).is_ready());
}
