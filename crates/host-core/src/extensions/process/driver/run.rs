use super::super::transport::Admitted;
use super::*;
use callbacks::Reply;
use tokio::task::JoinSet;

type CallResult = Result<serde_json::Value, CallbackError>;

fn respond(
    transport: &ProcessTransport,
    callback: Admitted,
    result: CallResult,
) -> Result<(), Fault> {
    let (value, failure) = match result {
        Ok(value) => (Some(value), None),
        Err(CallbackError::Sink(_))
            if matches!(
                callback.method.as_str(),
                "turn.execute_host_tool" | "turn.request_approval"
            ) && callback.cancellation().is_cancelled() =>
        {
            (None, None)
        }
        Err(CallbackError::Sink(reason)) => (None, Some(reason)),
        Err(CallbackError::Invalid)
            if callback.id.is_none() && !callback.cancellation().is_cancelled() =>
        {
            return Err(rejected());
        }
        Err(CallbackError::Invalid) => (None, None),
    };
    if let Some(id) = &callback.id {
        transport.reply(id, value).map_err(fault)?;
    }
    if let Some(reason) = failure {
        return Err(reason);
    }
    Ok(())
}

impl ProcessExternalAgentRunner {
    pub(super) fn team_snapshot(&self) -> Option<String> {
        self.ctx.team_snapshot_provider.as_ref().and_then(|f| f())
    }

    pub(super) async fn run(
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
        let resumed = matches!(req.history_mode, ExternalTurnHistoryMode::Resume { .. });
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
        let strict = self.strict;
        let (clock, deadline) =
            idle::Clock::new(self.ctx.model_timeout, self.idle, req.approval_active);
        let write_clock = clock.clone();
        let mut turn = Turn::new(
            self,
            &req.sink,
            attempted.clone(),
            resumed,
            clock,
            req.loop_id,
        );
        let written = Box::new(move || {
            if !strict {
                sink.mark_business_input_dispatched();
                write_clock.progress();
            }
            let _ = started_tx.send(());
        });
        let write_attempt = attempted.clone();
        let on_dispatch: OnDispatch = Box::new(move || {
            let replaced = match on_dispatch {
                Some(commit) => commit()?,
                None => None,
            };
            // A partial write is ambiguous even if no flush acknowledgement arrives.
            if !strict {
                write_attempt.store(true, Ordering::Release);
            }
            Ok(replaced)
        });
        let request = self.transport.driver_request_with_id::<_, TurnReply>(
            reserved,
            frame::START,
            &params,
            (cancel.clone(), grace(strict)),
            Some((route.token.clone(), written)),
            Some(on_dispatch),
        );
        let finished = CancellationToken::new();
        let start = async {
            let result = request.await;
            finished.cancel();
            if let Err(Failure::ReapFailed) = &result {
                req.sink
                    .record_unconfirmed_cleanup(fault(Failure::ReapFailed).ensure_diagnostic_id());
            }
            result
        };
        tokio::pin!(start);
        let overloaded = route.overloaded.clone();
        let token = route.token.clone();
        let stop = CancellationToken::new();
        let process = async {
            // The admission permit stays with the callback through the reply. This
            // bounds the JoinSet even when the peer sends simultaneous tools.
            let mut jobs = JoinSet::<(Admitted, CallResult)>::new();
            let mut settling = false;
            let outcome = async {
                loop {
                    let callback = tokio::select! {
                        biased;
                        _ = stop.cancelled(), if !settling => {
                            route.enter_settle_only();
                            settling = true;
                            continue;
                        }
                        _ = finished.cancelled() => return Err(rejected()),
                        Some(job) = jobs.join_next(), if !jobs.is_empty() => {
                            let (callback, result) = job.map_err(|_| rejected())?;
                            respond(&self.transport, callback, result)?;
                            if jobs.is_empty() {turn.clock.busy(false);}
                            continue;
                        }
                        next = route.rx.recv() => next.ok_or_else(rejected)?,
                    };
                    let result = {
                        let accept =
                            turn.accept(&callback, callback.cancellation(), !jobs.is_empty());
                        tokio::pin!(accept);
                        tokio::select! {
                            biased;
                            _ = stop.cancelled(), if !settling => {
                                route.enter_settle_only();
                                settling = true;
                                accept.await
                            }
                            result = &mut accept => result,
                        }
                    };
                    let value = match result {
                        Ok(Reply::Work(work)) => {
                            turn.clock.busy(true);
                            if strict {
                                jobs.spawn(async move { (callback, work.await) });
                                continue;
                            }
                            tokio::pin!(work);
                            let value = tokio::select! {
                                biased;
                                _ = stop.cancelled() => {
                                    route.enter_settle_only();
                                    settling = true;
                                    work.await
                                }
                                result = &mut work => result,
                            };
                            turn.clock.busy(false);
                            value
                        }
                        Ok(Reply::Ready(value)) => Ok(value),
                        Err(reason) => Err(reason),
                    };
                    if settling && !strict {
                        // Legacy peers expect only the enclosing cancellation, not
                        // a response for the interrupted serial callback.
                        return Err(rejected());
                    }
                    respond(&self.transport, callback, value)?;
                    if turn.completed {
                        return Ok(());
                    }
                }
            }
            .await;
            if outcome.is_ok() {
                // A successful terminal claim has already cancelled the Turn.
                // Do not yield between its ACK and the final RPC handshake.
                drop(route);
                return outcome;
            }
            route.enter_settle_only();
            drop(route);
            // A failed route must still join all previously admitted work.
            while let Some(job) = jobs.join_next().await {
                if let Ok((callback, result)) = job {
                    let _ = respond(&self.transport, callback, result);
                }
            }
            outcome
        };
        let result = {
            tokio::pin!(process);
            tokio::pin!(deadline);
            let mut started = false;
            let mut steer_pending = false;
            loop {
                let reason = tokio::select! {
                    biased;
                    _ = req.cancellation.cancelled() => rejected(),
                    _ = overloaded.cancelled() => error(Failure::Protocol),
                    _ = &mut deadline => match self.idle {
                        Some(idle) if attempted.load(Ordering::Acquire) => Fault::new(
                            FaultKind::TurnModelRequestFailed,
                            format!("[ext:{}] idle timeout after {}ms",self.ctx.key.driver_id,idle.as_millis()),
                        ),
                        _ => error(Failure::Timeout),
                    },
                    result = &mut start => {
                        stop.cancel();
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
                stop.cancel();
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
