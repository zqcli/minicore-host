use super::super::fault::sanitize_reason;
use super::*;
use minicore_host_protocol::CompactionContextTokens;

fn failure_reason(reason: Option<String>) -> String {
    reason
        .as_deref()
        .map(sanitize_reason)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "external compaction failed".into())
}

#[derive(Deserialize)]
struct CompactReply {
    outcome: String,
    reason: Option<String>,
    #[serde(default, deserialize_with = "present")]
    compaction: Option<ExternalCompaction>,
    usage: Option<Usage>,
    context: Option<ContextUsage>,
}

impl ProcessExternalAgentDriver {
    pub(crate) fn compact_session_with_commit(
        &self,
        req: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider: String,
        provider_model: String,
        on_dispatch: Option<OnDispatch>,
        runtime: ExternalDriverRuntimeInspect,
    ) -> BoxFuture<'_, Result<ExternalAgentCompactionResult, Fault>> {
        Box::pin(async move {
            let error = |failure| compaction_fault(self.id.as_str(), failure);
            if !self.caps.compaction {
                return Err(Fault::new(
                    FaultKind::SessionCompactionFailed,
                    "process driver does not support compaction",
                ));
            }
            if req.recovery_scope != runtime.recovery_scope {
                return Err(Fault::new(
                    FaultKind::SessionConfigConflict,
                    "external recovery identity changed",
                ));
            }
            let before_tokens = req
                .context
                .as_ref()
                .filter(|c| {
                    c.model == req.config.model
                        && c.external_session_id == req.external_session.session_id
                })
                .map(|c| c.used_tokens);
            let model_timeout = Duration::from_millis(req.config.execution.model_timeout_ms);
            let mut route = self
                .transport
                .register_compact_route(ProcessTransport::turn_token()?)?;
            let params = json!({
                "reasoning":req.config.reasoning,"model_timeout_ms":req.config.execution.model_timeout_ms,
                "expected_recovery_scope":req.recovery_scope,"callback_token":route.token,
                "excluded_env_vars":req.environment_exclusions.names(),"before_tokens":before_tokens,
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
                (cancel.clone(), grace(self.caps.strict_recovery)),
                Some((route.token.clone(), Box::new(|| {}))),
                on_dispatch,
            );
            tokio::pin!(request);
            let deadline = sleep(model_timeout);
            tokio::pin!(deadline);
            let terminal = loop {
                tokio::select! {
                    biased;
                    result = &mut request => break Ok(result),
                    _ = &mut deadline, if !cancel.is_cancelled() => break Err(Failure::Timeout),
                    _ = route.overloaded.cancelled() => break Err(Failure::Protocol),
                    Some(callback) = route.rx.recv() => {
                        let Some(id) = &callback.id else {break Err(Failure::Protocol)};
                        let value = (!cancel.is_cancelled() && !callback.cancellation().is_cancelled()).then(||json!({"excluded_env_vars":req.environment_exclusions.names()}));
                        if let Err(reason) = self.transport.reply(id,value) {break Err(reason);}
                    }
                }
            };
            drop(route);
            let timed_out = matches!(terminal, Err(Failure::Timeout));
            let reply = match terminal {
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
                Err(reason) => {
                    cancel.cancel();
                    // A late confirmed checkpoint or token charge is still real.
                    match request.await {
                        Ok(reply) => reply,
                        Err(Failure::ReapFailed) => return Err(reap_failed()),
                        Err(_) => return Err(error(reason)),
                    }
                }
            };
            let outcome = match (reply.outcome.as_str(), reply.compaction) {
                ("compacted", Some(mut compaction)) if compaction.validate().is_ok() => {
                    if compaction.context_tokens.is_none()
                        && let (Some(before_tokens), Some(context)) =
                            (before_tokens, reply.context.as_ref())
                    {
                        compaction.context_tokens = Some(CompactionContextTokens {
                            before_tokens,
                            after_tokens: context.used_tokens,
                        });
                    }
                    CompactionOutcome::ExternalCompacted { compaction }
                }
                ("unchanged", None) => CompactionOutcome::Unchanged {},
                ("cancelled", None) if timed_out => CompactionOutcome::Failed {
                    fault: error(Failure::Timeout),
                },
                ("cancelled", None) => CompactionOutcome::Cancelled {},
                ("failed", None) => CompactionOutcome::Failed {
                    fault: Fault::new(
                        FaultKind::SessionCompactionFailed,
                        format!("[ext:{}] {}", self.id, failure_reason(reply.reason)),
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
                usage_source: Some(source(provider, runtime.profile_name)),
            })
        })
    }
}
