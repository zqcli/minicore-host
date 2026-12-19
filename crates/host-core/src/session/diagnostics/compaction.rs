//! Original compaction identities and returned scalar facts.
use super::*;
use crate::session::compactor::CompactionBinding;

const ATTRS: &[&str] = attrs!(source phase receipt_index config_revision loop_id request_index response_index controller_revision cancellation_requested cancel_operation_id outcome source_position covered_items before_tokens after_tokens duration_ms upstream_status upstream_request_id provider_type provider_code retry_after_ms);
const UTILITY_ATTRS: &[&str] = attrs!(source receipt_index config_revision loop_id request_index response_index utility_request_index completed input_tokens output_tokens reasoning_tokens cache_read_tokens cache_write_tokens provider_total_tokens controller_revision);

pub(in crate::session) enum CompactionEvent<'a> {
    Started,
    Cancelled(Option<&'a OperationId>),
    Committing,
    Finished(Instant),
}
pub(in crate::session) fn compaction_context(
    src: &SessionIdentity,
    b: &CompactionBinding,
) -> Context {
    let mut ctx = diagnostic::session_context(src);
    match b {
        CompactionBinding::Manual { operation_id, .. } => {
            ctx.operation_id = Some(operation_id.clone())
        }
        CompactionBinding::Automatic {
            turn_id, load_id, ..
        } => {
            ctx.turn_id = Some(turn_id.clone());
            ctx.load_id = Some(load_id.clone());
        }
    }
    ctx
}
fn build_data(src: &SessionIdentity, b: &CompactionBinding, a: &CompactionActivity) -> EventData {
    let mut d = set!(EventData::default().context(compaction_context(src, b)); cancellation_requested: a.cancellation_requested);
    match b {
        CompactionBinding::Manual {
            receipt_index,
            config_revision,
            ..
        } => {
            d = set!(d; source: "manual", receipt_index: *receipt_index as u64, config_revision: *config_revision)
        }
        CompactionBinding::Automatic {
            loop_id,
            request_index,
            ..
        } => {
            d = set!(d; source: "automatic", loop_id: loop_id.to_string(), request_index: u64::from(*request_index));
            if let CompactionSource::Automatic { response_index, .. } = &a.source {
                d = d.attribute("response_index", *response_index);
            }
        }
    }
    d = d.attribute(
        "phase",
        match &a.state {
            CompactionState::Preparing {} => "preparing",
            CompactionState::Summarizing {} => "summarizing",
            CompactionState::Merging {} => "merging",
            CompactionState::Committing { .. } | CompactionState::CommittingExternal { .. } => {
                "committing"
            }
            CompactionState::Finished { .. } => "finished",
        },
    );
    let change = match &a.state {
        CompactionState::Committing { change } => Some(change),
        CompactionState::Finished { result } => {
            d = d.attribute(
                "outcome",
                match result {
                    CompactionOutcome::Compacted { .. } => "compacted",
                    CompactionOutcome::ExternalCompacted { .. } => "external_compacted",
                    CompactionOutcome::Unchanged {} => "unchanged",
                    CompactionOutcome::Cancelled {} => "cancelled",
                    CompactionOutcome::Failed { .. } => "failed",
                },
            );
            match result {
                CompactionOutcome::Compacted { change } => Some(change),
                CompactionOutcome::ExternalCompacted { compaction } => {
                    if let Some(tokens) = compaction.context_tokens {
                        d = set!(d; before_tokens: tokens.before_tokens, after_tokens: tokens.after_tokens);
                    }
                    None
                }
                CompactionOutcome::Failed { fault } => {
                    d = attach_fault_metadata(d, fault);
                    None
                }
                _ => None,
            }
        }
        _ => None,
    };
    match change {
        Some(c) => {
            set!(d; source_position: c.source_position, covered_items: c.covered_items, before_tokens: c.before_tokens, after_tokens: c.after_tokens)
        }
        None => d,
    }
}
pub(in crate::session) fn compaction(
    s: &SessionIdentity,
    b: &CompactionBinding,
    a: &CompactionActivity,
    ev: CompactionEvent<'_>,
) -> Record {
    let mut d = build_data(s, b, a);
    let (lvl, name, msg) = match ev {
        CompactionEvent::Started => (
            Level::INFO,
            "session.compaction_started",
            "Session accepted its original compaction work",
        ),
        CompactionEvent::Cancelled(op) => {
            d = attr_if(d, "cancel_operation_id", op.map(OperationId::as_str));
            (
                Level::INFO,
                "session.compaction_cancel_claimed",
                "Session claimed cancellation of its original compaction work",
            )
        }
        CompactionEvent::Committing => (
            Level::INFO,
            "session.compaction_committing",
            "Compaction candidate committed for append",
        ),
        CompactionEvent::Finished(st) => {
            d = attr_if(
                d,
                "duration_ms",
                u64::try_from(st.elapsed().as_millis()).ok(),
            );
            (
                if matches!(
                    a.state,
                    CompactionState::Finished {
                        result: CompactionOutcome::Failed { .. }
                    }
                ) {
                    Level::ERROR
                } else {
                    Level::INFO
                },
                "session.compaction_finished",
                "Session settled the actual compaction outcome",
            )
        }
    };
    Record::new(
        event(lvl, Scope::Session, "session.compaction", name, msg, ATTRS),
        d,
    )
}
pub(in crate::session) fn compaction_utilities(
    s: &SessionIdentity,
    b: &CompactionBinding,
    a: &CompactionActivity,
    loop_id: LoopId,
) -> Vec<Record> {
    let spec = event(
        Level::DEBUG,
        Scope::Session,
        "session.compaction",
        "session.compaction_utility_finished",
        "Compaction utility returned its actual request and usage facts",
        UTILITY_ATTRS,
    );
    a.utility_usage.iter().map(|r| Record::new(spec, attach_usage_attrs(set!(build_data(s, b, a); loop_id: loop_id.to_string(), utility_request_index: u64::from(r.request_index), completed: r.completed), r.usage))).collect()
}
