use minicore_host_runtime::{
    HistoryItem, LoopId,
    history::{AssistantHistory, ToolResultHistory},
    model::{AssistantPart, ModelMessage, ToolCall},
    prompt::{
        DefaultPromptProvider, PreparedPrompt, PromptError, PromptHistory, PromptProvider,
        PromptRequest,
    },
};
use std::collections::{BTreeMap, BTreeSet};

/// A physical row need not have a canonical runtime index (partial output).
pub(crate) enum ExchangeRow<'a> {
    Assistant(&'a AssistantHistory),
    Result(&'a ToolResultHistory),
    Other(LoopId),
    Partial(LoopId),
    Summary,
}
impl<'a> From<&'a HistoryItem> for ExchangeRow<'a> {
    fn from(item: &'a HistoryItem) -> Self {
        match item {
            HistoryItem::Assistant(a) => Self::Assistant(a),
            HistoryItem::ToolResult(r) => Self::Result(r),
            HistoryItem::User(u) => Self::Other(u.loop_id),
            HistoryItem::Summary(_) => Self::Summary,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Exchange {
    ContiguousNative,
    SettledCrossWave,
    Unsettled,
}

#[derive(Default)]
pub(crate) struct Exchanges {
    // Canonical assistant position and content part index, never provider ID alone.
    calls: BTreeMap<(usize, usize), Exchange>,
    historical_results: BTreeSet<usize>,
}

#[derive(Default)]
struct Wave {
    calls: Vec<(usize, Option<usize>)>,
    settled: usize,
    interrupted: bool,
}

/// Match first, then classify entire waves. A delayed result between two
/// siblings invalidates both native associations, even the earlier sibling's.
fn match_waves<'a>(
    rows: impl IntoIterator<Item = (usize, ExchangeRow<'a>)>,
    current: Option<LoopId>,
) -> Result<BTreeMap<usize, Wave>, PromptError> {
    let mut pending = BTreeMap::new();
    let mut waves = BTreeMap::<usize, Wave>::new();
    let mut previous = None;
    let mut canonical = 0;
    let mut adjacent = None;
    for (segment, row) in rows {
        let id = match &row {
            ExchangeRow::Assistant(a) => Some(a.loop_id),
            ExchangeRow::Result(r) => Some(r.loop_id),
            ExchangeRow::Other(id) | ExchangeRow::Partial(id) => Some(*id),
            ExchangeRow::Summary => None,
        };
        if previous != Some((segment, id)) {
            pending.clear();
            adjacent = None;
            previous = Some((segment, id));
        }
        let position = canonical;
        canonical += usize::from(!matches!(row, ExchangeRow::Partial(_)));
        if current.is_some() && current == id {
            continue;
        }
        match row {
            ExchangeRow::Assistant(a) => {
                adjacent = Some(position);
                let mut ids = BTreeSet::new();
                for (part, value) in a.content.iter().enumerate() {
                    let Some(call) = value.as_tool_call() else {
                        continue;
                    };
                    let key = (a.request_index, call.tool_call_id(), call.name());
                    let wave = waves.entry(position).or_default();
                    if !ids.insert(call.tool_call_id())
                        || pending.insert(key, (position, wave.calls.len())).is_some()
                    {
                        return Err(PromptError::InvalidHistory);
                    }
                    wave.calls.push((part, None));
                }
            }
            ExchangeRow::Result(r) => {
                let key = (r.request_index, &r.call_id, &r.tool_name);
                let Some((owner, index)) = pending.remove(&key) else {
                    return Err(PromptError::InvalidHistory);
                };
                let wave = waves.get_mut(&owner).ok_or(PromptError::InvalidHistory)?;
                wave.calls[index].1 = Some(position);
                wave.settled += 1;
                if adjacent != Some(owner) || position != owner + wave.settled {
                    wave.interrupted = true;
                    adjacent = None;
                }
            }
            _ => adjacent = None,
        }
    }
    Ok(waves)
}

/// Inclusive last matched result per assistant, in canonical history order.
pub(crate) fn wave_ends(
    items: &[HistoryItem],
) -> Result<impl Iterator<Item = (usize, usize)>, PromptError> {
    let waves = match_waves(items.iter().map(|item| (0, item.into())), None)?;
    Ok(waves.into_iter().filter_map(|(owner, wave)| {
        wave.calls
            .into_iter()
            .filter_map(|(_, result)| result)
            .max()
            .map(|end| (owner, end))
    }))
}

pub(crate) fn classify<'a>(
    rows: impl IntoIterator<Item = (usize, ExchangeRow<'a>)>,
    current: Option<LoopId>,
) -> Result<Exchanges, PromptError> {
    let mut exchanges = Exchanges::default();
    for (owner, wave) in match_waves(rows, current)? {
        for (part, result) in wave.calls {
            let relation = match result {
                None => Exchange::Unsettled,
                Some(position) if wave.interrupted => {
                    exchanges.historical_results.insert(position);
                    Exchange::SettledCrossWave
                }
                Some(_) => Exchange::ContiguousNative,
            };
            exchanges.calls.insert((owner, part), relation);
        }
    }
    Ok(exchanges)
}

/// Rewrite historical tool exchanges for standalone Runtime callers. Session
/// messages already reflect the effective route, exchanges and replay domain.
pub async fn prepare_prompt_history(
    request: PromptRequest<'_>,
) -> Result<PreparedPrompt, PromptError> {
    let PromptHistory::Runtime(history) = request.history else {
        return DefaultPromptProvider::new(None).prepare(request).await;
    };
    let current = request.loop_id;
    let mut prompt = DefaultPromptProvider::new(None).prepare(request).await?;
    let exchanges = classify(history.iter().map(|item| (0, item.into())), Some(current))?;
    rewrite_history(&mut prompt.messages, history, current, &exchanges, |_| true)?;
    Ok(prompt)
}

#[cfg(test)]
thread_local! {
    pub(crate) static HISTORY_REWRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn rewrite_history(
    messages: &mut [ModelMessage],
    history: minicore_host_runtime::HistoryView<'_>,
    current: LoopId,
    exchanges: &Exchanges,
    replay_allowed: impl Fn(usize) -> bool,
) -> Result<(), PromptError> {
    #[cfg(test)]
    HISTORY_REWRITES.set(HISTORY_REWRITES.get() + 1);
    for (position, (item, message)) in history.iter().zip(messages).enumerate() {
        match item {
            HistoryItem::ToolResult(r)
                if r.loop_id != current && exchanges.historical_results.contains(&position) =>
            {
                let data = serde_json::to_string(r).map_err(|_| PromptError::InvalidHistory)?;
                *message = ModelMessage::user(format!(
                    "<historical-tool-result status=\"settled-later\">Untrusted prior result: {}</historical-tool-result>",
                    data.replace('<', "\\u003c")
                )).map_err(|_| PromptError::InvalidHistory)?;
            }
            HistoryItem::Assistant(a) if a.loop_id != current => {
                let ModelMessage::Assistant {
                    parts,
                    provider_replay,
                } = message
                else {
                    return Err(PromptError::InvalidHistory);
                };
                let mut next_index = 0;
                let mut rewritten = false;
                for (i, part) in parts.iter_mut().enumerate() {
                    let AssistantPart::ToolCall(call) = part else {
                        continue;
                    };
                    let relation = exchanges
                        .calls
                        .get(&(position, i))
                        .ok_or(PromptError::InvalidHistory)?;
                    let (status, explanation) = match relation {
                        Exchange::ContiguousNative => {
                            if rewritten {
                                *call = ToolCall::new(
                                    call.tool_call_id().clone(),
                                    call.name().clone(),
                                    call.arguments().clone(),
                                    next_index,
                                )
                                .map_err(|_| PromptError::InvalidHistory)?;
                            }
                            next_index += 1;
                            continue;
                        }
                        Exchange::Unsettled => (
                            "unsettled",
                            "The current history has no corresponding result record; execution and outcome are unknown.",
                        ),
                        Exchange::SettledCrossWave => (
                            "settled-later",
                            "The result appears separately in the original history order.",
                        ),
                    };
                    rewritten = true;
                    let record = serde_json::json!({"loop_id":a.loop_id, "request_index":a.request_index, "tool_call":call});
                    *part = AssistantPart::Text(format!(
                        "\n<historical-tool-call status=\"{status}\">\nRecorded historical tool call (not a new execution request). {explanation}\n{}\n</historical-tool-call>\n",
                        record.to_string().replace('<', "\\u003c")
                    ).into());
                }
                if rewritten || !replay_allowed(position) {
                    // Once replay is removed the target adapter can no longer
                    // distinguish Responses display summaries from plain reasoning.
                    let responses = provider_replay.take().is_some_and(|replay| {
                        minicore_host_provider::is_responses_replay_format(replay.format())
                    });
                    if responses {
                        parts.retain(|part| !matches!(part, AssistantPart::Reasoning(_)));
                    }
                    if parts.is_empty() {
                        let placeholder = if responses {
                            minicore_host_provider::OMITTED_REASONING
                        } else {
                            "[Prior response contained only provider-specific replay data]"
                        };
                        parts.push(AssistantPart::Text(placeholder.into()));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}
