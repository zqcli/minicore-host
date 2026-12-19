//! Read actual retained output and ToolCall facts without changing execution.
use super::live_output::baseline::{model_channel_parts, turn_model_parts, turn_tool};
use super::*;
use crate::observation::ToolCallData;

impl SessionController {
    pub(crate) fn turn_output_read(
        &self,
        caller: &CallerContext,
        turn: &TurnId,
        response_index: u64,
        request: &TextReadRequest,
    ) -> Result<(TurnIdentity, TextRangeData), Fault> {
        self.read_state(caller, |state| {
            let info = find_turn(state, turn)?;
            let data = read_output_locked(state, turn, Some(response_index), None, request)?;
            Ok((self.retained_identity(state, info)?, data))
        })
    }

    pub(crate) fn toolcall_output_read(
        &self,
        caller: &CallerContext,
        turn: &TurnId,
        tool: &ToolCallId,
        request: &TextReadRequest,
    ) -> Result<(ToolCallIdentity, TextRangeData), Fault> {
        self.read_state(caller, |state| {
            let info = find_turn(state, turn)?;
            let exists = state
                .live_output
                .turns
                .get(turn)
                .is_some_and(|t| t.tools.contains_key(tool))
                || state
                    .transcript
                    .records
                    .as_deref()
                    .is_some_and(|r| turn_tool(r, turn, tool, state.runner_revision).is_some());
            if !exists {
                return Err(Fault::new(
                    FaultKind::SessionToolCallNotFound,
                    "ToolCall is not retained by this Turn",
                ));
            }
            let data = read_output_locked(state, turn, None, Some(tool), request)?;
            Ok((
                ToolCallIdentity {
                    turn: self.retained_identity(state, info)?,
                    tool_call_id: tool.clone(),
                },
                data,
            ))
        })
    }

    pub(crate) fn tool_get(
        &self,
        caller: &CallerContext,
        turn: &TurnId,
        tool: &ToolCallId,
    ) -> Result<(ToolCallIdentity, ToolCallData), Fault> {
        self.read_state(caller, |state| {
            let turn_identity = self.retained_identity(state, find_turn(state, turn)?)?;
            let data = state
                .live_output
                .tool_mut(turn, tool)
                .map(|r| ToolCallData {
                    state: r.data.state.clone(),
                    arguments: r.data.arguments.as_ref().clone(),
                    result: r.data.result.clone(),
                })
                .or_else(|| {
                    state
                        .transcript
                        .records
                        .as_deref()
                        .and_then(|r| turn_tool(r, turn, tool, state.runner_revision))
                })
                .ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionToolCallNotFound,
                        "ToolCall is not retained by this Turn",
                    )
                })?;
            Ok((
                ToolCallIdentity {
                    turn: turn_identity,
                    tool_call_id: tool.clone(),
                },
                data,
            ))
        })
    }
}

fn find_turn<'a>(state: &'a SessionState, turn: &TurnId) -> Result<&'a TurnInfo, Fault> {
    state
        .runner
        .active
        .as_ref()
        .filter(|a| &a.info.id == turn)
        .map(|a| &a.info)
        .or_else(|| state.runner.completed.get(turn).map(|r| &r.info))
        .ok_or_else(|| Fault::new(FaultKind::SessionTurnNotFound, "Turn is not retained"))
}

fn read_output_locked(
    state: &SessionState,
    turn: &TurnId,
    response: Option<u64>,
    tool: Option<&ToolCallId>,
    request: &TextReadRequest,
) -> Result<TextRangeData, Fault> {
    request
        .validate()
        .map_err(|e| Fault::new(FaultKind::SessionOutputRangeInvalid, e.to_string()))?;
    let output = state.live_output.turns.get(turn).ok_or_else(|| {
        Fault::new(
            FaultKind::SessionTurnNotFound,
            "Turn output is not retained",
        )
    })?;
    let channels = match (response, tool) {
        (Some(index), None) => match output.models.get(&index) {
            Some(channels) => Some(channels),
            None => {
                let parts = state
                    .transcript
                    .records
                    .as_deref()
                    .and_then(|records| {
                        turn_model_parts(records, turn)
                            .rev()
                            .find(|(i, _)| *i == index)
                            .map(|(_, parts)| parts)
                    })
                    .ok_or_else(|| {
                        Fault::new(
                            FaultKind::SessionOutputNotFound,
                            "output source is not retained",
                        )
                    })?;
                let text = model_channel_parts(parts, &request.channel).ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionOutputNotFound,
                        "output channel is not retained",
                    )
                })?;
                return read_range(text, request);
            }
        },
        (None, Some(id)) => output
            .tools
            .get(id)
            .map(|r| &r.output)
            .or_else(|| output.finished_tool_outputs.get(id)),
        _ => None,
    }
    .ok_or_else(|| {
        Fault::new(
            FaultKind::SessionOutputNotFound,
            "output source is not retained",
        )
    })?;
    let body = channels.get(&request.channel).ok_or_else(|| {
        Fault::new(
            FaultKind::SessionOutputNotFound,
            "output channel is not retained",
        )
    })?;
    if body.non_utf8 && request.end > body.text().len() as u64 {
        return Err(Fault::new(
            FaultKind::SessionOutputRangeInvalid,
            "tool channel contains non-UTF-8 bytes; only its observed UTF-8 prefix is text-readable",
        ));
    }
    read_range([body.text()], request)
}

fn read_range<'a>(
    parts: impl IntoIterator<Item = &'a str>,
    request: &TextReadRequest,
) -> Result<TextRangeData, Fault> {
    let invalid = || {
        Fault::new(
            FaultKind::SessionOutputRangeInvalid,
            "read positions must be available UTF-8 boundaries",
        )
    };
    let start = usize::try_from(request.start).map_err(|_| invalid())?;
    let requested_end = usize::try_from(request.end).map_err(|_| invalid())?;
    let budget = usize::try_from(request.max_bytes).unwrap_or(usize::MAX);
    let mut text = String::new();
    let mut offset = 0;
    let mut full = false;
    for part in parts {
        let from = start.saturating_sub(offset);
        let to = requested_end.saturating_sub(offset);
        offset += part.len();
        // Even beyond the page budget the requested end must be a valid boundary.
        if to <= part.len() && !part.is_char_boundary(to) {
            return Err(invalid());
        }
        if from < part.len() && !full {
            let slice = part.get(from..to.min(part.len())).ok_or_else(invalid)?;
            let mut len = slice.len().min(budget - text.len());
            while !slice.is_char_boundary(len) {
                len -= 1;
            }
            if len == 0 && text.is_empty() {
                len = slice.chars().next().map_or(0, char::len_utf8);
            }
            text.push_str(&slice[..len]);
            // Do not skip a split character and resume copying in a later part.
            full = len < slice.len() || text.len() >= budget;
        }
        if offset >= requested_end {
            break;
        }
    }
    if start > offset {
        return Err(invalid());
    }
    let fixed_end = requested_end.min(offset);
    let end = start + text.len();
    Ok(TextRangeData {
        channel: request.channel.clone(),
        start: start as u64,
        end: end as u64,
        text,
        has_more: end < fixed_end,
    })
}

#[test]
fn segmented_gap_preserves_utf8_boundaries_and_offsets() {
    let read = |start, end, max_bytes| {
        read_range(
            ["a界", "", "🙂", "éz"],
            &TextReadRequest {
                channel: "text".into(),
                start,
                end,
                max_bytes,
            },
        )
    };
    let page = read(1, 99, 6).unwrap();
    assert_eq!(
        (page.text.as_str(), page.start, page.end, page.has_more),
        ("界", 1, 4, true)
    );
    let page = read(4, 11, 1).unwrap();
    assert_eq!(
        (page.text.as_str(), page.end, page.has_more),
        ("🙂", 8, true)
    );
    let page = read(1, 10, 9).unwrap();
    assert_eq!(
        (page.text.as_str(), page.end, page.has_more),
        ("界🙂é", 10, false)
    );
    assert!(read(2, 11, 10).is_err());
    assert!(read(0, 9, 1).is_err());
    assert!(read(12, 99, 10).is_err());
    assert_eq!(read(11, 99, 10).unwrap().text, "");
}
