//! Two-stage, `pi`-aligned OpenAI Responses stream decoder.

use std::collections::{BTreeMap, VecDeque};

use minicore_host_runtime::{
    ToolCallId,
    model::{ModelError, ModelErrorKind, ModelEvent, WebSearchAction, WebSearchPhase},
    tools::ToolName,
};
use serde_json::{Map, Value};

use super::wire::{self, Item};
use crate::{error, sse};

mod items;
mod terminal;

pub(super) enum FrameOutcome {
    Ignored,
    Failed(Map<String, Value>),
    Incomplete(Map<String, Value>),
    Lifecycle(Map<String, Value>),
    Completed(Map<String, Value>),
    Event {
        kind: String,
        object: Map<String, Value>,
    },
}

pub(super) fn decode_frame(
    frame: &sse::Frame,
    error_context: &mut error::ResponseContext,
    seen: &mut bool,
) -> Result<FrameOutcome, ModelError> {
    if frame.event.as_deref() == Some("error") {
        return Err(error::sse_error_event(&frame.data, *seen, error_context));
    }
    if frame.data.as_ref().trim_ascii() == b"[DONE]" {
        return Err(error::stream_with_message(
            ModelErrorKind::IncompleteResponse,
            *seen,
            "stream ended with [DONE] before response.completed",
        ));
    }
    let raw = std::str::from_utf8(&frame.data)
        .map_err(|_| error_context.malformed("non-UTF-8 Responses frame", *seen))?;
    let value: Value = serde_json::from_str(raw)
        .map_err(|_| error_context.malformed("unparseable Responses event JSON", *seen))?;
    let extracted = error::extract_upstream_error_value(&value, error_context.secrets());
    error_context.record_request_id(extracted.request_id.as_deref());
    let Value::Object(mut root) = value else {
        if extracted.is_error_envelope {
            return Err(error::from_extracted_stream(
                &extracted,
                *seen,
                error_context,
            ));
        }
        return Ok(FrameOutcome::Ignored);
    };
    let kind = root.get("type").and_then(Value::as_str);
    let response_status = root
        .get("response")
        .and_then(Value::as_object)
        .and_then(|resp| resp.get("status"))
        .and_then(Value::as_str);
    let failed = kind == Some("response.failed")
        || (kind == Some("response.done") && response_status == Some("failed"));
    let has_top_error = root.get("error").is_some_and(|v| !v.is_null());
    // Failure envelopes do not acknowledge delivery unless `output` or `usage` is present.
    if failed && !has_top_error {
        if !root.get("response").is_some_and(Value::is_object) {
            return Err(error_context.malformed("response.failed missing response", *seen));
        }
        *seen |= extracted.has_response_progress;
        return Ok(FrameOutcome::Failed(root));
    }
    if extracted.is_error_envelope {
        *seen |= extracted.has_response_progress;
        return Err(error::from_extracted_stream(
            &extracted,
            *seen,
            error_context,
        ));
    }
    let Some(kind) = kind else {
        return Ok(FrameOutcome::Ignored);
    };
    if !is_consumed_event(kind) {
        return Ok(FrameOutcome::Ignored);
    }
    let kind = kind.to_owned();
    *seen = true;
    let take_response = |root: &mut Map<String, Value>, msg| {
        wire::take_object(root, "response").ok_or_else(|| error_context.malformed(msg, *seen))
    };
    match kind.as_str() {
        "response.created" | "response.in_progress" => Ok(FrameOutcome::Lifecycle(take_response(
            &mut root,
            "Responses lifecycle event missing response",
        )?)),
        "response.incomplete" => Ok(FrameOutcome::Incomplete(take_response(
            &mut root,
            "response.incomplete missing response",
        )?)),
        "response.completed" => Ok(FrameOutcome::Completed(take_response(
            &mut root,
            "response.completed missing response",
        )?)),
        "response.done" => {
            let response = take_response(&mut root, "response.done missing response")?;
            if response.get("status").and_then(Value::as_str) == Some("incomplete") {
                Ok(FrameOutcome::Incomplete(response))
            } else {
                Ok(FrameOutcome::Completed(response))
            }
        }
        _ => Ok(FrameOutcome::Event { kind, object: root }),
    }
}

pub(super) struct Slot {
    pub id: String,
    pub done: bool,
    pub incomplete: bool,
    pub body: SlotBody,
}

pub(super) enum SlotBody {
    Message {
        emitted: bool,
        parts: BTreeMap<usize, wire::Content>,
        native: Item,
    },
    Reasoning {
        emitted: bool,
        summary_emitted: bool,
        content_emitted: bool,
        native: Option<Map<String, Value>>,
    },
    Tool {
        call_id: ToolCallId,
        name: ToolName,
        arguments_closed: bool,
    },
    WebSearch {
        emitted_phase: WebSearchPhase,
        emitted_action: Option<WebSearchAction>,
        native: Option<Item>,
    },
    Ignored,
}

impl SlotBody {
    fn kind_name(&self) -> Option<&'static str> {
        match self {
            Self::Message { .. } => Some("message"),
            Self::Reasoning { .. } => Some("reasoning"),
            Self::Tool { .. } => Some("function_call"),
            Self::WebSearch { .. } => Some("web_search_call"),
            Self::Ignored => None,
        }
    }
}

#[derive(Default)]
pub(super) struct Decoder {
    pub(super) slots: BTreeMap<usize, Slot>,
    pub(super) incomplete_tool_header: Option<Item>,
    pub(super) refusal: bool,
    reasoning_source: Option<(usize, bool, Option<usize>)>,
    reasoning_has_output: bool,
    reasoning_ends_newline: bool,
    reasoning_needs_sep: bool,
}

impl Decoder {
    pub(super) fn has_incomplete_tool_header(&self) -> bool {
        self.incomplete_tool_header.is_some()
    }

    pub(super) fn has_unfinished_tool(&self) -> bool {
        self.incomplete_tool_header.is_some()
            || self
                .slots
                .values()
                .any(|s| matches!(s.body, SlotBody::Tool { .. }) && (!s.done || s.incomplete))
    }

    pub(super) fn has_unfinished_web_search(&self) -> bool {
        self.slots
            .values()
            .any(|s| matches!(s.body, SlotBody::WebSearch { .. }) && !s.done)
    }

    pub(super) fn tool_ids(&self) -> Vec<ToolCallId> {
        self.slots
            .values()
            .filter_map(|s| match &s.body {
                SlotBody::Tool { call_id, .. } => Some(call_id.clone()),
                _ => None,
            })
            .collect()
    }

    pub(super) fn has_output(&self, include_ignored: bool) -> bool {
        self.slots.values().any(|slot| match &slot.body {
            SlotBody::Message { emitted, .. } => *emitted,
            SlotBody::Reasoning {
                emitted, native, ..
            } => *emitted || native.as_ref().is_some_and(wire::has_encrypted_content),
            SlotBody::Tool { .. }
            | SlotBody::WebSearch {
                native: Some(_), ..
            } => true,
            SlotBody::WebSearch { native: None, .. } => false,
            SlotBody::Ignored => include_ignored,
        })
    }

    pub(super) fn apply_event(
        &mut self,
        kind: &str,
        mut obj: Map<String, Value>,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), &'static str> {
        match kind {
            "response.output_item.added" => {
                let index = wire::optional_usize(&obj, "output_index")
                    .ok_or("output_item.added missing output_index")?;
                let item = wire::take_object(&mut obj, "item")
                    .ok_or("output_item.added missing item object")?;
                if self.slots.contains_key(&index) {
                    return Err("duplicate output_item.added for output_index");
                }
                self.create_slot(index, &item, pending, false)
            }
            "response.output_item.done" => {
                let index = wire::optional_usize(&obj, "output_index")
                    .ok_or("output_item.done missing output_index")?;
                let item = wire::take_object(&mut obj, "item")
                    .ok_or("output_item.done missing item object")?;
                self.finish_item(index, item, pending)
            }
            "response.output_text.delta" => self.message_delta(&obj, false, pending),
            "response.refusal.delta" => self.message_delta(&obj, true, pending),
            "response.reasoning_text.delta" => {
                self.reasoning_delta(&obj, false, pending);
                Ok(())
            }
            "response.reasoning_summary_text.delta" => {
                self.reasoning_delta(&obj, true, pending);
                Ok(())
            }
            "response.reasoning_summary_part.done" => {
                if self.reasoning_has_output && !self.reasoning_ends_newline {
                    self.reasoning_needs_sep = true;
                }
                Ok(())
            }
            "response.output_text.annotation.added" => {
                self.annotation_added(&obj);
                Ok(())
            }
            "response.web_search_call.in_progress" => {
                self.search_progress(&obj, WebSearchPhase::InProgress, pending);
                Ok(())
            }
            "response.web_search_call.searching" => {
                self.search_progress(&obj, WebSearchPhase::Searching, pending);
                Ok(())
            }
            "response.web_search_call.completed" => {
                self.search_progress(&obj, WebSearchPhase::Completed, pending);
                Ok(())
            }
            "response.function_call_arguments.delta" => {
                self.arguments_delta(&obj, pending);
                Ok(())
            }
            "response.function_call_arguments.done" => {
                if let Some(Slot {
                    id,
                    body:
                        SlotBody::Tool {
                            call_id,
                            arguments_closed,
                            ..
                        },
                    ..
                }) = self.active_slot_mut(&obj)
                    && obj
                        .get("item_id")
                        .and_then(Value::as_str)
                        .is_none_or(|item_id| item_id == id.as_str())
                {
                    *arguments_closed = true;
                    emit_tool_args_snapshot(call_id, &mut obj, pending)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn active_slot_mut(&mut self, obj: &Map<String, Value>) -> Option<&mut Slot> {
        let index = wire::optional_usize(obj, "output_index")?;
        self.slots.get_mut(&index).filter(|slot| !slot.done)
    }

    fn message_delta(
        &mut self,
        obj: &Map<String, Value>,
        refusal: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), &'static str> {
        let Some(delta) = obj
            .get("delta")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };
        let content_index = wire::optional_usize(obj, "content_index").unwrap_or(0);
        let Some(slot) = self.active_slot_mut(obj) else {
            return Ok(());
        };
        if let SlotBody::Message { emitted, parts, .. } = &mut slot.body {
            wire::append_message_delta(parts, content_index, refusal, delta)?;
            *emitted = true;
            self.refusal |= refusal;
            pending.push_back(ModelEvent::text_delta(delta));
        }
        Ok(())
    }

    fn reasoning_delta(
        &mut self,
        obj: &Map<String, Value>,
        summary: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) {
        let Some(index) = wire::optional_usize(obj, "output_index") else {
            return;
        };
        if !self
            .slots
            .get(&index)
            .is_some_and(|s| !s.done && matches!(s.body, SlotBody::Reasoning { .. }))
        {
            return;
        }
        let Some(delta) = obj
            .get("delta")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        let part_index = wire::optional_usize(
            obj,
            if summary {
                "summary_index"
            } else {
                "content_index"
            },
        );
        self.emit_reasoning_text(index, summary, part_index, delta, pending);
        if let Some(Slot {
            body:
                SlotBody::Reasoning {
                    emitted,
                    summary_emitted,
                    content_emitted,
                    ..
                },
            ..
        }) = self.slots.get_mut(&index)
        {
            *emitted = true;
            if summary {
                *summary_emitted = true;
            } else {
                *content_emitted = true;
            }
        }
    }

    fn emit_reasoning_text(
        &mut self,
        index: usize,
        summary: bool,
        part_index: Option<usize>,
        value: &str,
        pending: &mut VecDeque<ModelEvent>,
    ) {
        if value.is_empty() {
            return;
        }
        let source = (index, summary, part_index);
        let source_changed = self.reasoning_source.is_some_and(|prev| prev != source);
        if self.reasoning_has_output
            && (self.reasoning_needs_sep || source_changed)
            && !self.reasoning_ends_newline
            && !value.starts_with(['\n', '\r'])
        {
            pending.push_back(ModelEvent::reasoning_delta("\n"));
        }
        self.reasoning_source = Some(source);
        self.reasoning_has_output = true;
        self.reasoning_needs_sep = false;
        self.reasoning_ends_newline = value.ends_with(['\n', '\r']);
        pending.push_back(ModelEvent::reasoning_delta(value));
    }

    fn annotation_added(&mut self, obj: &Map<String, Value>) {
        let Some(annotation) = obj
            .get("annotation")
            .and_then(wire::Annotation::from_value)
            .filter(wire::Annotation::valid)
        else {
            return;
        };
        let content_index = wire::optional_usize(obj, "content_index").unwrap_or(0);
        let annotation_index = wire::optional_usize(obj, "annotation_index");
        let Some(slot) = self.active_slot_mut(obj) else {
            return;
        };
        let SlotBody::Message { parts, .. } = &mut slot.body else {
            return;
        };
        let part = parts
            .entry(content_index)
            .or_insert_with(|| wire::empty_message_part(false));
        if part.kind != "output_text" {
            return;
        }
        match annotation_index {
            Some(idx) if idx < part.annotations.len() => part.annotations[idx] = annotation,
            _ => part.annotations.push(annotation),
        }
    }

    fn search_progress(
        &mut self,
        obj: &Map<String, Value>,
        phase: WebSearchPhase,
        pending: &mut VecDeque<ModelEvent>,
    ) {
        let Some(slot) = self.active_slot_mut(obj) else {
            return;
        };
        if let SlotBody::WebSearch { emitted_phase, .. } = &mut slot.body
            && wire::web_search_phase_rank(phase) > wire::web_search_phase_rank(*emitted_phase)
        {
            *emitted_phase = phase;
            pending.push_back(ModelEvent::WebSearchUpdate {
                id: slot.id.clone(),
                phase,
                action: None,
            });
        }
    }

    fn arguments_delta(&mut self, obj: &Map<String, Value>, pending: &mut VecDeque<ModelEvent>) {
        let Some(delta) = obj
            .get("delta")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        let Some(slot) = self.active_slot_mut(obj) else {
            return;
        };
        if let SlotBody::Tool {
            call_id,
            arguments_closed: false,
            ..
        } = &slot.body
        {
            pending.push_back(ModelEvent::tool_call_arguments_delta(
                call_id.clone(),
                delta,
            ));
        }
    }
}

fn emit_tool_args_snapshot(
    call_id: &ToolCallId,
    raw: &mut Map<String, Value>,
    pending: &mut VecDeque<ModelEvent>,
) -> Result<(), &'static str> {
    if let Some(value) = raw.remove("arguments") {
        let Value::String(arguments) = value else {
            return Err("function call arguments must be a string");
        };
        pending.push_back(ModelEvent::ToolCallArgumentsSnapshot {
            tool_call_id: call_id.clone(),
            arguments,
        });
    }
    Ok(())
}

fn is_consumed_event(kind: &str) -> bool {
    matches!(
        kind,
        "response.created"
            | "response.in_progress"
            | "response.output_item.added"
            | "response.output_item.done"
            | "response.reasoning_summary_part.done"
            | "response.output_text.annotation.added"
            | "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed"
            | "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta"
            | "response.function_call_arguments.delta"
            | "response.function_call_arguments.done"
            | "response.completed"
            | "response.done"
            | "response.incomplete"
            | "response.failed"
    )
}
