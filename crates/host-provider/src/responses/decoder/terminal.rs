//! Terminal snapshot backfill, slot matching, and replay export.

use std::collections::VecDeque;

use minicore_host_runtime::model::{ModelEvent, ProviderReplay};
use serde_json::{Map, Value};

use super::{
    Decoder, SlotBody, emit_tool_args,
    items::{check_tool_identity, emit_unemitted_message, update_web_search},
};
use crate::responses::{
    replay::{self, Replay, ReplayItem},
    wire::{self, IncompleteDetails, Item, ProviderUsage},
};

impl Decoder {
    pub(in super::super) fn apply_terminal_output(
        &mut self,
        output: Vec<Value>,
        in_completed: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), &'static str> {
        if self.slots.is_empty() {
            for (idx, value) in output.into_iter().enumerate() {
                let Value::Object(obj) = value else {
                    return Err("terminal output item must be a JSON object");
                };
                self.finish_item(idx, obj, pending)?;
            }
            return Ok(());
        }
        for (idx, value) in output.into_iter().enumerate() {
            let Value::Object(mut obj) = value else {
                return Err("terminal output item must be a JSON object");
            };
            let kind = obj.get("type").and_then(Value::as_str);
            let id = obj.get("id").and_then(Value::as_str).unwrap_or("");
            let Some(key) = self.find_terminal_slot(idx, kind, id, &obj) else {
                if matches!(kind, Some("function_call" | "reasoning")) {
                    return Err("terminal output item id mismatch");
                }
                continue;
            };
            let slot = self.slots.get_mut(&key).expect("matched slot");
            if in_completed && slot.incomplete {
                return Err("incomplete output item in response.completed");
            }
            let Some(expected_kind) = slot.body.kind_name() else {
                continue;
            };
            if kind != Some(expected_kind) {
                return Err("terminal output item type mismatch");
            }
            if expected_kind == "web_search_call" {
                let item = serde_json::from_value::<Item>(Value::Object(obj))
                    .map_err(|_| "invalid web_search_call item in terminal output")?;
                update_web_search(slot, item, false, false, pending)?;
                continue;
            }
            if expected_kind == "reasoning"
                && matches!(&slot.body, SlotBody::Reasoning { native: None, .. })
            {
                self.finish_reasoning_slot(key, obj, false, !in_completed, pending)?;
                continue;
            }
            match &mut slot.body {
                SlotBody::Message {
                    emitted,
                    parts,
                    native,
                } => {
                    let (item, _) = wire::parse_message_item(
                        obj,
                        !in_completed,
                        "invalid message item in terminal output",
                    )?;
                    emit_unemitted_message(parts, &item, emitted, &mut self.refusal, pending);
                    wire::merge_message_snapshot(native, parts, item);
                }
                SlotBody::Reasoning {
                    native: Some(prev), ..
                } => {
                    wire::strip_empty_encrypted_content(&mut obj);
                    if in_completed
                        && obj
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s != "completed")
                    {
                        return Err("incomplete reasoning in terminal output");
                    }
                    // Backfill encrypted_content when omitted from output_item.done (Azure pi#6409).
                    if !wire::has_encrypted_content(prev)
                        && let Some(enc) = obj
                            .get("encrypted_content")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        prev.insert(
                            "encrypted_content".to_owned(),
                            Value::String(enc.to_owned()),
                        );
                    }
                }
                SlotBody::Reasoning { native: None, .. } => {}
                SlotBody::Tool {
                    call_id,
                    name,
                    arguments_emitted,
                } => {
                    check_tool_identity(&obj, call_id, name)?;
                    if in_completed
                        && obj
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s != "completed")
                    {
                        return Err("unfinished function_call in terminal output");
                    }
                    emit_tool_args(
                        call_id,
                        arguments_emitted,
                        obj.get("arguments").and_then(Value::as_str),
                        pending,
                    );
                }
                SlotBody::WebSearch { .. } | SlotBody::Ignored => {}
            }
        }
        Ok(())
    }

    fn find_terminal_slot(
        &self,
        idx: usize,
        kind: Option<&str>,
        id: &str,
        obj: &Map<String, Value>,
    ) -> Option<usize> {
        if !id.is_empty() {
            return self
                .slots
                .iter()
                .find_map(|(&k, s)| (s.id == id && s.done).then_some(k))
                .or_else(|| {
                    self.slots
                        .iter()
                        .find_map(|(&k, s)| (s.id == id).then_some(k))
                });
        }
        if kind == Some("function_call")
            && let Some(cid) = obj.get("call_id").and_then(Value::as_str)
        {
            return self.slots.iter().find_map(|(&k, s)| {
                matches!(&s.body, SlotBody::Tool { call_id, .. } if call_id.as_str() == cid)
                    .then_some(k)
            });
        }
        self.slots
            .get(&idx)
            .filter(|s| s.id.is_empty() && s.body.kind_name() == kind)
            .map(|_| idx)
    }

    pub(in super::super) fn take_replay(
        &mut self,
        format: &str,
        model: String,
        response_id: Option<String>,
        status: Option<String>,
        usage: Option<ProviderUsage>,
        incomplete_details: Option<IncompleteDetails>,
    ) -> Result<ProviderReplay, &'static str> {
        let items = std::mem::take(&mut self.slots)
            .into_values()
            .filter_map(|slot| match slot.body {
                SlotBody::Message {
                    emitted,
                    parts,
                    mut native,
                } => {
                    if !slot.done && !emitted {
                        return None;
                    }
                    if native.content.as_ref().is_none_or(Vec::is_empty) && !parts.is_empty() {
                        native.content = Some(parts.into_values().collect());
                    }
                    if format == replay::FORMAT && native.status.as_deref() == Some("in_progress") {
                        native.status = Some("completed".to_owned());
                    }
                    Some(ReplayItem::Message { item: native })
                }
                SlotBody::Tool { call_id, name, .. } => Some(ReplayItem::FunctionCall {
                    id: slot.id,
                    call_id: call_id.as_str().to_owned(),
                    name: name.as_str().to_owned(),
                }),
                SlotBody::Reasoning {
                    native: Some(item), ..
                } => Some(ReplayItem::Reasoning { item }),
                SlotBody::WebSearch {
                    native: Some(item), ..
                } => Some(ReplayItem::WebSearch { item }),
                SlotBody::Reasoning { native: None, .. }
                | SlotBody::WebSearch { native: None, .. }
                | SlotBody::Ignored => None,
            })
            .collect();
        Replay {
            model,
            response_id,
            status,
            items,
            usage,
            incomplete_details,
            incomplete_tool_header: self.incomplete_tool_header.take(),
        }
        .into_provider_replay(format)
    }
}
