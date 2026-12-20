//! Slot materialization, item completion, terminal backfill, and replay export.
//! Terminal snapshot matching and replay export live in `terminal.rs`.

use std::collections::{BTreeMap, VecDeque};

use minicore_host_runtime::{
    ToolCallId,
    model::{ModelEvent, WebSearchPhase},
    tools::ToolName,
};
use serde_json::{Map, Value};

use super::{Decoder, Slot, SlotBody, emit_tool_args};
use crate::responses::wire::{self, Content, Item};

impl Decoder {
    pub(super) fn create_slot(
        &mut self,
        index: usize,
        raw: &Map<String, Value>,
        pending: &mut VecDeque<ModelEvent>,
        from_done: bool,
    ) -> Result<(), &'static str> {
        let kind = raw
            .get("type")
            .and_then(Value::as_str)
            .ok_or("output item missing string type")?;
        let raw_id = raw.get("id").and_then(Value::as_str).unwrap_or("");
        if !matches!(
            kind,
            "message" | "reasoning" | "function_call" | "web_search_call"
        ) {
            self.slots.insert(
                index,
                Slot {
                    id: raw_id.to_owned(),
                    done: false,
                    incomplete: false,
                    body: SlotBody::Ignored,
                },
            );
            return Ok(());
        }
        if kind == "function_call" {
            let item = serde_json::from_value::<Item>(Value::Object(raw.clone()))
                .map_err(|_| "invalid function_call item payload")?;
            return self.create_tool_slot(index, item, pending, from_done);
        }
        if !wire::valid_id(raw_id) {
            return Err("invalid output item id");
        }
        let body = match kind {
            "message" => {
                if raw
                    .get("role")
                    .and_then(Value::as_str)
                    .is_some_and(|r| r != "assistant")
                {
                    return Err("message item has non-assistant role");
                }
                let phase = raw.get("phase").and_then(Value::as_str);
                if !wire::valid_phase(phase) {
                    return Err("message phase contains control characters");
                }
                SlotBody::Message {
                    emitted: false,
                    parts: BTreeMap::new(),
                    native: Item::new_message(
                        raw_id,
                        raw.get("status").and_then(Value::as_str).map(str::to_owned),
                        phase,
                    ),
                }
            }
            "reasoning" => SlotBody::Reasoning {
                emitted: false,
                summary_emitted: false,
                content_emitted: false,
                // Provisional encrypted content in output_item.added is never replayed.
                native: None,
            },
            "web_search_call" => {
                let item = serde_json::from_value::<Item>(Value::Object(raw.clone()))
                    .map_err(|_| "invalid web_search_call item payload")?;
                let phase = match item.status.as_deref() {
                    Some("searching") => WebSearchPhase::Searching,
                    _ => WebSearchPhase::InProgress,
                };
                let action = item
                    .action
                    .as_deref()
                    .and_then(wire::SearchAction::to_runtime);
                if !from_done {
                    pending.push_back(ModelEvent::WebSearchUpdate {
                        id: item.id,
                        phase,
                        action: action.clone(),
                    });
                }
                SlotBody::WebSearch {
                    emitted_phase: phase,
                    emitted_action: action,
                    native: None,
                }
            }
            _ => unreachable!("matched known output item kind"),
        };
        self.slots.insert(
            index,
            Slot {
                id: raw_id.to_owned(),
                done: false,
                incomplete: false,
                body,
            },
        );
        Ok(())
    }

    fn create_tool_slot(
        &mut self,
        index: usize,
        item: Item,
        pending: &mut VecDeque<ModelEvent>,
        from_done: bool,
    ) -> Result<(), &'static str> {
        let checked = (|| {
            if !wire::valid_id(&item.id) {
                return Err("invalid function_call item id");
            }
            let call_id = ToolCallId::new(
                item.call_id
                    .as_deref()
                    .ok_or("function_call missing call_id")?,
            )
            .map_err(|_| "invalid function_call call_id")?;
            let name: ToolName = item
                .name
                .as_deref()
                .ok_or("function_call missing name")?
                .parse()
                .map_err(|_| "invalid function_call name")?;
            if self.slots.values().any(
                |s| matches!(&s.body, SlotBody::Tool { call_id: prev, .. } if prev == &call_id),
            ) {
                return Err("duplicate function_call call_id");
            }
            Ok((call_id, name))
        })();
        let (call_id, name) = match checked {
            Ok(pair) => pair,
            Err(reason) => {
                self.incomplete_tool_header = Some(item);
                return Err(reason);
            }
        };
        pending.push_back(ModelEvent::ToolCallStart {
            tool_call_id: call_id.clone(),
            tool_name: name.clone(),
        });
        let mut arguments_emitted = false;
        if !from_done {
            emit_tool_args(
                &call_id,
                &mut arguments_emitted,
                item.arguments.as_deref(),
                pending,
            );
        }
        self.slots.insert(
            index,
            Slot {
                id: item.id,
                done: false,
                incomplete: false,
                body: SlotBody::Tool {
                    call_id,
                    name,
                    arguments_emitted,
                },
            },
        );
        Ok(())
    }

    pub(super) fn finish_item(
        &mut self,
        index: usize,
        raw: Map<String, Value>,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), &'static str> {
        let from_done = !self.slots.contains_key(&index);
        if from_done {
            self.create_slot(index, &raw, pending, true)?;
        }
        let kind = raw
            .get("type")
            .and_then(Value::as_str)
            .ok_or("output_item.done item missing string type")?;
        let raw_id = raw.get("id").and_then(Value::as_str).unwrap_or("");
        let (slot_id, is_done, expected_kind) = {
            let slot = self.slots.get(&index).expect("slot exists");
            (slot.id.clone(), slot.done, slot.body.kind_name())
        };
        let Some(expected_kind) = expected_kind else {
            if is_done {
                return Err("duplicate output_item.done");
            }
            if matches!(
                kind,
                "message" | "reasoning" | "function_call" | "web_search_call"
            ) {
                return Err("ignored output item changed to known type");
            }
            self.slots.get_mut(&index).expect("ignored slot").done = true;
            return Ok(());
        };
        if is_done {
            return Err("duplicate output_item.done");
        }
        if kind != expected_kind {
            return Err("output item type mismatch");
        }
        if !raw_id.is_empty() && !slot_id.is_empty() && raw_id != slot_id {
            return Err("output item id mismatch");
        }
        match expected_kind {
            "message" => {
                let (item, incomplete) = wire::parse_message_item(
                    raw,
                    true,
                    "invalid message item in output_item.done",
                )?;
                let slot = self.slots.get_mut(&index).expect("message slot");
                if let SlotBody::Message {
                    emitted,
                    parts,
                    native,
                } = &mut slot.body
                {
                    emit_unemitted_message(parts, &item, emitted, &mut self.refusal, pending);
                    wire::merge_message_snapshot(native, parts, item);
                }
                slot.incomplete = incomplete;
                slot.done = true;
            }
            "reasoning" => self.finish_reasoning_slot(index, raw, true, true, pending)?,
            "function_call" => {
                let incomplete = match raw.get("status").and_then(Value::as_str) {
                    None | Some("completed") => false,
                    Some("incomplete") => true,
                    _ => return Err("unexpected function_call terminal status"),
                };
                let slot = self.slots.get_mut(&index).expect("tool slot");
                if let SlotBody::Tool {
                    call_id,
                    name,
                    arguments_emitted,
                } = &mut slot.body
                {
                    check_tool_identity(&raw, call_id, name)?;
                    emit_tool_args(
                        call_id,
                        arguments_emitted,
                        raw.get("arguments").and_then(Value::as_str),
                        pending,
                    );
                }
                slot.incomplete = incomplete;
                slot.done = true;
            }
            "web_search_call" => {
                let item = serde_json::from_value::<Item>(Value::Object(raw))
                    .map_err(|_| "invalid web_search_call item in output_item.done")?;
                if !wire::valid_id(&item.id) {
                    return Err("invalid web_search_call item id");
                }
                let slot = self.slots.get_mut(&index).expect("web search slot");
                update_web_search(slot, item, from_done, true, pending)?;
                slot.done = true;
            }
            _ => unreachable!("matched known slot kind"),
        }
        Ok(())
    }

    pub(super) fn finish_reasoning_slot(
        &mut self,
        index: usize,
        mut raw: Map<String, Value>,
        mark_done: bool,
        allow_incomplete: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), &'static str> {
        let incomplete = match raw.get("status").and_then(Value::as_str) {
            None | Some("completed") => false,
            Some("incomplete") if allow_incomplete => true,
            _ => return Err("invalid reasoning item status"),
        };
        let summary_parts = wire::extract_reasoning_parts(
            raw.get("summary"),
            "summary_text",
            "invalid reasoning summary part type",
        )?;
        let content_parts = wire::extract_reasoning_parts(
            raw.get("content"),
            "reasoning_text",
            "invalid reasoning content part type",
        )?;
        wire::strip_empty_encrypted_content(&mut raw);
        let (need_summary, need_content) = match &self.slots.get(&index).expect("slot").body {
            SlotBody::Reasoning {
                summary_emitted,
                content_emitted,
                ..
            } => (!*summary_emitted, !*content_emitted),
            _ => unreachable!("reasoning slot"),
        };
        let mut emitted_any = false;
        if need_summary {
            for (part_idx, text) in &summary_parts {
                self.emit_reasoning_text(index, true, Some(*part_idx), text, pending);
                emitted_any = true;
            }
        }
        if need_content {
            for (part_idx, text) in &content_parts {
                self.emit_reasoning_text(index, false, Some(*part_idx), text, pending);
                emitted_any = true;
            }
        }
        let slot = self.slots.get_mut(&index).expect("reasoning slot");
        if let SlotBody::Reasoning {
            emitted,
            summary_emitted,
            content_emitted,
            native,
        } = &mut slot.body
        {
            *emitted |= emitted_any;
            *summary_emitted = true;
            *content_emitted = true;
            *native = Some(raw);
        }
        if mark_done {
            slot.incomplete = incomplete;
            slot.done = true;
        }
        Ok(())
    }
}

pub(super) fn check_tool_identity(
    raw: &Map<String, Value>,
    call_id: &ToolCallId,
    name: &ToolName,
) -> Result<(), &'static str> {
    if raw.get("call_id").and_then(Value::as_str) != Some(call_id.as_str())
        || raw.get("name").and_then(Value::as_str) != Some(name.as_str())
    {
        return Err("function_call metadata mismatch");
    }
    Ok(())
}

pub(super) fn emit_unemitted_message(
    parts: &mut BTreeMap<usize, Content>,
    item: &Item,
    emitted: &mut bool,
    refusal: &mut bool,
    pending: &mut VecDeque<ModelEvent>,
) {
    for (idx, part) in item
        .content
        .as_deref()
        .unwrap_or_default()
        .iter()
        .enumerate()
    {
        let Some(text) = part.text().filter(|t| !t.is_empty()) else {
            continue;
        };
        let already_emitted = parts
            .get(&idx)
            .and_then(Content::text)
            .is_some_and(|t| !t.is_empty());
        if already_emitted {
            continue;
        }
        let is_refusal = part.kind == "refusal";
        if is_refusal {
            *refusal = true;
        }
        let entry = parts
            .entry(idx)
            .or_insert_with(|| wire::empty_message_part(is_refusal));
        if entry.kind == part.kind && entry.text().is_none_or(str::is_empty) {
            wire::push_part_text(entry, is_refusal, text);
        } else if entry.kind != part.kind {
            *entry = part.clone();
        }
        *emitted = true;
        pending.push_back(ModelEvent::text_delta(text));
    }
}

pub(super) fn update_web_search(
    slot: &mut Slot,
    item: Item,
    force_emit: bool,
    require_status: bool,
    pending: &mut VecDeque<ModelEvent>,
) -> Result<(), &'static str> {
    let Some(phase) = wire::web_search_terminal_phase(item.status.as_deref()) else {
        return if require_status {
            Err("invalid web_search_call terminal status")
        } else {
            Ok(())
        };
    };
    if let SlotBody::WebSearch {
        emitted_phase,
        emitted_action,
        native,
    } = &mut slot.body
    {
        let action = item
            .action
            .as_deref()
            .and_then(wire::SearchAction::to_runtime);
        if force_emit || phase != *emitted_phase || action != *emitted_action {
            *emitted_phase = phase;
            *emitted_action = action.clone();
            pending.push_back(ModelEvent::WebSearchUpdate {
                id: slot.id.clone(),
                phase,
                action,
            });
        }
        *native = Some(item);
    }
    Ok(())
}
