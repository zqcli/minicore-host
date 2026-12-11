use std::collections::VecDeque;

use minicore_host_runtime::{
    ToolCallId,
    model::{ModelEvent, ProviderReplay, WebSearchAction, WebSearchPhase},
};

use super::{
    accumulator::Accumulator,
    events::{Body, Part, SearchProgress, convert_search_action, web_search_terminal_phase},
    replay::{Replay, ReplayItem},
    wire::{self, Content, IncompleteDetails, OutputItem, ProviderUsage},
};

impl Accumulator {
    fn populate_parts(
        &mut self,
        index: usize,
        summary: bool,
        snapshots: &[Content],
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        if self.parts(index, summary)?.is_empty() && !snapshots.is_empty() {
            for (part_index, snap) in snapshots.iter().enumerate() {
                let mut part = Part::new(snap.kind.clone());
                part.annotations = snap.annotations.clone();
                self.parts(index, summary)?.push(part);
                self.append_text(index, part_index, summary, snap.text()?, pending)?;
                let part = &mut self.parts(index, summary)?[part_index];
                part.text_done = true;
                part.done = true;
            }
        }
        Ok(())
    }

    pub(super) fn finish_item(
        &mut self,
        index: Result<usize, ()>,
        output_item: Result<OutputItem, ()>,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let index = index?;
        if self.items.get(index).ok_or(())?.done {
            return Err(());
        }
        match output_item? {
            OutputItem::Ignored { .. } => {
                if !matches!(self.items[index].body, Body::Ignored) {
                    return Err(());
                }
                self.items[index].done = true;
                Ok(())
            }
            OutputItem::Known(item) => {
                let item = *item;
                if self.items[index].id != item.id {
                    return Err(());
                }
                let is_incomplete = item.status.as_deref() == Some("incomplete");
                match &self.items[index].body {
                    Body::Message { .. } => {
                        if item.kind != "message"
                            || item.role.as_deref().is_some_and(|r| r != "assistant")
                            || !wire::valid_phase(item.phase.as_deref())
                            || !matches!(
                                item.status.as_deref(),
                                None | Some("completed" | "incomplete")
                            )
                        {
                            return Err(());
                        }
                        let snapshots = item.content.as_deref().unwrap_or_default();
                        for snap in snapshots {
                            if !matches!(snap.kind.as_str(), "output_text" | "refusal") {
                                return Err(());
                            }
                            snap.text()?;
                        }
                        self.populate_parts(index, false, snapshots, pending)?;
                        if !is_incomplete && self.parts(index, false)?.is_empty() {
                            return Err(());
                        }
                    }
                    Body::Reasoning { .. } => {
                        if !matches!(
                            item.status.as_deref(),
                            None | Some("completed" | "incomplete")
                        ) {
                            return Err(());
                        }
                        if is_incomplete {
                            wire::validate_reasoning_structure(&item)?;
                        } else {
                            wire::validate_reasoning(&item)?;
                        }
                        self.populate_parts(
                            index,
                            true,
                            item.summary.as_deref().unwrap_or_default(),
                            pending,
                        )?;
                        self.populate_parts(
                            index,
                            false,
                            item.content.as_deref().unwrap_or_default(),
                            pending,
                        )?;
                    }
                    Body::Tool { call_id, name, .. } => {
                        if item.kind != "function_call"
                            || !matches!(
                                item.status.as_deref(),
                                None | Some("completed" | "incomplete")
                            )
                            || item.call_id.as_deref() != Some(call_id.as_str())
                            || item.name.as_deref() != Some(name.as_str())
                        {
                            return Err(());
                        }
                    }
                    Body::WebSearch { progress, .. } => {
                        wire::validate_web_search(&item)?;
                        if *progress == Some(SearchProgress::Completed)
                            && item.status.as_deref() != Some("completed")
                        {
                            return Err(());
                        }
                    }
                    Body::Ignored => return Err(()),
                }

                let output = &mut self.items[index];
                output.incomplete = is_incomplete && !matches!(output.body, Body::WebSearch { .. });
                match &mut output.body {
                    Body::Tool {
                        call_id,
                        emitted_bytes,
                        arguments_done,
                        ..
                    } => {
                        emit_tool_args(call_id, emitted_bytes, item.arguments.as_deref(), pending);
                        if !is_incomplete {
                            *arguments_done = true;
                        }
                    }
                    Body::WebSearch {
                        emitted_phase,
                        emitted_action,
                        ..
                    } => {
                        emit_web_search_update(
                            &item.id,
                            emitted_phase,
                            emitted_action,
                            item.status.as_deref(),
                            item.action.as_deref(),
                            pending,
                        )?;
                    }
                    _ => {}
                }
                output.body.accept_snapshot(item);
                output.done = true;
                Ok(())
            }
        }
    }

    pub(super) fn materialize_completed_items(
        &mut self,
        output: &[OutputItem],
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        if self.items.is_empty() {
            // Support gateways that deliver items only in `response.completed`.
            for (idx, item) in output.iter().cloned().enumerate() {
                self.add_item(Ok(idx), Ok(item.clone()), pending)?;
                self.finish_item(Ok(idx), Ok(item), pending)?;
            }
        }
        if output.len() != self.items.len() {
            return Err(());
        }
        Ok(())
    }

    pub(super) fn finalize_output(
        &mut self,
        output: Vec<OutputItem>,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(Vec<ToolCallId>, bool), ()> {
        let mut saw_ignored = false;
        for (item_state, out_item) in self.items.iter_mut().zip(output) {
            if !item_state.done || item_state.incomplete {
                return Err(());
            }
            match out_item {
                OutputItem::Ignored { .. } => {
                    if !matches!(item_state.body, Body::Ignored) {
                        return Err(());
                    }
                    saw_ignored = true;
                }
                OutputItem::Known(item) => {
                    let item = *item;
                    if item_state.id != item.id {
                        return Err(());
                    }
                    match &mut item_state.body {
                        Body::Message { .. } => {
                            if item.kind != "message"
                                || item.status.as_deref().is_some_and(|s| s != "completed")
                                || !wire::valid_phase(item.phase.as_deref())
                            {
                                return Err(());
                            }
                            for snap in item.content.as_deref().unwrap_or_default() {
                                snap.text()?;
                            }
                            item_state.body.accept_snapshot(item);
                        }
                        Body::Tool {
                            call_id,
                            name,
                            emitted_bytes,
                            ..
                        } => {
                            if item.kind != "function_call"
                                || item.status.as_deref().is_some_and(|s| s != "completed")
                                || item.call_id.as_deref() != Some(call_id.as_str())
                                || item.name.as_deref() != Some(name.as_str())
                            {
                                return Err(());
                            }
                            emit_tool_args(
                                call_id,
                                emitted_bytes,
                                item.arguments.as_deref(),
                                pending,
                            );
                        }
                        Body::Reasoning { .. } => {
                            wire::validate_reasoning(&item)?;
                            item_state.body.accept_snapshot(item);
                        }
                        Body::WebSearch { .. } => {
                            wire::validate_web_search(&item)?;
                            item_state.body.accept_snapshot(item);
                            if let Body::WebSearch {
                                emitted_phase,
                                emitted_action,
                                native: Some(snapshot),
                                ..
                            } = &mut item_state.body
                            {
                                emit_web_search_update(
                                    &item_state.id,
                                    emitted_phase,
                                    emitted_action,
                                    snapshot.status.as_deref(),
                                    snapshot.action.as_deref(),
                                    pending,
                                )?;
                            }
                        }
                        Body::Ignored => return Err(()),
                    }
                }
            }
        }

        let tool_ids: Vec<_> = self
            .items
            .iter()
            .filter_map(|item| match &item.body {
                Body::Tool { call_id, .. } => Some(call_id.clone()),
                _ => None,
            })
            .collect();
        if self.refusal && !tool_ids.is_empty() {
            return Err(());
        }
        let has_native_item = self.items.iter().any(|item| {
            matches!(
                &item.body,
                Body::Reasoning {
                    native: Some(native),
                    ..
                } if native.encrypted_content.is_some()
            ) || matches!(
                &item.body,
                Body::WebSearch {
                    native: Some(_),
                    ..
                }
            )
        });
        let has_text = self.items.iter().any(|item| match &item.body {
            Body::Message { content, .. } => content.iter().any(|part| part.emitted),
            Body::Reasoning {
                summary, content, ..
            } => summary.iter().chain(content).any(|part| part.emitted),
            _ => false,
        });
        if !has_text && tool_ids.is_empty() && !has_native_item && !saw_ignored {
            return Err(());
        }
        Ok((tool_ids, self.refusal))
    }

    pub(super) fn take_replay(
        &mut self,
        format: &str,
        model: String,
        response_id: Option<String>,
        status: Option<String>,
        usage: Option<ProviderUsage>,
        incomplete_details: Option<IncompleteDetails>,
    ) -> Result<ProviderReplay, ()> {
        let items = std::mem::take(&mut self.items)
            .into_iter()
            .filter_map(|output| match output.body {
                Body::Message {
                    mut native,
                    content,
                } => {
                    for (part, snapshot) in
                        content.into_iter().zip(native.content.iter_mut().flatten())
                    {
                        if part.annotations.len() > snapshot.annotations.len() {
                            snapshot.annotations = part.annotations;
                        }
                    }
                    Some(ReplayItem::Message { item: native })
                }
                Body::Tool { call_id, name, .. } => Some(ReplayItem::FunctionCall {
                    id: output.id,
                    call_id: call_id.as_str().to_owned(),
                    name: name.as_str().to_owned(),
                }),
                Body::Reasoning {
                    native: Some(item), ..
                } => Some(ReplayItem::Reasoning { item }),
                Body::WebSearch {
                    native: Some(item), ..
                } => Some(ReplayItem::WebSearch { item }),
                Body::Reasoning { native: None, .. }
                | Body::WebSearch { native: None, .. }
                | Body::Ignored => None,
            })
            .collect();
        let replay = Replay {
            model,
            response_id,
            status,
            items,
            usage,
            incomplete_details,
            incomplete_tool_header: self.incomplete_tool_header.take(),
        };
        replay.into_provider_replay(format)
    }
}

pub(super) fn emit_tool_args(
    call_id: &ToolCallId,
    emitted_bytes: &mut usize,
    args: Option<&str>,
    pending: &mut VecDeque<ModelEvent>,
) {
    if *emitted_bytes == 0
        && let Some(args) = args
        && !args.is_empty()
    {
        *emitted_bytes = args.len();
        pending.push_back(ModelEvent::tool_call_arguments_delta(call_id.clone(), args));
    }
}

fn emit_web_search_update(
    id: &str,
    emitted_phase: &mut WebSearchPhase,
    emitted_action: &mut Option<WebSearchAction>,
    status: Option<&str>,
    action: Option<&wire::SearchAction>,
    pending: &mut VecDeque<ModelEvent>,
) -> Result<(), ()> {
    let phase = web_search_terminal_phase(status).ok_or(())?;
    let action = action.map(convert_search_action);
    if phase != *emitted_phase || action != *emitted_action {
        *emitted_phase = phase;
        *emitted_action = action.clone();
        pending.push_back(ModelEvent::WebSearchUpdate {
            id: id.to_owned(),
            phase,
            action,
        });
    }
    Ok(())
}
