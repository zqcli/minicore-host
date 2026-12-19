use std::collections::VecDeque;

use minicore_host_runtime::{
    ToolCallId,
    model::{ModelEvent, WebSearchPhase},
    tools::ToolName,
};

use super::{
    events::{
        Body, Output, Part, SearchProgress, convert_search_action, web_search_phase_advances,
    },
    finalize::emit_tool_args,
    wire::{self, Event, Item, OutputItem},
};

#[derive(Default)]
pub(super) struct Accumulator {
    pub(super) items: Vec<Output>,
    pub(super) incomplete_tool_header: Option<Item>,
    reasoning_source: Option<(usize, bool, usize)>,
    reasoning_ends_newline: bool,
    pub(super) refusal: bool,
}

impl Accumulator {
    pub(super) fn has_incomplete_tool_header(&self) -> bool {
        self.incomplete_tool_header.is_some()
    }

    pub(super) fn apply_event(
        &mut self,
        event: Event,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        match event.kind.as_str() {
            "response.output_item.added" => self.add_item(
                event.output_index.ok_or(())?,
                event.item.as_ref().ok_or(())?,
                pending,
            ),
            "response.output_item.done" => {
                let index = event.output_index.ok_or(())?;
                let item = event.item.ok_or(())?;
                self.finish_item(index, &item, pending)?;
                if let OutputItem::Known(item) = item {
                    self.items[index].body.accept_snapshot(*item);
                }
                Ok(())
            }
            "response.content_part.added"
            | "response.reasoning_summary_part.added"
            | "response.content_part.done"
            | "response.reasoning_summary_part.done"
            | "response.output_text.annotation.added"
            | "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed"
            | "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta"
            | "response.output_text.done"
            | "response.refusal.done"
            | "response.reasoning_text.done"
            | "response.reasoning_summary_text.done"
            | "response.function_call_arguments.delta"
            | "response.function_call_arguments.done" => {
                if self.is_ignored_item(&event) {
                    return Ok(());
                }
                let index = self.reference(&event)?;
                match event.kind.as_str() {
                    "response.content_part.added" => self.add_part(index, event, false, pending),
                    "response.reasoning_summary_part.added" => {
                        self.add_part(index, event, true, pending)
                    }
                    "response.content_part.done" => self.finish_part(index, event, false, pending),
                    "response.reasoning_summary_part.done" => {
                        self.finish_part(index, event, true, pending)
                    }
                    "response.output_text.annotation.added" => self.annotation_added(index, event),
                    "response.web_search_call.in_progress" => {
                        self.search_progress(index, SearchProgress::InProgress, pending)
                    }
                    "response.web_search_call.searching" => {
                        self.search_progress(index, SearchProgress::Searching, pending)
                    }
                    "response.web_search_call.completed" => {
                        self.search_progress(index, SearchProgress::Completed, pending)
                    }
                    "response.output_text.delta" => {
                        self.text_delta(index, &event, false, "output_text", pending)
                    }
                    "response.refusal.delta" => {
                        self.text_delta(index, &event, false, "refusal", pending)
                    }
                    "response.reasoning_text.delta" => {
                        self.text_delta(index, &event, false, "reasoning_text", pending)
                    }
                    "response.reasoning_summary_text.delta" => {
                        self.text_delta(index, &event, true, "summary_text", pending)
                    }
                    "response.output_text.done" => {
                        self.text_done(index, &event, false, "output_text", pending)
                    }
                    "response.refusal.done" => {
                        self.text_done(index, &event, false, "refusal", pending)
                    }
                    "response.reasoning_text.done" => {
                        self.text_done(index, &event, false, "reasoning_text", pending)
                    }
                    "response.reasoning_summary_text.done" => {
                        self.text_done(index, &event, true, "summary_text", pending)
                    }
                    "response.function_call_arguments.delta" => {
                        self.arguments_event(index, &event, false, pending)
                    }
                    "response.function_call_arguments.done" => {
                        self.arguments_event(index, &event, true, pending)
                    }
                    _ => unreachable!("matched known sub-event"),
                }
            }
            _ => Ok(()),
        }
    }

    pub(super) fn add_item(
        &mut self,
        index: usize,
        output_item: &OutputItem,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        if index != self.items.len() {
            return Err(());
        }
        match output_item {
            OutputItem::Ignored { id } => {
                self.items.push(Output {
                    id: id.clone().unwrap_or_default(),
                    done: false,
                    incomplete: false,
                    body: Body::Ignored,
                });
                Ok(())
            }
            OutputItem::Known(item) => {
                let item = item.as_ref();
                self.add_known(item, pending).inspect_err(|_| {
                    if item.kind == "function_call" {
                        self.incomplete_tool_header = Some(item.clone());
                    }
                })
            }
        }
    }

    fn add_known(&mut self, item: &Item, pending: &mut VecDeque<ModelEvent>) -> Result<(), ()> {
        if !wire::valid_id(&item.id)
            || self
                .items
                .iter()
                .any(|output| !output.id.is_empty() && output.id == item.id)
        {
            return Err(());
        }
        let body = match item.kind.as_str() {
            "message" => {
                if item.role.as_deref().is_some_and(|role| role != "assistant")
                    || !wire::valid_phase(item.phase.as_deref())
                {
                    return Err(());
                }
                Body::Message {
                    content: Vec::new(),
                    native: Item {
                        role: Some("assistant".into()),
                        content: Some(Vec::new()),
                        kind: item.kind.clone(),
                        id: item.id.clone(),
                        status: item.status.clone(),
                        phase: item.phase.clone(),
                        summary: None,
                        encrypted_content: None,
                        call_id: None,
                        name: None,
                        arguments: None,
                        action: None,
                    },
                }
            }
            "reasoning" => Body::Reasoning {
                summary: Vec::new(),
                content: Vec::new(),
                native: None,
            },
            "function_call" => {
                let call_id =
                    ToolCallId::new(item.call_id.as_deref().ok_or(())?).map_err(|_| ())?;
                let name: ToolName = item.name.as_deref().ok_or(())?.parse().map_err(|_| ())?;
                if self.items.iter().any(|output| {
                    matches!(
                        &output.body,
                        Body::Tool { call_id: previous, .. } if previous == &call_id
                    )
                }) {
                    return Err(());
                }
                let initial = item.arguments.as_deref().unwrap_or("");
                pending.push_back(ModelEvent::ToolCallStart {
                    tool_call_id: call_id.clone(),
                    tool_name: name.clone(),
                });
                let mut arguments_emitted = false;
                emit_tool_args(&call_id, &mut arguments_emitted, Some(initial), pending);
                Body::Tool {
                    call_id,
                    name,
                    arguments_emitted,
                    arguments_done: false,
                }
            }
            "web_search_call" => {
                wire::validate_web_search_structure(item)?;
                let initial_phase = match item.status.as_deref() {
                    Some("searching") => WebSearchPhase::Searching,
                    _ => WebSearchPhase::InProgress,
                };
                let initial_action = item.action.as_deref().map(convert_search_action);
                pending.push_back(ModelEvent::WebSearchUpdate {
                    id: item.id.clone(),
                    phase: initial_phase,
                    action: initial_action.clone(),
                });
                Body::WebSearch {
                    progress: None,
                    emitted_phase: initial_phase,
                    emitted_action: initial_action,
                    native: None,
                }
            }
            _ => Body::Ignored,
        };
        self.items.push(Output {
            id: item.id.clone(),
            done: false,
            incomplete: false,
            body,
        });
        Ok(())
    }

    fn is_ignored_item(&self, event: &Event) -> bool {
        event
            .output_index
            .and_then(|idx| self.items.get(idx))
            .is_some_and(|output| matches!(output.body, Body::Ignored))
    }

    fn reference(&self, event: &Event) -> Result<usize, ()> {
        let index = event.output_index.ok_or(())?;
        let output = self.items.get(index).ok_or(())?;
        if output.done || event.item_id.as_deref() != Some(output.id.as_str()) {
            return Err(());
        }
        Ok(index)
    }

    fn search_progress(
        &mut self,
        index: usize,
        next: SearchProgress,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let id = self.items[index].id.clone();
        let Body::WebSearch {
            progress,
            emitted_phase,
            ..
        } = &mut self.items[index].body
        else {
            return Err(());
        };
        if progress.is_some_and(|previous| previous >= next) {
            return Err(());
        }
        *progress = Some(next);
        let phase = match next {
            SearchProgress::InProgress => WebSearchPhase::InProgress,
            SearchProgress::Searching => WebSearchPhase::Searching,
            SearchProgress::Completed => WebSearchPhase::Completed,
        };
        if web_search_phase_advances(*emitted_phase, phase) {
            *emitted_phase = phase;
            pending.push_back(ModelEvent::WebSearchUpdate {
                id,
                phase,
                action: None,
            });
        }
        Ok(())
    }

    pub(super) fn parts(&mut self, index: usize, summary: bool) -> Result<&mut Vec<Part>, ()> {
        match &mut self.items.get_mut(index).ok_or(())?.body {
            Body::Message { content, .. } if !summary => Ok(content),
            Body::Reasoning { summary: parts, .. } if summary => Ok(parts),
            Body::Reasoning { content, .. } => Ok(content),
            _ => Err(()),
        }
    }

    fn part_index(event: &Event, summary: bool) -> Result<usize, ()> {
        if summary {
            if event.content_index.is_some() {
                return Err(());
            }
            event.summary_index.ok_or(())
        } else {
            if event.summary_index.is_some() {
                return Err(());
            }
            event.content_index.ok_or(())
        }
    }

    fn add_part(
        &mut self,
        index: usize,
        event: Event,
        summary: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let part_index = Self::part_index(&event, summary)?;
        let part = event.part.ok_or(())?;
        let text = part.text()?;
        let expected = match (&self.items[index].body, summary) {
            (Body::Message { .. }, false)
                if matches!(part.kind.as_str(), "output_text" | "refusal") =>
            {
                part.kind.as_str()
            }
            (Body::Reasoning { .. }, false) => "reasoning_text",
            (Body::Reasoning { .. }, true) => "summary_text",
            _ => return Err(()),
        };
        if part.kind != expected {
            return Err(());
        }
        let parts = self.parts(index, summary)?;
        if part_index != parts.len() || parts.last().is_some_and(|p| !p.done) {
            return Err(());
        }
        parts.push(Part::new(part.kind.clone()));
        self.append_text(index, part_index, summary, text, pending)?;
        self.parts(index, summary)?[part_index].annotations = part.annotations;
        Ok(())
    }

    fn annotation_added(&mut self, index: usize, event: Event) -> Result<(), ()> {
        let part_index = Self::part_index(&event, false)?;
        let part = self.parts(index, false)?.get_mut(part_index).ok_or(())?;
        let annotation = event.annotation.ok_or(())?;
        if part.kind != "output_text" || part.done || !annotation.valid() {
            return Err(());
        }
        match event.annotation_index {
            Some(idx) if idx == part.annotations.len() => part.annotations.push(annotation),
            Some(idx) if idx < part.annotations.len() => {
                if part.annotations[idx] != annotation {
                    return Err(());
                }
            }
            None => part.annotations.push(annotation),
            _ => return Err(()),
        }
        Ok(())
    }

    pub(super) fn append_text(
        &mut self,
        index: usize,
        part_index: usize,
        summary: bool,
        value: &str,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let reasoning = matches!(self.items[index].body, Body::Reasoning { .. });
        let part = self.parts(index, summary)?.get_mut(part_index).ok_or(())?;
        if part.done || part.text_done {
            return Err(());
        }
        let refusal = part.kind == "refusal";
        if !value.is_empty() {
            part.emitted = true;
        }
        if reasoning && !value.is_empty() {
            let source = (index, summary, part_index);
            if self
                .reasoning_source
                .is_some_and(|previous| previous != source)
                && !self.reasoning_ends_newline
                && !value.starts_with(['\n', '\r'])
            {
                pending.push_back(ModelEvent::reasoning_delta("\n"));
            }
            self.reasoning_source = Some(source);
            self.reasoning_ends_newline = value.ends_with(['\n', '\r']);
        } else if !reasoning {
            let Body::Message { native, .. } = &mut self.items[index].body else {
                return Err(());
            };
            let content = native.content.get_or_insert_with(Vec::new);
            if part_index == content.len() {
                content.push(wire::Content {
                    kind: if refusal { "refusal" } else { "output_text" }.into(),
                    text: (!refusal).then(String::new),
                    refusal: refusal.then(String::new),
                    annotations: Vec::new(),
                });
            }
            let part = content.get_mut(part_index).ok_or(())?;
            let text = if refusal {
                &mut part.refusal
            } else {
                &mut part.text
            };
            text.as_mut().ok_or(())?.push_str(value);
        }
        self.refusal |= refusal && !value.is_empty();
        if !value.is_empty() {
            pending.push_back(if reasoning {
                ModelEvent::reasoning_delta(value)
            } else {
                ModelEvent::text_delta(value)
            });
        }
        Ok(())
    }

    fn text_delta(
        &mut self,
        index: usize,
        event: &Event,
        summary: bool,
        kind: &str,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let part_index = Self::part_index(event, summary)?;
        if self.parts(index, summary)?.get(part_index).ok_or(())?.kind != kind {
            return Err(());
        }
        self.append_text(
            index,
            part_index,
            summary,
            event.delta.as_deref().ok_or(())?,
            pending,
        )
    }

    fn text_done(
        &mut self,
        index: usize,
        event: &Event,
        summary: bool,
        kind: &str,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let part_index = Self::part_index(event, summary)?;
        let value = if kind == "refusal" {
            event.refusal.as_deref()
        } else {
            event.text.as_deref()
        }
        .ok_or(())?;
        let needs_emit = {
            let part = self.parts(index, summary)?.get(part_index).ok_or(())?;
            if part.done || part.text_done || part.kind != kind {
                return Err(());
            }
            !part.emitted && !value.is_empty()
        };
        if needs_emit {
            self.append_text(index, part_index, summary, value, pending)?;
        }
        self.parts(index, summary)?[part_index].text_done = true;
        Ok(())
    }

    fn finish_part(
        &mut self,
        index: usize,
        event: Event,
        summary: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let part_index = Self::part_index(&event, summary)?;
        let snapshot = event.part.ok_or(())?;
        let snap_text = snapshot.text()?;
        let needs_emit = {
            let part = self.parts(index, summary)?.get(part_index).ok_or(())?;
            if part.done || part.kind != snapshot.kind {
                return Err(());
            }
            !part.emitted && !snap_text.is_empty()
        };
        if needs_emit {
            self.append_text(index, part_index, summary, snap_text, pending)?;
        }
        let part = &mut self.parts(index, summary)?[part_index];
        part.enrich_annotations(snapshot.annotations);
        part.text_done = true;
        part.done = true;
        Ok(())
    }

    fn arguments_event(
        &mut self,
        index: usize,
        event: &Event,
        done: bool,
        pending: &mut VecDeque<ModelEvent>,
    ) -> Result<(), ()> {
        let Body::Tool {
            call_id,
            arguments_emitted,
            arguments_done,
            ..
        } = &mut self.items[index].body
        else {
            return Err(());
        };
        if *arguments_done {
            return Err(());
        }
        if done {
            let complete = event.arguments.as_deref().ok_or(())?;
            emit_tool_args(call_id, arguments_emitted, Some(complete), pending);
            *arguments_done = true;
        } else {
            let value = event.delta.as_deref().ok_or(())?;
            if !value.is_empty() {
                *arguments_emitted = true;
                pending.push_back(ModelEvent::tool_call_arguments_delta(
                    call_id.clone(),
                    value,
                ));
            }
        }
        Ok(())
    }
}
