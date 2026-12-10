use minicore_host_runtime::model::ProviderReplay;
use serde::{Deserialize, Serialize};

use super::wire::{Annotation, IncompleteDetails, Item, ProviderUsage};

pub(super) const FORMAT: &str = "minicore-host.openai-responses.v1";
pub(super) const PARTIAL_FORMAT: &str = "minicore-host.openai-responses.partial.v1";

/// Native Responses replay envelope referencing byte spans in Runtime's
/// canonical text while preserving opaque reasoning/web-search items verbatim.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replay {
    pub model: String,
    pub response_id: Option<String>,
    pub status: Option<String>,
    pub items: Vec<ReplayItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<ProviderUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_details: Option<IncompleteDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_tool_header: Option<Item>,
}

impl Replay {
    pub fn into_provider_replay(self, format: &str) -> Result<ProviderReplay, ()> {
        let payload = serde_json::to_value(self).map_err(|_| ())?;
        ProviderReplay::new(format, payload).map_err(|_| ())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ReplayItem {
    Message {
        id: String,
        phase: Option<String>,
        content: Vec<ReplayText>,
    },
    FunctionCall {
        id: String,
        call_id: String,
        name: String,
    },
    Reasoning {
        item: Item,
    },
    WebSearch {
        item: Item,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReplayText {
    pub kind: String,
    pub ranges: Vec<TextRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub annotations: Vec<Annotation>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TextRange {
    pub start: usize,
    pub end: usize,
}

/// Tracks UTF-8 byte offsets after Runtime's CRLF/control normalization without
/// buffering a second copy of the text or computing token-delta hashes.
#[derive(Default)]
pub(super) struct NormalizedSpan {
    pub bytes: usize,
    ended_with_cr: bool,
}

impl NormalizedSpan {
    pub fn push(&mut self, raw: &str) -> Result<TextRange, ()> {
        let start = self.bytes;
        if raw.is_empty() {
            return Ok(TextRange { start, end: start });
        }
        let value = if self.ended_with_cr {
            raw.strip_prefix('\n').unwrap_or(raw)
        } else {
            raw
        };
        self.ended_with_cr = raw.ends_with('\r');
        let mut chars = value.chars().peekable();
        while let Some(ch) = chars.next() {
            let len = if ch == '\r' {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                1
            } else if ch.is_control() && !matches!(ch, '\n' | '\t') {
                1
            } else {
                ch.len_utf8()
            };
            self.bytes = self.bytes.checked_add(len).ok_or(())?;
        }
        Ok(TextRange {
            start,
            end: self.bytes,
        })
    }
}

pub(super) fn append_range(ranges: &mut Vec<TextRange>, range: TextRange) {
    if range.start == range.end {
        return;
    }
    if let Some(previous) = ranges.last_mut()
        && previous.end == range.start
    {
        previous.end = range.end;
    } else {
        ranges.push(range);
    }
}
