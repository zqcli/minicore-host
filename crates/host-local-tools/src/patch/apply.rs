use super::codex::{CODEX_BEGIN_PATCH, parse_and_resolve_codex_patch};
use super::unified::{parse_unified_patch, strip_transport_ending};
use minicore_host_runtime::tools::{ToolContext, ToolError};

use crate::check;

#[derive(Debug)]
pub(crate) enum PatchError {
    Invalid(&'static str),
    Conflict(&'static str),
    Control(ToolError),
}

impl From<ToolError> for PatchError {
    fn from(error: ToolError) -> Self {
        Self::Control(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LineEnding {
    None,
    Lf,
    Crlf,
}

impl LineEnding {
    const fn as_str(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Lf => "\n",
            Self::Crlf => "\r\n",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct SourceLine<'a> {
    pub(super) text: &'a str,
    pub(super) ending: LineEnding,
}

#[derive(Clone, Copy)]
pub(super) enum PatchLineKind {
    Context,
    Remove,
    Add,
}

#[derive(Clone, Copy)]
pub(super) struct PatchContent<'a> {
    pub(super) kind: PatchLineKind,
    pub(super) text: &'a str,
    pub(super) old_no_newline: bool,
    pub(super) new_no_newline: bool,
    pub(super) context_new_ending: Option<LineEnding>,
}

#[derive(Clone, Copy)]
pub(super) struct HunkRange {
    pub(super) index: usize,
    pub(super) count: usize,
    pub(super) end: usize,
}

pub(super) struct ResolvedHunk<'a> {
    pub(super) old: HunkRange,
    pub(super) new: HunkRange,
    pub(super) contents: Vec<PatchContent<'a>>,
}

struct ResultBuilder {
    value: String,
    line_count: usize,
    previous_had_no_newline: bool,
}

impl ResultBuilder {
    fn new(source_len: usize) -> Self {
        Self {
            value: String::with_capacity(source_len),
            line_count: 0,
            previous_had_no_newline: false,
        }
    }

    fn append(&mut self, text: &str, ending: LineEnding) -> Result<(), PatchError> {
        if self.previous_had_no_newline {
            return Err(PatchError::Conflict(
                "patch appends content after a line marked with no trailing newline",
            ));
        }
        self.value.push_str(text);
        self.value.push_str(ending.as_str());
        self.line_count = add(self.line_count, 1)?;
        self.previous_had_no_newline = ending == LineEnding::None;
        Ok(())
    }
}

pub(crate) fn apply_single_file_patch(
    path: &str,
    source: &str,
    patch: &str,
    context: &ToolContext,
) -> Result<String, PatchError> {
    check(context)?;
    let first = patch
        .split_inclusive('\n')
        .next()
        .ok_or(PatchError::Invalid("patch is empty"))?;
    let source_lines = split_source_lines(source, context)?;
    let hunks = if strip_transport_ending(first) == CODEX_BEGIN_PATCH {
        parse_and_resolve_codex_patch(path, patch, &source_lines, context)?
    } else {
        parse_unified_patch(path, patch, context)?
    };
    apply_resolved_hunks(source, &source_lines, &hunks, context)
}

fn apply_resolved_hunks(
    source: &str,
    source_lines: &[SourceLine<'_>],
    hunks: &[ResolvedHunk<'_>],
    context: &ToolContext,
) -> Result<String, PatchError> {
    let preferred_ending = preferred_line_ending(source_lines, context)?;
    let mut source_cursor = 0usize;
    let mut builder = ResultBuilder::new(source.len());
    let mut previous_old_end = 0usize;
    let mut previous_new_end = 0usize;

    for hunk in hunks {
        check(context)?;
        if hunk.old.index < previous_old_end || hunk.new.index < previous_new_end {
            return Err(PatchError::Invalid(
                "patch hunks overlap or are out of order",
            ));
        }
        previous_old_end = hunk.old.end;
        previous_new_end = hunk.new.end;
        while source_cursor < hunk.old.index {
            check(context)?;
            append_source_line(source_lines, &mut source_cursor, &mut builder)?;
        }
        if source_cursor != hunk.old.index || builder.line_count != hunk.new.index {
            return Err(PatchError::Conflict(
                "patch contents or positions do not match the existing file",
            ));
        }
        for content in hunk.contents.iter().copied() {
            check(context)?;
            apply_patch_content(
                content,
                source_lines,
                &mut source_cursor,
                &mut builder,
                preferred_ending,
            )?;
        }
        if source_cursor != hunk.old.end || builder.line_count != hunk.new.end {
            return Err(PatchError::Conflict(
                "patch contents or positions do not match the existing file",
            ));
        }
    }
    while source_cursor < source_lines.len() {
        check(context)?;
        append_source_line(source_lines, &mut source_cursor, &mut builder)?;
    }
    if source_cursor != source_lines.len() {
        return Err(PatchError::Control(ToolError::internal(
            "patch applier cursor did not reach end of source",
        )));
    }
    Ok(builder.value)
}

fn split_source_lines<'a>(
    source: &'a str,
    context: &ToolContext,
) -> Result<Vec<SourceLine<'a>>, PatchError> {
    let bytes = source.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0usize;
    for (index, byte) in bytes.iter().copied().enumerate() {
        if index % (64 * 1024) == 0 {
            check(context)?;
        }
        if byte != b'\n' {
            continue;
        }
        let (text_end, ending) = if index > start && bytes[index - 1] == b'\r' {
            (index - 1, LineEnding::Crlf)
        } else {
            (index, LineEnding::Lf)
        };
        lines.push(SourceLine {
            text: &source[start..text_end],
            ending,
        });
        start = index + 1;
    }
    if start < source.len() {
        lines.push(SourceLine {
            text: &source[start..],
            ending: LineEnding::None,
        });
    }
    Ok(lines)
}

pub(super) fn preferred_line_ending(
    lines: &[SourceLine<'_>],
    context: &ToolContext,
) -> Result<LineEnding, PatchError> {
    let mut lf = 0usize;
    let mut crlf = 0usize;
    let mut first = None;
    for line in lines {
        check(context)?;
        match line.ending {
            LineEnding::Lf => {
                lf = lf.saturating_add(1);
                first.get_or_insert(LineEnding::Lf);
            }
            LineEnding::Crlf => {
                crlf = crlf.saturating_add(1);
                first.get_or_insert(LineEnding::Crlf);
            }
            LineEnding::None => {}
        }
    }
    Ok(match crlf.cmp(&lf) {
        std::cmp::Ordering::Greater => LineEnding::Crlf,
        std::cmp::Ordering::Less => LineEnding::Lf,
        std::cmp::Ordering::Equal => first.unwrap_or(LineEnding::Lf),
    })
}

fn append_source_line(
    source: &[SourceLine<'_>],
    cursor: &mut usize,
    builder: &mut ResultBuilder,
) -> Result<(), PatchError> {
    let line = *source.get(*cursor).ok_or(PatchError::Conflict(
        "patch references line past end of file",
    ))?;
    builder.append(line.text, line.ending)?;
    *cursor = cursor.checked_add(1).ok_or_else(|| {
        PatchError::Control(ToolError::internal("patch source line cursor overflow"))
    })?;
    Ok(())
}

fn apply_patch_content(
    content: PatchContent<'_>,
    source: &[SourceLine<'_>],
    cursor: &mut usize,
    builder: &mut ResultBuilder,
    preferred_ending: LineEnding,
) -> Result<(), PatchError> {
    match content.kind {
        PatchLineKind::Context => {
            let line = matching_source_line(content, source, *cursor)?;
            let ending = content.context_new_ending.unwrap_or(line.ending);
            builder.append(line.text, ending)?;
            *cursor = cursor.checked_add(1).ok_or_else(|| {
                PatchError::Control(ToolError::internal("patch context line cursor overflow"))
            })?;
        }
        PatchLineKind::Remove => {
            matching_source_line(content, source, *cursor)?;
            *cursor = cursor.checked_add(1).ok_or_else(|| {
                PatchError::Control(ToolError::internal("patch removal line cursor overflow"))
            })?;
        }
        PatchLineKind::Add => {
            let ending = if content.new_no_newline {
                LineEnding::None
            } else {
                preferred_ending
            };
            builder.append(content.text, ending)?;
        }
    }
    Ok(())
}

fn matching_source_line<'a>(
    content: PatchContent<'_>,
    source: &'a [SourceLine<'a>],
    cursor: usize,
) -> Result<SourceLine<'a>, PatchError> {
    let line = *source.get(cursor).ok_or(PatchError::Conflict(
        "patch contents or positions do not match the existing file",
    ))?;
    let has_no_newline = line.ending == LineEnding::None;
    if line.text != content.text || has_no_newline != content.old_no_newline {
        return Err(PatchError::Conflict(
            "patch contents or positions do not match the existing file",
        ));
    }
    Ok(line)
}

pub(super) fn add(left: usize, right: usize) -> Result<usize, PatchError> {
    left.checked_add(right)
        .ok_or(PatchError::Invalid("patch line number overflow"))
}
pub(super) fn sub(left: usize, right: usize) -> Result<usize, PatchError> {
    left.checked_sub(right)
        .ok_or(PatchError::Invalid("patch line number underflow"))
}
impl PatchLineKind {
    pub(super) fn delta(self) -> (usize, usize) {
        match self {
            Self::Context => (1, 1),
            Self::Remove => (1, 0),
            Self::Add => (0, 1),
        }
    }
}
