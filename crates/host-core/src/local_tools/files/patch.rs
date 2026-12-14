//! One text grammar shared by the approval policy and the file worker.
use super::{Failure, validate_path_str};
use crate::local_tools::check;
use crate::workspace::FileSnapshot;
use minicore_host_runtime::tools::ToolContext;
use std::collections::HashMap;

pub(crate) struct FilePatch<'a> {
    pub(crate) path: &'a str,
    change: Change<'a>,
}

enum Change<'a> {
    Add(String),
    Update(Vec<Hunk<'a>>),
    Delete,
}

struct Hunk<'a> {
    anchor: Option<&'a str>,
    body: Vec<&'a str>,
    eof: bool,
}

pub(crate) fn parse_patch(patch: &str) -> Result<Vec<FilePatch<'_>>, &'static str> {
    if patch.contains('\0') {
        return Err("patch must not contain NUL bytes");
    }
    let mut lines = patch.lines();
    if lines.next() != Some("*** Begin Patch") || lines.next_back() != Some("*** End Patch") {
        return Err("expected *** Begin Patch and *** End Patch lines");
    }
    let mut lines = lines.peekable();
    let mut files = Vec::new();
    while let Some(header) = lines.next() {
        let (path, change) = if let Some(path) = header.strip_prefix("*** Add File: ") {
            let mut text = String::new();
            while let Some(line) = lines.next_if(|line| line.starts_with('+')) {
                text.push_str(&line[1..]);
                text.push('\n');
            }
            (path, Change::Add(text))
        } else if let Some(path) = header.strip_prefix("*** Delete File: ") {
            (path, Change::Delete)
        } else if let Some(path) = header.strip_prefix("*** Update File: ") {
            let mut hunks = Vec::new();
            while let Some(header) = lines.next_if(|line| line.starts_with("@@")) {
                let anchor = match header {
                    "@@" => None,
                    _ => Some(header.strip_prefix("@@ ").ok_or("invalid @@ header")?),
                };
                let mut body = Vec::new();
                while let Some(line) = lines.next_if(|line| line.starts_with([' ', '+', '-'])) {
                    body.push(line);
                }
                if !body.iter().any(|line| line.starts_with(['+', '-'])) {
                    return Err("an update hunk requires at least one + or - line");
                }
                let eof = lines.next_if_eq(&"*** End of File").is_some();
                hunks.push(Hunk { anchor, body, eof });
                if eof {
                    break;
                }
            }
            if hunks.is_empty() {
                return Err("expected @@ after *** Update File");
            }
            (path, Change::Update(hunks))
        } else {
            return Err("expected *** Add File, *** Update File or *** Delete File");
        };
        validate_path_str(path, false)?;
        if path.trim() != path || path.chars().any(char::is_control) {
            return Err("patch paths cannot contain control characters or surrounding whitespace");
        }
        files.push(FilePatch { path, change });
    }
    if files.is_empty() {
        return Err("patch contains no files");
    }
    Ok(files)
}

impl FilePatch<'_> {
    pub(crate) fn operation(&self) -> &'static str {
        match self.change {
            Change::Add(_) => "Add",
            Change::Update(_) => "Update",
            Change::Delete => "Delete",
        }
    }

    pub(crate) fn is_delete(&self) -> bool {
        matches!(self.change, Change::Delete)
    }

    pub(super) fn replacement(
        self,
        before: &FileSnapshot,
        context: &ToolContext,
    ) -> Result<Option<Vec<u8>>, Failure> {
        if let Change::Add(text) = self.change {
            if !matches!(before, FileSnapshot::Missing) {
                return Err(Failure::Conflict("add target already exists"));
            }
            return Ok(Some(text.into_bytes()));
        }
        let FileSnapshot::Content(bytes) = before else {
            return Err(Failure::Conflict("update or delete target does not exist"));
        };
        let source = std::str::from_utf8(bytes)
            .map_err(|_| Failure::Invalid("patch target is not UTF-8"))?;
        if source.contains('\0') {
            return Err(Failure::Invalid("patch target is binary"));
        }
        let Change::Update(hunks) = self.change else {
            return Ok(None);
        };
        update(source, hunks, context).map(|text| Some(text.into_bytes()))
    }
}

fn unique(mut positions: impl Iterator<Item = usize>) -> Result<usize, Failure> {
    let first = positions
        .next()
        .ok_or(Failure::Conflict("no exact match; read the file again"))?;
    if positions.next().is_some() {
        return Err(Failure::Conflict("ambiguous match; include more context"));
    }
    Ok(first)
}

// Locate all hunks in the original, never in text inserted by a previous hunk.
// Index by full line so a large patch need not rescan the file for each hunk.
fn update(source: &str, hunks: Vec<Hunk<'_>>, context: &ToolContext) -> Result<String, Failure> {
    let mut positions = HashMap::<&str, Vec<usize>>::new();
    let lines: Vec<_> = source
        .lines()
        .enumerate()
        .map(|(i, text)| {
            positions.entry(text).or_default().push(i);
            text
        })
        .collect();
    let candidates = |line: &str, from: usize| {
        let indices = positions.get(line).map(Vec::as_slice).unwrap_or_default();
        indices[indices.partition_point(|i| *i < from)..]
            .iter()
            .copied()
    };
    let original: Vec<_> = source.split_inclusive('\n').collect();
    let eol = if source
        .split_once('\n')
        .is_some_and(|(line, _)| line.ends_with('\r'))
    {
        "\r\n"
    } else {
        "\n"
    };
    let mut output = String::with_capacity(source.len());
    let mut cursor = 0;
    for hunk in hunks {
        check(context)?;
        let from = match hunk.anchor {
            Some(anchor) => unique(candidates(anchor, cursor))? + 1,
            None => cursor,
        };
        let old: Vec<_> = hunk
            .body
            .iter()
            .filter(|line| !line.starts_with('+'))
            .map(|line| &line[1..])
            .collect();
        let start = if let Some(first) = old.first() {
            unique(candidates(first, from).filter(|i| {
                let end = *i + old.len();
                (!hunk.eof || end == lines.len()) && lines.get(*i..end) == Some(old.as_slice())
            }))?
        } else if hunk.eof {
            lines.len()
        } else if hunk.anchor.is_some() {
            from
        } else {
            return Err(Failure::Invalid(
                "insertion needs context, an anchor or *** End of File",
            ));
        };
        for line in &original[cursor..start] {
            output.push_str(line);
        }
        cursor = start;
        for line in hunk.body {
            if let Some(added) = line.strip_prefix('+') {
                if !output.is_empty() && !output.ends_with('\n') {
                    output.push_str(eol);
                }
                output.push_str(added);
                output.push_str(eol);
            } else {
                if line.starts_with(' ') {
                    output.push_str(original[cursor]);
                }
                cursor += 1;
            }
        }
    }
    for line in &original[cursor..] {
        output.push_str(line);
    }
    if !source.is_empty() && !source.ends_with('\n') && output.ends_with('\n') {
        output.pop();
        if output.ends_with('\r') {
            output.pop();
        }
    }
    Ok(output)
}
