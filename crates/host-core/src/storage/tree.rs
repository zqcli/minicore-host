//! Append-only conversation routes. Positions refer to the authoritative native
//! journal, while the browsing index holds only bounded message previews.
use crate::storage::{HistoryEntry, HistoryProblem, HistoryRecord};
use crate::{SessionTreeData, SessionTreeNode, SessionTreeNodeKind as Kind};
use minicore_host_protocol::{SessionTreeAnchor as Anchor, TurnId, TurnOutcome};
use minicore_host_runtime::{HistoryItem, model::AssistantPart};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default)]
struct TurnBoundary {
    prompt: Option<usize>,
    tip: Option<usize>,
    reply: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct HistoryTree {
    // Physical position, runnable end (including an adjacent successful terminal), preview.
    nodes: Vec<(usize, usize, SessionTreeNode)>,
    turns: BTreeMap<TurnId, TurnBoundary>,
    previous: Vec<Option<usize>>,
    depths: Vec<usize>,
    route: Vec<usize>,
    tip: Option<usize>,
    selected: Option<usize>,
    settled: Option<TurnId>,
    generation: u64,
}

impl HistoryTree {
    pub fn from_records(records: &[HistoryRecord]) -> Result<Self, HistoryProblem> {
        let mut tree = Self::default();
        for record in records {
            tree.push_index(&record.entry, false)?;
        }
        tree.route = tree.path(tree.tip);
        Ok(tree)
    }

    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn selected(&self) -> Option<&Anchor> {
        self.selected.map(|i| &self.nodes[i].2.anchor)
    }

    fn copy_anchor(&self) -> Option<Anchor> {
        if let Some(turn) = &self.settled {
            return Some(Anchor::Turn(turn.clone()));
        }
        let mut cursor = self.tip;
        while let Some(i) = self.nearest_node(cursor) {
            let (position, _, node) = &self.nodes[i];
            if node.kind.selectable() {
                return Some(node.anchor.clone());
            }
            cursor = self.previous[*position];
        }
        None
    }

    pub fn selected_offset(&self) -> Option<u64> {
        self.selected.map(|i| i as u64)
    }

    pub fn index_nodes(&self, start: usize, end: usize) -> Vec<SessionTreeNode> {
        self.nodes[start..end]
            .iter()
            .map(|(_, _, node)| node.clone())
            .collect()
    }

    pub(crate) fn page(
        &self,
        request: minicore_host_protocol::SessionTreeRequest,
    ) -> SessionTreeData {
        let total = self.len() as u64;
        let range = crate::session_tree::page_range(request, self.selected_offset(), total);
        SessionTreeData::page(
            self.selected().cloned(),
            self.copy_anchor(),
            range.start,
            total,
            self.index_nodes(range.start as usize, range.end as usize),
        )
    }

    pub fn write_index(
        &self,
        store: &crate::storage::SessionStore,
        source: crate::storage::TreeIndexSource,
        records_len: u64,
    ) -> Result<bool, crate::storage::StorageError> {
        self.write_index_from(store, source, records_len, 0)
    }

    pub(crate) fn write_index_from(
        &self,
        store: &crate::storage::SessionStore,
        source: crate::storage::TreeIndexSource,
        records_len: u64,
        old_count: usize,
    ) -> Result<bool, crate::storage::StorageError> {
        let page = crate::storage::TREE_INDEX_PAGE_SIZE as usize;
        if old_count != self.len() {
            for start in (old_count / page * page..self.len()).step_by(page) {
                let end = (start + page).min(self.len());
                store.write_tree_page((start / page) as u64, &self.index_nodes(start, end))?;
            }
        }
        store.publish_tree_index(&crate::storage::TreeIndexMeta {
            source,
            records_len,
            total_nodes: self.len() as u64,
            selected: self.selected().cloned(),
            copy_anchor: self.copy_anchor(),
            selected_offset: self.selected_offset(),
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn route(&self) -> &[usize] {
        &self.route
    }
    pub fn position(&self, physical: usize) -> usize {
        self.depths[physical]
    }

    fn lookup(&self, position: usize) -> Option<usize> {
        self.nodes
            .binary_search_by_key(&position, |(pos, _, _)| *pos)
            .ok()
    }

    fn nearest_node(&self, mut cursor: Option<usize>) -> Option<usize> {
        while let Some(position) = cursor {
            if let Some(i) = self.lookup(position) {
                return Some(i);
            }
            cursor = self.previous[position];
        }
        None
    }

    fn message_cut(&self, position: u64) -> Result<(Option<usize>, Option<usize>), HistoryProblem> {
        let position = usize::try_from(position).map_err(|_| bad("invalid tree position"))?;
        let node = self.lookup(position).map(|i| &self.nodes[i]);
        match node.map(|(_, tip, n)| (n.kind, *tip)) {
            Some((Kind::User, _)) => Ok((self.previous[position], Some(position))),
            Some((Kind::Assistant | Kind::Completed, tip)) => Ok((Some(tip), None)),
            _ => Err(bad("tree anchor is not a selectable message")),
        }
    }

    pub(crate) fn selection_entry(
        &self,
        anchor: Option<&Anchor>,
        edit_prompt: bool,
    ) -> Result<(HistoryEntry, Option<usize>), HistoryProblem> {
        match anchor {
            Some(Anchor::Message(position)) => {
                let (_, prompt) = self.message_cut(*position)?;
                if edit_prompt && prompt.is_none() {
                    return Err(bad("tree anchor is not a user message"));
                }
                Ok((
                    HistoryEntry::TreeMessageSelected {
                        position: *position,
                    },
                    prompt.filter(|_| edit_prompt),
                ))
            }
            Some(Anchor::Turn(id)) if edit_prompt => {
                let prompt = self
                    .turns
                    .get(id)
                    .and_then(|b| b.prompt)
                    .ok_or_else(|| bad("tree anchor is not a user message"))?;
                Ok((
                    HistoryEntry::TreeMessageSelected {
                        position: prompt as u64,
                    },
                    Some(prompt),
                ))
            }
            Some(Anchor::Turn(id)) => {
                self.turn_tip(id)?;
                Ok((
                    HistoryEntry::TreeSelected {
                        turn_id: Some(id.clone()),
                    },
                    None,
                ))
            }
            None if !edit_prompt => Ok((HistoryEntry::TreeSelected { turn_id: None }, None)),
            None => Err(bad("tree anchor is not a user message")),
        }
    }

    fn turn_tip(&self, id: &TurnId) -> Result<usize, HistoryProblem> {
        self.turns
            .get(id)
            .and_then(|b| b.tip)
            .ok_or_else(|| bad("tree anchor is not a completed Turn"))
    }

    pub(crate) fn route_to(
        &self,
        anchor: Option<&Anchor>,
    ) -> Result<(Vec<usize>, Option<usize>), HistoryProblem> {
        let (tip, draft) = match anchor {
            Some(Anchor::Message(position)) => self.message_cut(*position)?,
            Some(Anchor::Turn(id)) => (Some(self.turn_tip(id)?), None),
            None => (None, None),
        };
        Ok((self.path(tip), draft))
    }

    fn path(&self, mut cursor: Option<usize>) -> Vec<usize> {
        let mut route = Vec::new();
        while let Some(index) = cursor {
            route.push(index);
            cursor = self.previous[index];
        }
        route.reverse();
        route
    }

    pub fn push(&mut self, entry: &HistoryEntry) -> Result<(), HistoryProblem> {
        self.push_index(entry, true)
    }

    fn push_index(
        &mut self,
        entry: &HistoryEntry,
        materialize: bool,
    ) -> Result<(), HistoryProblem> {
        let index = self.previous.len();
        match entry {
            HistoryEntry::UtilityUsage => {
                self.previous.push(None);
                self.depths.push(0);
                return Ok(());
            }
            HistoryEntry::TreeSelected { turn_id } => {
                self.tip = turn_id.as_ref().map(|id| self.turn_tip(id)).transpose()?;
                self.settled = turn_id.clone();
            }
            HistoryEntry::TreeMessageSelected { position } => {
                self.tip = self.message_cut(*position)?.0;
                self.settled = None;
            }
            _ => {
                self.append(entry, index, materialize);
                return Ok(());
            }
        }
        self.selected = self.nearest_node(self.tip);
        if materialize {
            self.route = self.path(self.tip);
        }
        self.previous.push(None);
        self.depths.push(0);
        self.generation = index as u64 + 1;
        Ok(())
    }

    fn append(&mut self, entry: &HistoryEntry, index: usize, materialize: bool) {
        let physical_parent = self.tip;
        self.previous.push(physical_parent);
        self.depths
            .push(physical_parent.map_or(0, |i| self.depths[i] + 1));
        self.tip = Some(index);
        if materialize {
            self.route.push(index);
        }

        let settled = self.settled.take();
        let node = match entry {
            HistoryEntry::Input { turn_id, user, .. } => {
                self.turns
                    .entry(turn_id.clone())
                    .or_default()
                    .prompt
                    .get_or_insert(index);
                Some((Kind::User, Some(preview(user.input.as_text()))))
            }
            HistoryEntry::Runtime {
                turn_id,
                item: HistoryItem::Assistant(item),
                ..
            } => assistant_preview(&item.content).map(|text| {
                self.turns.entry(turn_id.clone()).or_default().reply = Some(self.nodes.len());
                (Kind::Assistant, Some(text))
            }),
            HistoryEntry::Partial { partial, .. } => {
                assistant_preview(&partial.content).map(|text| (Kind::Partial, Some(text)))
            }
            HistoryEntry::TurnFinished {
                turn_id,
                outcome,
                reason,
                ..
            } => match outcome {
                TurnOutcome::Completed => {
                    let boundary = self.turns.entry(turn_id.clone()).or_default();
                    boundary.tip = Some(index);
                    self.settled = Some(turn_id.clone());
                    if let Some(row) = boundary.reply
                        && Some(self.nodes[row].0) == physical_parent
                    {
                        self.nodes[row].1 = index;
                        None
                    } else {
                        Some((Kind::Completed, None))
                    }
                }
                TurnOutcome::Failed | TurnOutcome::Cancelled => {
                    self.turns.remove(turn_id);
                    let kind = if *outcome == TurnOutcome::Failed {
                        Kind::Failed
                    } else {
                        Kind::Cancelled
                    };
                    Some((kind, reason.as_deref().map(preview)))
                }
            },
            HistoryEntry::Compaction { .. } | HistoryEntry::ExternalCompaction { .. } => {
                // Retain the legacy complete-Turn cut when a manual summary was
                // appended at exactly that boundary.
                if let Some(id) = settled {
                    self.turns.get_mut(&id).expect("known boundary").tip = Some(index);
                    self.settled = Some(id);
                }
                None
            }
            _ => None,
        };
        if let Some((kind, preview)) = node {
            let parent = self.selected().cloned();
            let anchor = Anchor::Message(index as u64);
            self.selected = Some(self.nodes.len());
            self.nodes.push((
                index,
                index,
                SessionTreeNode {
                    anchor,
                    parent,
                    kind,
                    preview,
                },
            ));
        }
    }
}

fn assistant_preview(parts: &[AssistantPart]) -> Option<String> {
    let text: String = parts
        .iter()
        .filter_map(|part| match part {
            AssistantPart::Text(text) => Some(text.as_ref()),
            _ => None,
        })
        .flat_map(str::chars)
        .take(160)
        .collect();
    (!text.trim().is_empty()).then(|| preview(&text))
}

fn preview(text: &str) -> String {
    text.chars()
        .take(160)
        .map(|c| if c.is_whitespace() { ' ' } else { c })
        .collect()
}

fn bad(message: &str) -> HistoryProblem {
    HistoryProblem::InvalidRecord(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use minicore_host_protocol::{SessionId, Timestamp};
    #[test]
    fn fifty_thousand_turns_and_tail_switches_are_indexed_iteratively() {
        let started = std::time::Instant::now();
        let session = SessionId::new().unwrap();
        let mut records = Vec::with_capacity(100_000);
        for _ in 0..50_000 {
            let turn = TurnId::new().unwrap();
            records.push(HistoryRecord::new(
                session.clone(),
                records.len() as u64,
                HistoryEntry::TurnFinished {
                    remote_delivery: None,
                    finished_at: Timestamp::now(),
                    requests: 0,
                    tool_rounds: 0,
                    model_attempts: Vec::new(),
                    turn_id: turn.clone(),
                    outcome: TurnOutcome::Completed,
                    reason: None,
                },
            ));
            records.push(HistoryRecord::new(
                session.clone(),
                records.len() as u64,
                HistoryEntry::TreeSelected {
                    turn_id: Some(turn),
                },
            ));
        }
        let tree = HistoryTree::from_records(&records).unwrap();
        assert_eq!(tree.len(), 50_000);
        assert_eq!(tree.route().len(), 50_000);
        assert_eq!(tree.route_to(tree.selected()).unwrap().0.len(), 50_000);
        assert_eq!(tree.position(99_998), 49_999);
        assert_eq!(tree.index_nodes(49_744, 50_000).len(), 256);
        eprintln!(
            "50k completed Turns + 50k selections indexed in {:?}",
            started.elapsed()
        );
    }
}
