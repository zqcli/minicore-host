//! Append-only conversation routes. Positions in this index refer to the one
//! native journal; rendering and model projection select a route without replay.
use crate::{HistoryEntry, HistoryProblem, HistoryRecord};
use minicore_host_protocol::{TurnId, TurnOutcome};
use minicore_host_runtime::{HistoryItem, model::AssistantPart};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct HistoryTreeNode {
    pub turn_id: TurnId,
    pub parent: Option<TurnId>,
    pub prompt: Option<String>,
    pub reply: Option<String>,
    pub prompt_position: Option<usize>,
    tip: usize,
}
#[derive(Clone, Debug, Default)]
struct PendingTurn {
    parent: Option<TurnId>,
    prompt_position: Option<usize>,
    prompt: Option<String>,
    reply: Option<String>,
}
/// No transcript bodies are held here. Previews are bounded and each ancestor
/// link is walked only when selecting/exporting a route, never once per node.
#[derive(Clone, Debug, Default)]
pub struct HistoryTree {
    nodes: Vec<HistoryTreeNode>,
    by_id: BTreeMap<TurnId, usize>,
    pending: BTreeMap<TurnId, PendingTurn>,
    previous: Vec<Option<usize>>,
    depths: Vec<usize>,
    route: Vec<usize>,
    tip: Option<usize>,
    selected: Option<TurnId>,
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
    pub fn nodes(&self) -> &[HistoryTreeNode] {
        &self.nodes
    }
    pub fn selected(&self) -> Option<&TurnId> {
        self.selected.as_ref()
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
    pub fn node(&self, id: &TurnId) -> Option<&HistoryTreeNode> {
        self.by_id.get(id).map(|index| &self.nodes[*index])
    }
    pub fn route_to(&self, id: Option<&TurnId>) -> Result<Vec<usize>, HistoryProblem> {
        let tip = id
            .map(|id| {
                self.node(id)
                    .map(|node| node.tip)
                    .ok_or_else(|| bad("tree anchor is not a completed Turn"))
            })
            .transpose()?;
        Ok(self.path(tip))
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
        if let HistoryEntry::TreeSelected { turn_id } = entry {
            self.pending.clear();
            self.tip = turn_id
                .as_ref()
                .map(|id| {
                    self.node(id)
                        .map(|node| node.tip)
                        .ok_or_else(|| bad("tree anchor is not a completed Turn"))
                })
                .transpose()?;
            if materialize {
                self.route = self.path(self.tip);
            }
            self.selected = turn_id.clone();
            self.previous.push(None);
            self.depths.push(0);
            self.generation = index as u64 + 1;
            return Ok(());
        }
        let parent = self.tip;
        self.previous.push(parent);
        self.depths
            .push(parent.map_or(0, |index| self.depths[index] + 1));
        self.tip = Some(index);
        if materialize {
            self.route.push(index);
        }
        if let Some(turn_id) = entry.turn_id() {
            let pending = self
                .pending
                .entry(turn_id.clone())
                .or_insert_with(|| PendingTurn {
                    parent: self.selected.clone(),
                    ..PendingTurn::default()
                });
            match entry {
                HistoryEntry::Input { user, .. } if pending.prompt_position.is_none() => {
                    pending.prompt_position = Some(index);
                    pending.prompt = Some(preview(user.input.as_text()));
                }
                HistoryEntry::Runtime {
                    item: HistoryItem::Assistant(item),
                    ..
                } => {
                    let text = item
                        .content
                        .iter()
                        .filter_map(|part| match part {
                            AssistantPart::Text(text) => Some(text.as_ref()),
                            _ => None,
                        })
                        .flat_map(str::chars)
                        .take(160)
                        .collect::<String>();
                    if !text.is_empty() {
                        pending.reply = Some(preview(&text));
                    }
                }
                HistoryEntry::TurnFinished { outcome, .. } => {
                    let pending = self.pending.remove(turn_id).expect("pending Turn");
                    if *outcome == TurnOutcome::Completed {
                        let node = HistoryTreeNode {
                            turn_id: turn_id.clone(),
                            parent: pending.parent,
                            prompt: pending.prompt,
                            reply: pending.reply,
                            prompt_position: pending.prompt_position,
                            tip: index,
                        };
                        self.by_id.insert(turn_id.clone(), self.nodes.len());
                        self.nodes.push(node);
                        self.selected = Some(turn_id.clone());
                    }
                }
                _ => {}
            }
        } else if matches!(entry, HistoryEntry::Compaction { .. })
            && self.pending.is_empty()
            && let Some(id) = &self.selected
            && let Some(&node_index) = self.by_id.get(id)
            && Some(self.nodes[node_index].tip) == parent
        {
            // A manual summary at this exact boundary belongs to that boundary.
            self.nodes[node_index].tip = index;
        }
        Ok(())
    }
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
        assert_eq!(tree.nodes().len(), 50_000);
        assert_eq!(tree.route().len(), 50_000);
        assert_eq!(tree.route_to(tree.selected()).unwrap().len(), 50_000);
        assert_eq!(tree.position(99_998), 49_999);
        assert_eq!(tree.nodes()[49_744..50_000].len(), 256);
        eprintln!(
            "50k completed Turns + 50k selections indexed in {:?}",
            started.elapsed()
        );
    }
}
