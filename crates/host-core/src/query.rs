//! Public query values. Source owners retain the underlying data; these values
//! neither reconstruct previous executions nor add a second retention store.
use crate::{HistoryItemData, ModelPartialData, TurnStateData};
use minicore_host_protocol::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnHistoryItemData {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
    pub position: u64,
    pub recorded_at: Timestamp,
    /// The actual public Turn index for complete model and tool records. User
    /// input and summaries do not belong to a model response.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_index: Option<u64>,
    #[serde(flatten)]
    pub item: HistoryItemData,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnPartialData {
    pub position: u64,
    pub recorded_at: Timestamp,
    pub response_index: u64,
    pub partial: ModelPartialData,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedTurnTerminal {
    pub position: u64,
    pub recorded_at: Timestamp,
    #[serde(flatten)]
    pub terminal: TurnTerminalData,
}
impl std::ops::Deref for SavedTurnTerminal {
    type Target = TurnTerminalData;
    fn deref(&self) -> &Self::Target {
        &self.terminal
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnTerminalData {
    pub finished_at: Timestamp,
    pub requests: u64,
    pub tool_rounds: u64,
    pub model_attempts: Vec<u8>,
    pub outcome: TurnOutcome,
    pub reason: Option<String>,
}
/// One public record of a Turn. `Partial` is an unfinished model response and
/// never an executed history item.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
pub enum TurnRecordData {
    Item(TurnHistoryItemData),
    Partial(TurnPartialData),
}
impl TurnRecordData {
    pub fn position(&self) -> u64 {
        match self {
            Self::Item(item) => item.position,
            Self::Partial(partial) => partial.position,
        }
    }
}

/// Source-specific Turn facts. `load_id`, `info` and `config` exist only for a
/// result still held by this process; a saved result carries the one durable
/// terminal fact, not a reconstructed structured Fault.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "origin", rename_all = "snake_case")]
pub enum TurnResultOrigin {
    Retained {
        load_id: LoadId,
        info: Box<TurnStateData>,
        config: Box<SessionConfig>,
        #[serde(deserialize_with = "ordered_records")]
        records: Vec<TurnRecordData>,
    },
    Saved {
        terminal: SavedTurnTerminal,
        #[serde(deserialize_with = "ordered_records")]
        records: Vec<TurnRecordData>,
    },
}

fn ordered_records<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Vec<TurnRecordData>, D::Error> {
    let records = Vec::<TurnRecordData>::deserialize(d)?;
    if records
        .windows(2)
        .any(|w| w[0].position() >= w[1].position())
    {
        return Err(serde::de::Error::custom(
            "Turn result records must be strictly ordered by position",
        ));
    }
    Ok(records)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnResultSnapshot {
    #[serde(flatten)]
    pub session: SessionIdentity,
    pub turn_id: TurnId,
    #[serde(flatten)]
    pub origin: TurnResultOrigin,
}
impl TurnResultSnapshot {
    /// Events identify a retained Turn with its LoadId; saved results have none.
    pub fn identity(&self) -> TurnIdentity {
        TurnIdentity {
            session: self.session.clone(),
            turn_id: self.turn_id.clone(),
            load_id: self.load_id().cloned(),
        }
    }
    pub fn load_id(&self) -> Option<&LoadId> {
        match &self.origin {
            TurnResultOrigin::Retained { load_id, .. } => Some(load_id),
            TurnResultOrigin::Saved { .. } => None,
        }
    }
    pub fn info(&self) -> Option<&TurnStateData> {
        match &self.origin {
            TurnResultOrigin::Retained { info, .. } => Some(info),
            TurnResultOrigin::Saved { .. } => None,
        }
    }
    pub fn config(&self) -> Option<&SessionConfig> {
        match &self.origin {
            TurnResultOrigin::Retained { config, .. } => Some(config),
            TurnResultOrigin::Saved { .. } => None,
        }
    }
    pub fn saved_terminal(&self) -> Option<&SavedTurnTerminal> {
        match &self.origin {
            TurnResultOrigin::Retained { .. } => None,
            TurnResultOrigin::Saved { terminal, .. } => Some(terminal),
        }
    }
    pub fn records(&self) -> &[TurnRecordData] {
        match &self.origin {
            TurnResultOrigin::Retained { records, .. }
            | TurnResultOrigin::Saved { records, .. } => records,
        }
    }
    /// Complete native items in position order.
    pub fn history(&self) -> Vec<&TurnHistoryItemData> {
        self.records()
            .iter()
            .filter_map(|r| match r {
                TurnRecordData::Item(item) => Some(item),
                TurnRecordData::Partial(_) => None,
            })
            .collect()
    }
    /// Unfinished model responses in position order.
    pub fn partials(&self) -> Vec<&TurnPartialData> {
        self.records()
            .iter()
            .filter_map(|r| match r {
                TurnRecordData::Partial(partial) => Some(partial),
                TurnRecordData::Item(_) => None,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
