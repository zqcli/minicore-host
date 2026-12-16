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
    Item(#[serde(deserialize_with = "complete_item")] TurnHistoryItemData),
    Partial(TurnPartialData),
}

fn complete_item<'de, D: serde::Deserializer<'de>>(d: D) -> Result<TurnHistoryItemData, D::Error> {
    let item = TurnHistoryItemData::deserialize(d)?;
    if matches!(
        item.item,
        HistoryItemData::Partial { .. } | HistoryItemData::TurnFinished { .. }
    ) {
        return Err(serde::de::Error::custom(
            "Turn record item cannot contain a partial or terminal",
        ));
    }
    Ok(item)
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
#[serde(tag = "origin", rename_all = "snake_case", deny_unknown_fields)]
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

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Origin {
    Retained,
    Saved,
}

// A present branch field must decode as its concrete type, even when set to null.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnResultWire {
    host_id: HostId,
    host_incarnation: HostIncarnation,
    agent_id: AgentId,
    session_id: SessionId,
    turn_id: TurnId,
    origin: Origin,
    #[serde(default, deserialize_with = "present")]
    load_id: Option<LoadId>,
    #[serde(default, deserialize_with = "present")]
    info: Option<Box<TurnStateData>>,
    #[serde(default, deserialize_with = "present")]
    config: Option<Box<SessionConfig>>,
    #[serde(default, deserialize_with = "present")]
    terminal: Option<SavedTurnTerminal>,
    #[serde(deserialize_with = "ordered_records")]
    records: Vec<TurnRecordData>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "TurnResultWire")]
pub struct TurnResultSnapshot {
    #[serde(flatten)]
    pub session: SessionIdentity,
    pub turn_id: TurnId,
    #[serde(flatten)]
    pub origin: TurnResultOrigin,
}

impl TryFrom<TurnResultWire> for TurnResultSnapshot {
    type Error = &'static str;

    fn try_from(wire: TurnResultWire) -> Result<Self, Self::Error> {
        let records = wire.records;
        let origin = match (
            wire.origin,
            wire.load_id,
            wire.info,
            wire.config,
            wire.terminal,
        ) {
            (Origin::Retained, Some(load_id), Some(info), Some(config), None) => {
                TurnResultOrigin::Retained {
                    load_id,
                    info,
                    config,
                    records,
                }
            }
            (Origin::Saved, None, None, None, Some(terminal)) => {
                if records
                    .last()
                    .is_some_and(|r| r.position() >= terminal.position)
                {
                    return Err("Saved Turn terminal must follow all records");
                }
                TurnResultOrigin::Saved { terminal, records }
            }
            _ => return Err("Missing or mixed fields for Turn result origin"),
        };
        Ok(Self {
            session: SessionIdentity {
                host_id: wire.host_id,
                host_incarnation: wire.host_incarnation,
                agent_id: wire.agent_id,
                session_id: wire.session_id,
            },
            turn_id: wire.turn_id,
            origin,
        })
    }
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
