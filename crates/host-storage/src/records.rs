use crate::StorageError;
use minicore_host_protocol::{
    AgentConfig, AgentConfigurationSource, AgentId, ConfigRevision, DelegationAssociation,
    ExternalContextSnapshot, ExternalSessionRef, HostId, MessageId, MessageMode, MessageSource,
    SessionConfig, SessionForkOrigin, SessionId, SessionRef, StorageMode, Timestamp, TurnId,
    TurnOutcome,
};
use minicore_host_runtime::{
    LoopId,
    history::{HistoryItem, SummaryHistory, UserHistory},
    model::{ModelPartial, ModelRef, ModelUsageSource, Usage},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Object-file schema version, independent of the design-specification version.
pub const SCHEMA_VERSION: u32 = 3;

/// Timestamped native Host envelopes. Older envelopes are explicitly unsupported;
/// their bytes and native Runtime values are never migrated or backfilled.
pub const HISTORY_SCHEMA_VERSION: u32 = 3;

/// A digest compares applied native values; it cannot restore their contents.
pub fn configuration_fingerprint(value: &impl Serialize) -> Result<String, StorageError> {
    let bytes = serde_json::to_vec(value).map_err(|error| StorageError::InvalidObject {
        reason: error.to_string(),
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn validate_fingerprint(value: &str) -> Result<(), StorageError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err(StorageError::InvalidObject {
            reason: "invalid SHA-256 configuration fingerprint".into(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum HostConfiguration<C> {
    File { fingerprint: String },
    Inline { config: C },
}
// Deserialize the generic configuration directly, without serde's tagged-enum
// content buffer, so exact JSON numbers keep the storage codec's guarantees.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConfigurationSourceKind {
    File,
    Inline,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "C: Deserialize<'de>"))]
struct HostConfigurationWire<C> {
    source: ConfigurationSourceKind,
    #[serde(default, deserialize_with = "configuration_value")]
    fingerprint: Option<String>,
    #[serde(default, deserialize_with = "configuration_value")]
    config: Option<C>,
}
fn configuration_value<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}
impl<'de, C: Deserialize<'de>> Deserialize<'de> for HostConfiguration<C> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = HostConfigurationWire::<C>::deserialize(deserializer)?;
        match (wire.source, wire.fingerprint, wire.config) {
            (ConfigurationSourceKind::File, Some(fingerprint), None) => {
                Ok(Self::File { fingerprint })
            }
            (ConfigurationSourceKind::Inline, None, Some(config)) => Ok(Self::Inline { config }),
            _ => Err(serde::de::Error::custom(
                "configuration must contain exactly its source payload",
            )),
        }
    }
}
impl<C> HostConfiguration<C> {
    pub fn validate(&self) -> Result<(), StorageError> {
        match self {
            Self::File { fingerprint } => validate_fingerprint(fingerprint),
            Self::Inline { .. } => Ok(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecord<C> {
    pub schema_version: u32,
    pub id: HostId,
    pub data: HostData<C>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostData<C> {
    pub configuration: HostConfiguration<C>,
    pub config_revision: ConfigRevision,
}
impl<C> HostRecord<C> {
    pub fn new(id: HostId, config: C, config_revision: ConfigRevision) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            id,
            data: HostData {
                configuration: HostConfiguration::Inline { config },
                config_revision,
            },
        }
    }
    pub fn file(
        id: HostId,
        config: &C,
        config_revision: ConfigRevision,
    ) -> Result<Self, StorageError>
    where
        C: Serialize,
    {
        Ok(Self {
            schema_version: SCHEMA_VERSION,
            id,
            data: HostData {
                configuration: HostConfiguration::File {
                    fingerprint: configuration_fingerprint(config)?,
                },
                config_revision,
            },
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentConfiguration {
    File { key: String, fingerprint: String },
    Inline { name: String, config: AgentConfig },
}
impl AgentConfiguration {
    pub fn from_values(
        name: String,
        config: AgentConfig,
        source: Option<AgentConfigurationSource>,
    ) -> Result<Self, StorageError> {
        let value = match source {
            Some(source) => Self::File {
                key: source.key,
                fingerprint: configuration_fingerprint(&(&name, &config))?,
            },
            None => Self::Inline { name, config },
        };
        value.validate()?;
        Ok(value)
    }
    pub fn source(&self) -> Option<AgentConfigurationSource> {
        match self {
            Self::File { key, .. } => Some(AgentConfigurationSource { key: key.clone() }),
            Self::Inline { .. } => None,
        }
    }
    pub fn validate(&self) -> Result<(), StorageError> {
        match self {
            Self::File { key, fingerprint } => {
                AgentConfigurationSource { key: key.clone() }
                    .validate()
                    .map_err(|error| StorageError::InvalidObject {
                        reason: error.to_string(),
                    })?;
                validate_fingerprint(fingerprint)
            }
            Self::Inline { name, config } => {
                if name.trim().is_empty() || name.contains('\0') {
                    return Err(StorageError::InvalidObject {
                        reason: "invalid Agent name".into(),
                    });
                }
                config
                    .validate()
                    .map_err(|error| StorageError::InvalidObject {
                        reason: error.to_string(),
                    })
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRecord {
    pub schema_version: u32,
    pub id: AgentId,
    pub host_id: HostId,
    pub data: AgentData,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentData {
    pub configuration: AgentConfiguration,
    pub mode: StorageMode,
    pub config_revision: ConfigRevision,
    /// Memory defaults are represented by None, never restored as objects.
    pub default_session_id: Option<SessionId>,
}
impl AgentRecord {
    pub fn new(id: AgentId, host_id: HostId, data: AgentData) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            id,
            host_id,
            data,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRecord {
    pub schema_version: u32,
    pub id: SessionId,
    pub agent_id: AgentId,
    pub data: SessionData,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionData {
    pub created_at: Timestamp,
    pub last_activity_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Bounded first user-origin input, independent of an explicit title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_user_preview: Option<String>,
    /// Outcome of the most recently finished Turn on the active branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_outcome: Option<TurnOutcome>,
    /// Conversation ancestry, independent of execution delegation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree_parent: Option<SessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<SessionForkOrigin>,
    /// Exclusive native history position copied from another Session. These
    /// records remain readable but do not represent new usage by this Session.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub inherited_history_len: u64,
    pub mode: StorageMode,
    pub agent_config_revision: ConfigRevision,
    pub config_revision: ConfigRevision,
    pub effective_config: SessionConfig,
    /// First accepted delegation parent, never a resumable delegation.
    pub parent: Option<SessionRef>,
    /// Historical root Session of the first accepted delegation scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_root: Option<SessionRef>,
    /// External harness conversation identity for resume across restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_session: Option<ExternalSessionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_context: Option<ExternalContextSnapshot>,
    /// Persist only a committed close, never a runtime closing transition.
    pub closed: Option<SessionClosure>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionClosure {
    pub reason: String,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
impl SessionRecord {
    pub fn new(id: SessionId, agent_id: AgentId, data: SessionData) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            id,
            agent_id,
            data,
        }
    }
}

/// A contiguous Session-local position. It is not a global ID or public cursor.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveRange {
    pub start: u64,
    pub end: u64,
}
impl SaveRange {
    pub fn is_empty(self) -> bool {
        self.start == self.end
    }
}

/// Native Runtime content is retained exactly. Input provenance is paired with
/// the actual UserHistory instead of duplicating text or fabricating an assistant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum HistoryEntry {
    /// Actual utility model usage without a successful context projection.
    UtilityUsage,
    /// Select a settled route without rewriting any earlier transcript bytes.
    TreeSelected { turn_id: Option<TurnId> },
    Input {
        received_at: Timestamp,
        turn_id: TurnId,
        message_id: MessageId,
        source: MessageSource,
        mode: MessageMode,
        in_reply_to: Option<MessageId>,
        user: UserHistory,
    },
    Runtime {
        turn_id: TurnId,
        response_index: u32,
        item: HistoryItem,
    },
    Partial {
        turn_id: TurnId,
        loop_id: LoopId,
        response_index: u32,
        partial: ModelPartial,
    },
    TurnFinished {
        finished_at: Timestamp,
        requests: u64,
        tool_rounds: u64,
        model_attempts: Vec<u8>,
        turn_id: TurnId,
        outcome: TurnOutcome,
        reason: Option<String>,
    },
    /// A literal native summary item, with no implied replacement coverage.
    Summary { summary: SummaryHistory },
    /// An actual prefix replacement in model context, not in the raw transcript.
    /// Its source is this marker's existing Session-local log position.
    Compaction {
        source_position: u64,
        covered_items: u64,
        summary: SummaryHistory,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_tokens: Option<minicore_host_protocol::CompactionContextTokens>,
    },
}
impl HistoryEntry {
    pub fn turn_id(&self) -> Option<&TurnId> {
        match self {
            Self::Input { turn_id, .. }
            | Self::Runtime { turn_id, .. }
            | Self::Partial { turn_id, .. }
            | Self::TurnFinished { turn_id, .. } => Some(turn_id),
            Self::Summary { .. }
            | Self::Compaction { .. }
            | Self::TreeSelected { .. }
            | Self::UtilityUsage => None,
        }
    }
    /// A projection, not execution recovery. Partial and finish facts are never
    /// turned into complete Runtime history or inferred tool results.
    pub fn runtime_item(&self) -> Option<HistoryItem> {
        match self {
            Self::Input { user, .. } => Some(HistoryItem::User(user.clone())),
            Self::Runtime { item, .. } => Some(item.clone()),
            Self::Summary { summary } => Some(HistoryItem::Summary(summary.clone())),
            Self::Partial { .. }
            | Self::TurnFinished { .. }
            | Self::Compaction { .. }
            | Self::TreeSelected { .. }
            | Self::UtilityUsage => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryRecord {
    pub schema_version: u32,
    pub session_id: SessionId,
    pub position: u64,
    pub recorded_at: Timestamp,
    /// Observation facts saved at this record's acceptance boundary. They do
    /// not alter native Runtime content or restore a delegation on load.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<DelegationAssociation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_source: Option<ModelUsageSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_tokens: Option<ProviderTokenParts>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub utility_usage: Vec<UtilityUsageSample>,
    pub entry: HistoryEntry,
}

/// Gross provider counts stay in the native envelope, not the strict Runtime
/// Usage wire object. They overlap the detailed counts and are not added twice.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderTokenParts {
    pub input: Option<u64>,
    pub output: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UtilityUsageSample {
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_tokens: Option<ProviderTokenParts>,
}
impl UtilityUsageSample {
    pub fn new(mut usage: Option<Usage>) -> Self {
        let provider_tokens = usage.as_mut().and_then(take_provider_tokens);
        Self {
            usage,
            provider_tokens,
        }
    }
}
fn take_provider_tokens(usage: &mut Usage) -> Option<ProviderTokenParts> {
    let parts = ProviderTokenParts {
        input: usage.provider_input_tokens(),
        output: usage.provider_output_tokens(),
    };
    *usage = usage.with_provider_token_parts(None, None);
    (parts.input.is_some() || parts.output.is_some()).then_some(parts)
}
impl HistoryRecord {
    pub fn new(session_id: SessionId, position: u64, entry: HistoryEntry) -> Self {
        Self::at(session_id, position, Timestamp::now(), entry)
    }
    pub fn at(
        session_id: SessionId,
        position: u64,
        recorded_at: Timestamp,
        mut entry: HistoryEntry,
    ) -> Self {
        let provider_tokens = match &mut entry {
            HistoryEntry::Runtime {
                item: HistoryItem::Assistant(response),
                ..
            } => take_provider_tokens(&mut response.usage),
            HistoryEntry::Partial { partial, .. } => {
                partial.usage.as_mut().and_then(take_provider_tokens)
            }
            _ => None,
        };
        Self {
            schema_version: HISTORY_SCHEMA_VERSION,
            session_id,
            position,
            recorded_at,
            delegations: Vec::new(),
            usage_source: None,
            usage_model: None,
            provider_tokens,
            utility_usage: Vec::new(),
            entry,
        }
    }
    /// Restore transient gross counts for owner-side context snapshots only.
    pub fn runtime_item(&self) -> Option<HistoryItem> {
        let mut item = self.entry.runtime_item()?;
        if let HistoryItem::Assistant(response) = &mut item
            && let Some(parts) = self.provider_tokens
        {
            response.usage = response
                .usage
                .with_provider_token_parts(parts.input, parts.output);
        }
        Some(item)
    }
}
