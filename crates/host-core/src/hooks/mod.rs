//! In-process lifecycle extensions. Registries are immutable after publication.
//! Callbacks must yield cooperatively. Never log tool arguments or prompt content.
mod gate;
mod observe;
mod prepare;

pub use gate::*;
pub use observe::*;
pub use prepare::*;

use futures_util::FutureExt;
use minicore_host_protocol::*;
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub type HookFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const CORE_TOOL_NAMES: [&str; 7] = [
    "read",
    "write",
    "edit",
    "apply_patch",
    "bash",
    "agent",
    crate::FIND_HISTORY_TOOL_NAME,
];
const MAX_PROMPT_BYTES: usize = 32 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolId {
    pub extension_id: String,
    pub name: minicore_host_runtime::tools::ToolName,
}
impl ToolId {
    pub fn is_reserved(&self) -> bool {
        CORE_TOOL_NAMES.contains(&self.name.as_str())
    }
}

/// Stable registration order, lowest priority number first. Identity excludes priority.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct HookMeta<'a> {
    pub priority: i32,
    pub extension_id: &'a str,
    pub hook_id: &'a str,
}

fn register<H: ?Sized>(
    hooks: &mut Vec<Arc<H>>,
    hook: Arc<H>,
    meta: impl Fn(&H) -> HookMeta<'_>,
    overlaps: impl Fn(&H, &H) -> bool,
) -> Result<(), Fault> {
    let key = meta(&hook);
    if hooks.iter().any(|other| {
        let old = meta(other);
        old.extension_id == key.extension_id && old.hook_id == key.hook_id && overlaps(other, &hook)
    }) {
        return Err(Fault::new(
            FaultKind::HostConfigInvalid,
            format!("duplicate hook {}:{}", key.extension_id, key.hook_id),
        ));
    }
    let pos = hooks.partition_point(|other| meta(other) <= key);
    hooks.insert(pos, hook);
    Ok(())
}

#[derive(
    Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, serde::Serialize, serde::Deserialize,
)]
pub enum HookPoint {
    #[serde(rename = "session.created")]
    SessionCreated,
    #[serde(rename = "prompt.before")]
    BeforePrompt,
    #[serde(rename = "toolcall.before")]
    BeforeToolcall,
    #[serde(rename = "toolcall.decided")]
    ToolcallDecided,
    #[serde(rename = "toolcall.finished")]
    ToolcallFinished,
    #[serde(rename = "turn.finished")]
    TurnFinished,
    #[serde(rename = "session.closed")]
    SessionClosed,
}

impl HookPoint {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SessionCreated => "session.created",
            Self::BeforePrompt => "prompt.before",
            Self::BeforeToolcall => "toolcall.before",
            Self::ToolcallDecided => "toolcall.decided",
            Self::ToolcallFinished => "toolcall.finished",
            Self::TurnFinished => "turn.finished",
            Self::SessionClosed => "session.closed",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookScope {
    #[default]
    All,
    Agent(AgentId),
    Session(SessionId),
}

impl HookScope {
    pub fn matches(&self, agent_id: &AgentId, session_id: &SessionId) -> bool {
        match self {
            Self::All => true,
            Self::Agent(id) => id == agent_id,
            Self::Session(id) => id == session_id,
        }
    }
}

#[derive(Clone)]
pub struct HookRegistry {
    prompts: Vec<Arc<dyn BeforePromptHook>>,
    gates: Vec<Arc<dyn BeforeToolcallHook>>,
    observers: Vec<Arc<dyn ObserveHook>>,
    budget: usize,
    capacity: usize,
    dropped: BTreeMap<(String, String), Arc<AtomicU64>>,
}
impl Default for HookRegistry {
    fn default() -> Self {
        Self::new()
    }
}
impl HookRegistry {
    pub fn new() -> Self {
        Self {
            prompts: vec![],
            gates: vec![],
            observers: vec![],
            budget: MAX_PROMPT_BYTES,
            capacity: 128,
            dropped: BTreeMap::new(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.prompts.is_empty() && self.gates.is_empty() && self.observers.is_empty()
    }
    pub fn with_before_prompt(mut self, hook: Arc<dyn BeforePromptHook>) -> Result<Self, Fault> {
        self.register_before_prompt(hook)?;
        Ok(self)
    }
    pub fn with_before_toolcall(
        mut self,
        hook: Arc<dyn BeforeToolcallHook>,
    ) -> Result<Self, Fault> {
        self.register_before_toolcall(hook)?;
        Ok(self)
    }
    pub fn with_observe(mut self, hook: Arc<dyn ObserveHook>) -> Result<Self, Fault> {
        self.register_observe(hook)?;
        Ok(self)
    }
    pub fn register_before_prompt(&mut self, hook: Arc<dyn BeforePromptHook>) -> Result<(), Fault> {
        register(&mut self.prompts, hook, |h| h.meta(), |_, _| true)
    }
    pub fn register_before_toolcall(
        &mut self,
        hook: Arc<dyn BeforeToolcallHook>,
    ) -> Result<(), Fault> {
        register(&mut self.gates, hook, |h| h.meta(), |_, _| true)
    }
    pub fn register_observe(&mut self, hook: Arc<dyn ObserveHook>) -> Result<(), Fault> {
        let meta = hook.meta();
        let key = (meta.extension_id.into(), meta.hook_id.into());
        register(
            &mut self.observers,
            hook,
            |h| h.meta(),
            |a, b| a.points().iter().any(|p| b.points().contains(p)),
        )?;
        self.dropped.entry(key).or_default();
        Ok(())
    }
    /// Merge callbacks atomically, keeping the receiver's budgets and drop counter.
    pub fn merge_from(&mut self, other: &Self) -> Result<(), Fault> {
        let mut merged = self.clone();
        for hook in &other.prompts {
            merged.register_before_prompt(hook.clone())?;
        }
        for hook in &other.gates {
            merged.register_before_toolcall(hook.clone())?;
        }
        for hook in &other.observers {
            merged.register_observe(hook.clone())?;
        }
        *self = merged;
        Ok(())
    }
    pub(crate) fn prompt_ids(&self) -> impl Clone + Iterator<Item = &str> {
        self.prompts.iter().map(|h| h.meta().hook_id)
    }
    pub(crate) fn gate_ids(&self) -> impl Clone + Iterator<Item = &str> {
        self.gates.iter().map(|h| h.meta().hook_id)
    }
    pub(crate) fn observer_ids(&self) -> impl Clone + Iterator<Item = &str> {
        self.observers.iter().map(|h| h.meta().hook_id)
    }
    pub(crate) fn narrows_required(&self, r: &crate::config::ExtensionRequirements) -> bool {
        let scoped = |ids: &[String], meta: HookMeta<'_>, scope: HookScope| {
            scope != HookScope::All && ids.iter().any(|id| id == meta.hook_id)
        };
        self.prompts
            .iter()
            .any(|h| scoped(&r.hooks_before_prompt, h.meta(), h.scope()))
            || self
                .gates
                .iter()
                .any(|h| scoped(&r.hooks_before_toolcall, h.meta(), h.scope()))
            || self
                .observers
                .iter()
                .any(|h| scoped(&r.hooks_observe, h.meta(), h.scope()))
    }

    pub(crate) fn hook_points(&self) -> Vec<String> {
        let mut points = std::collections::BTreeSet::new();
        if !self.prompts.is_empty() {
            points.insert(HookPoint::BeforePrompt.as_str());
        }
        if !self.gates.is_empty() {
            points.insert(HookPoint::BeforeToolcall.as_str());
        }
        for hook in &self.observers {
            points.extend(hook.points().iter().map(|point| point.as_str()));
        }
        points.into_iter().map(str::to_owned).collect()
    }
    /// Maximum UTF-8 bytes for any fragment and for all accepted fragments combined.
    pub fn with_prompt_budget(mut self, bytes: usize) -> Self {
        self.budget = bytes.min(MAX_PROMPT_BYTES);
        self
    }
    pub fn with_observe_queue_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity.clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
        self
    }
    pub fn dropped_observations(&self) -> u64 {
        self.dropped
            .values()
            .map(|n| n.load(Ordering::Relaxed))
            .sum()
    }
    pub fn dropped_observations_by_hook(&self) -> BTreeMap<(String, String), u64> {
        self.dropped
            .iter()
            .map(|(k, n)| (k.clone(), n.load(Ordering::Relaxed)))
            .collect()
    }

    pub(crate) fn bind(
        self: &Arc<Self>,
        source: &crate::TurnSource,
        config: &SessionConfig,
    ) -> Option<Arc<TurnHooks>> {
        (!self.prompts.is_empty() || !self.gates.is_empty()).then(|| {
            Arc::new(TurnHooks {
                registry: self.clone(),
                source: source.clone(),
                agent_source: config.source.clone(),
                workspace: config.workspace.as_ref().map(|w| PathBuf::from(&w.path)),
            })
        })
    }
}

pub(crate) struct TurnHooks {
    registry: Arc<HookRegistry>,
    source: crate::TurnSource,
    agent_source: AgentSource,
    workspace: Option<PathBuf>,
}

async fn bounded<T>(
    cancel: &CancellationToken,
    timeout: Duration,
    callback: impl Future<Output = T>,
) -> Result<T, &'static str> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err("cancelled"),
        result = tokio::time::timeout(timeout, AssertUnwindSafe(callback).catch_unwind()) =>
            result.map_err(|_| "timed out")?.map_err(|_| "panicked"),
    }
}
