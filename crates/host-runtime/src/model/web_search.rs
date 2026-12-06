use super::ModelValueError;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;

/// Lifecycle phase of a provider-hosted web search call.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebSearchPhase {
    InProgress,
    Searching,
    Completed,
    Failed,
    Incomplete,
}

impl WebSearchPhase {
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Incomplete)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::Searching => "searching",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Incomplete => "incomplete",
        }
    }
}

/// Source returned by a provider-hosted web search call.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum WebSearchSource {
    Url { url: String },
}

impl WebSearchSource {
    pub fn url(&self) -> &str {
        match self {
            Self::Url { url } => url,
        }
    }
}

impl fmt::Debug for WebSearchSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Url { url } => formatter
                .debug_struct("WebSearchSource::Url")
                .field("url_bytes", &url.len())
                .finish(),
        }
    }
}

/// Provider-reported action details for a hosted web search call.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum WebSearchAction {
    Search {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        queries: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sources: Vec<WebSearchSource>,
    },
    OpenPage {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
    FindInPage {
        pattern: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
}

impl WebSearchAction {
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Search { .. } => "search",
            Self::OpenPage { .. } => "open_page",
            Self::FindInPage { .. } => "find_in_page",
        }
    }

    pub fn source_count(&self) -> usize {
        match self {
            Self::Search { sources, .. } => sources.len(),
            Self::OpenPage { .. } | Self::FindInPage { .. } => 0,
        }
    }
}

impl fmt::Debug for WebSearchAction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Search {
                query,
                queries,
                sources,
            } => formatter
                .debug_struct("WebSearchAction::Search")
                .field("has_query", &query.is_some())
                .field("query_count", &queries.len())
                .field("source_count", &sources.len())
                .finish(),
            Self::OpenPage { url } => formatter
                .debug_struct("WebSearchAction::OpenPage")
                .field("has_url", &url.is_some())
                .finish(),
            Self::FindInPage { pattern, url } => formatter
                .debug_struct("WebSearchAction::FindInPage")
                .field("pattern_bytes", &pattern.len())
                .field("has_url", &url.is_some())
                .finish(),
        }
    }
}

/// First-class provider-hosted web search record retained in assistant history and partials.
#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct WebSearchCall {
    id: String,
    phase: WebSearchPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    action: Option<WebSearchAction>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WebSearchCallWire {
    id: String,
    phase: WebSearchPhase,
    #[serde(default)]
    action: Option<WebSearchAction>,
}

impl WebSearchCall {
    pub fn new(
        id: impl Into<String>,
        phase: WebSearchPhase,
        action: Option<WebSearchAction>,
    ) -> Result<Self, ModelValueError> {
        let id = id.into();
        if !valid_web_search_id(&id) {
            return Err(ModelValueError::InvalidText);
        }
        Ok(Self { id, phase, action })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub const fn phase(&self) -> WebSearchPhase {
        self.phase
    }

    pub const fn action(&self) -> Option<&WebSearchAction> {
        self.action.as_ref()
    }
}

pub(crate) fn valid_web_search_id(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

impl fmt::Debug for WebSearchCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebSearchCall")
            .field("id", &self.id)
            .field("phase", &self.phase)
            .field("action", &self.action)
            .finish()
    }
}

impl<'de> Deserialize<'de> for WebSearchCall {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = WebSearchCallWire::deserialize(deserializer)?;
        Self::new(value.id, value.phase, value.action).map_err(serde::de::Error::custom)
    }
}
