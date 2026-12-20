use super::*;
use crate::{AgentSummary, SessionListPage, SessionListRequest};

impl AgentOwner {
    pub(crate) fn summary(&self, caller: &CallerContext) -> Result<AgentSummary, Fault> {
        self.summary_with_sessions(caller, self.list_sessions(caller)?)
    }

    pub(crate) fn summary_with_sessions(
        &self,
        caller: &CallerContext,
        sessions: Vec<Arc<SessionController>>,
    ) -> Result<AgentSummary, Fault> {
        let mut summary = self.access.read(caller, || {
            let state = self.state.lock().expect("Agent mutex poisoned");
            let info = &state.info;
            Ok(AgentSummary {
                id: info.id.clone(),
                host_id: info.host_id.clone(),
                name: info.name.clone(),
                source: info.config.source.clone(),
                role: info.config.role.name.clone(),
                mode: info.mode,
                lifecycle: info.lifecycle,
                config_revision: info.config_revision,
                deletion: info.deletion.as_ref().map(|deletion| deletion.data.clone()),
                sessions: Vec::new(),
            })
        })?;
        summary.sessions = self
            .session_page_from(caller, &SessionListRequest::default(), sessions)?
            .items;
        Ok(summary)
    }

    pub(crate) fn session_page(
        &self,
        caller: &CallerContext,
        request: &SessionListRequest,
    ) -> Result<SessionListPage, Fault> {
        crate::discovery::validate_list_limit(request.limit)?;
        self.session_page_from(caller, request, self.list_sessions(caller)?)
    }

    fn session_page_from(
        &self,
        caller: &CallerContext,
        request: &SessionListRequest,
        sessions: Vec<Arc<SessionController>>,
    ) -> Result<SessionListPage, Fault> {
        let children = sessions.into_iter().filter(|child| {
            request
                .cursor
                .as_ref()
                .is_none_or(|cursor| &child.id > cursor)
        });
        let mut items = Vec::new();
        let mut next_cursor = None;
        for child in children {
            let Some(summary) = child.summary(caller)? else {
                continue;
            };
            if summary.agent_id != self.id
                || request.mode.is_some_and(|mode| summary.mode != mode)
                || request
                    .lifecycle
                    .is_some_and(|lifecycle| summary.lifecycle != lifecycle)
            {
                continue;
            }
            if request.limit == Some(items.len()) {
                next_cursor = items
                    .last()
                    .map(|item: &crate::SessionSummary| item.id.clone());
                break;
            }
            items.push(summary);
        }
        Ok(SessionListPage { items, next_cursor })
    }
}
