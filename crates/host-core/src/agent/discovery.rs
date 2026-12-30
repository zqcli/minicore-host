use super::*;
use crate::session::history_projection::LimitedByteCounter;
use crate::{AgentSummary, SessionListPage, SessionListRequest};

const MAX_AUTOMATION_LIST_BYTES: usize = 768 * 1024;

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
            .session_page_from(
                caller,
                &SessionListRequest::default(),
                sessions,
                AutomationMethod::AgentGet,
            )?
            .items;
        Ok(summary)
    }

    pub(crate) fn session_page(
        &self,
        caller: &CallerContext,
        request: &SessionListRequest,
        method: AutomationMethod,
    ) -> Result<SessionListPage, Fault> {
        crate::discovery::validate_list_limit(request.limit)?;
        let sessions = self.read_for(caller, method, || self.session_handles())?;
        self.session_page_from(caller, request, sessions, method)
    }

    fn session_page_from(
        &self,
        caller: &CallerContext,
        request: &SessionListRequest,
        sessions: Vec<Arc<SessionController>>,
        method: AutomationMethod,
    ) -> Result<SessionListPage, Fault> {
        let children = sessions.into_iter().filter(|child| {
            request
                .cursor
                .as_ref()
                .is_none_or(|cursor| &child.id > cursor)
        });
        let mut items = Vec::new();
        let mut next_cursor = None;
        let mut budget = LimitedByteCounter::new(MAX_AUTOMATION_LIST_BYTES);
        for child in children {
            let Some(summary) = child.summary_for(caller, method)? else {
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
            let mut full = request.limit == Some(items.len());
            if caller.is_automation() && !full {
                // Reserve the fixed-size continuation ID before adding the first item.
                if items.is_empty() {
                    serde_json::to_writer(
                        &mut budget,
                        &SessionListPage {
                            items: Vec::new(),
                            next_cursor: Some(summary.id.clone()),
                        },
                    )
                    .map_err(list_encoding_failed)?;
                }
                full = match serde_json::to_writer(&mut budget, &summary) {
                    Ok(()) => budget.remaining() < items.len(), // one comma per preceding item
                    Err(e) if e.is_io() => true,
                    Err(e) => return Err(list_encoding_failed(e)),
                };
                if full {
                    if method == AutomationMethod::AgentGet {
                        return Err(Fault::new(
                            FaultKind::HostObservationInvalid,
                            "automation agent.get response exceeds size budget",
                        ));
                    }
                    if items.is_empty() {
                        return Err(Fault::new(
                            FaultKind::HostObservationInvalid,
                            "single session summary exceeds automation session.list size budget",
                        ));
                    }
                    if request.limit.is_none() {
                        return Err(Fault::new(
                            FaultKind::HostObservationInvalid,
                            "automation session.list exceeds size budget; specify a page limit",
                        ));
                    }
                }
            }
            if full {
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

fn list_encoding_failed(error: serde_json::Error) -> Fault {
    Fault::new(FaultKind::HostObservationInvalid, error.to_string())
}
