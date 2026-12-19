//! Requests shared by the real Host owner tests.
use minicore_host_core::{CallerContext, Host};
use minicore_host_protocol::*;

pub fn input(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.into(),
        in_reply_to: None,
    }
}

fn control_request(target: &SessionRef) -> SessionControlRequest {
    SessionControlRequest {
        target: target.session_id.clone().into(),
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
    }
}

pub fn pause_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_pause(caller, control_request(target))
}

pub fn resume_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_resume(caller, control_request(target))
}

pub fn load_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_load(caller, control_request(target))
}

pub fn unload_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionControlReceipt, Fault> {
    host.session_unload(caller, control_request(target))
}

pub fn close_session(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<SessionCloseReceipt, Fault> {
    host.session_close(
        caller,
        SessionCloseRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
}

pub fn stop_agent(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
) -> Result<AgentStopReceipt, Fault> {
    host.agent_stop(
        caller,
        AgentStopRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}

pub fn start_agent(
    host: &Host,
    caller: &CallerContext,
    target: &AgentRef,
) -> Result<AgentStartReceipt, Fault> {
    host.agent_start(
        caller,
        AgentStartRequest {
            target: target.clone(),
            operation_id: OperationId::new().unwrap(),
        },
    )
}
