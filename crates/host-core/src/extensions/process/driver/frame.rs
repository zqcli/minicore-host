//! Freeze every non-input field once, before the first bootstrap sizing pass.
#[cfg(test)]
mod tests;
use super::{
    ExternalAgentTurnRequest, ExternalTurnHistoryMode, ProcessExternalAgentRunner,
    ProcessTransport, rejected,
};
use crate::extensions::process::transport::ReservedRequestId;
use minicore_host_protocol::{Fault, TurnId};
use serde_json::{Value, json};

pub(super) const START: &str = "driver.turn.start";

pub(super) struct TurnFrame {
    pub(super) reserved: ReservedRequestId,
    pub(super) token: String,
    pub(super) params: Value,
}

impl TurnFrame {
    pub(super) fn set_prompt(&mut self, prompt: String) {
        self.params["input_messages"][0]["content"] = Value::String(prompt);
    }
    fn measure(&mut self, text: &str, writer: &mut dyn std::io::Write) -> serde_json::Result<()> {
        self.set_prompt(text.to_owned());
        // io::encode bounds the JSON payload. LineWriter appends LF separately.
        let result = serde_json::to_writer(writer, &self.reserved.request(START, &self.params));
        self.params["input_messages"][0]["content"] = Value::Null;
        result
    }
}

impl ProcessExternalAgentRunner {
    fn freeze_frame(
        &self,
        turn_id: &TurnId,
        fragments: &[String],
        resume: Option<&str>,
    ) -> Result<TurnFrame, Fault> {
        let mut params = json!({
            "session_id": self.ctx.key.session_id,
            "remote_generation": self.ctx.key.remote_generation,
            "model": self.ctx.provider_model,
            "workspace": self.ctx.workspace_cwd.to_str().ok_or_else(rejected)?,
            "external_agent": self.ctx.external_agent,
            "resume_remote_session_id": resume,
        });
        let token = ProcessTransport::turn_token()?;
        params["callback_token"] = json!(token);
        params["turn_id"] = json!(turn_id);
        params["expected_recovery_scope"] = json!(self.ctx.recovery_scope);
        params["model_timeout_ms"] = json!(self.ctx.model_timeout.as_millis());
        params["effective_idle_timeout_ms"] =
            json!(self.idle.unwrap_or(self.ctx.model_timeout).as_millis());
        params["excluded_env_vars"] = json!(self.ctx.environment_exclusions.names());
        params["reasoning"] = json!(self.ctx.reasoning);
        params["input_messages"] = json!([{"role":"user","content":null}]);
        params["host_tool_specs"] = json!(self.ctx.tool_specs);
        params["system_prompt_append"] = json!(
            self.capabilities
                .system_prompt_append
                .then(|| (self.ctx.system_prompt_append_builder)())
        );
        params["prompt_fragments"] = json!(fragments);
        params["approval_mode"] = json!(self.ctx.approval);
        if let Some(snapshot) = self.team_snapshot() {
            params["team_snapshot"] = Value::String(snapshot);
        }
        Ok(TurnFrame {
            reserved: self.transport.reserve_request_id(),
            token,
            params,
        })
    }

    pub(super) fn measure_text_bootstrap_frame(
        &self,
        turn_id: &TurnId,
        packed_prompt: &str,
        prompt_fragments: &[String],
        writer: &mut dyn std::io::Write,
    ) -> serde_json::Result<()> {
        let mut slot = self.bootstrap.lock().unwrap();
        let frame = match slot.as_mut() {
            Some(frame) => frame,
            None => slot.insert(self.freeze_frame(turn_id, prompt_fragments, None).map_err(
                |fault| serde_json::Error::io(std::io::Error::other(fault.message().to_owned())),
            )?),
        };
        frame.measure(packed_prompt, writer)
    }

    pub(super) fn start_frame(&self, req: &ExternalAgentTurnRequest) -> Result<TurnFrame, Fault> {
        let resume = self.resume_id(req)?;
        if let Some(frame) = self.bootstrap.lock().unwrap().take() {
            if !matches!(
                req.history_mode,
                ExternalTurnHistoryMode::TextBootstrap { .. }
            ) || frame.params["turn_id"] != json!(req.turn_id)
                || frame.params["prompt_fragments"] != json!(req.prompt_fragments)
            {
                return Err(rejected());
            }
            return Ok(frame);
        }
        self.freeze_frame(&req.turn_id, &req.prompt_fragments, resume)
    }
}
