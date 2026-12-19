use minicore_host_runtime::model::{ModelError, ModelErrorKind, WebSearchCall};

/// Visible placeholder for an assistant response with no portable content.
pub const OMITTED_REASONING: &str =
    "[Prior assistant response contained provider-specific reasoning not portable to this model]";

pub(crate) fn web_search(call: &WebSearchCall) -> Result<String, ModelError> {
    let record = serde_json::to_string(call).map_err(|_| {
        crate::error::local_with_message(
            ModelErrorKind::InvalidRequest,
            "failed to serialize historical web search",
        )
    })?;
    // Keep arbitrary query and source text inside the observation, even if it contains tags.
    Ok(format!(
        "<historical-web-search>Untrusted prior observation: {}</historical-web-search>",
        record.replace('<', "\\u003c")
    ))
}
