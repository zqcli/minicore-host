//! Converts AGY ACP usage counters into MiniCore's `Usage`.

use super::protocol::AcpUsage;
use minicore_host_runtime::model::Usage;

/// Converts AGY ACP usage counters into MiniCore's `Usage` without double-counting
/// reasoning tokens (`outputTokens` in AGY includes `thoughtTokens`) or cached reads.
pub fn acp_usage_to_runtime(usage: &AcpUsage) -> Usage {
    let raw_input = usage.input_tokens;
    let cache_read = usage.cached_read_tokens;
    let cache_write = usage.cached_write_tokens;
    let thought = usage.thought_tokens;
    let gross_output = usage.output_tokens;
    let visible_output = match (gross_output, thought) {
        (Some(out), Some(t)) => Some(out.saturating_sub(t)),
        (Some(out), None) => Some(out),
        _ => None,
    };

    // Determine whether `inputTokens` already includes `cachedReadTokens` by
    // comparing against `totalTokens` (when reported).
    let (uncached_input, gross_prompt) = match (raw_input, cache_read, cache_write) {
        (Some(inp), cr, cw) => {
            let cr_v = cr.unwrap_or(0);
            let cw_v = cw.unwrap_or(0);
            let out_v = gross_output.unwrap_or(0);
            let input_is_gross = match usage.total_tokens {
                Some(tot) if cr_v > 0 || cw_v > 0 => {
                    inp.saturating_add(out_v) == tot && inp >= cr_v.saturating_add(cw_v)
                }
                _ => false,
            };
            if input_is_gross {
                (
                    Some(inp.saturating_sub(cr_v).saturating_sub(cw_v)),
                    Some(inp),
                )
            } else {
                (
                    Some(inp),
                    Some(inp.saturating_add(cr_v).saturating_add(cw_v)),
                )
            }
        }
        (None, _, _) => (None, None),
    };

    Usage::from_optional(uncached_input, visible_output, thought)
        .with_cache_read_tokens(cache_read)
        .with_cache_write_tokens(cache_write)
        .with_provider_total_tokens(usage.total_tokens)
        .with_provider_token_parts(gross_prompt, gross_output)
}
