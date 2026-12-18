use minicore_host_protocol::Fault;
use minicore_host_runtime::model::{Model, ModelDescriptor, ModelUsageSource};
use std::sync::Arc;

/// Bound once per configured model in a resource candidate. Runtime owns
/// individual attempts, tool execution and retries; the caller owns the lease.
pub trait ModelProvider: Send + Sync + 'static {
    fn extension_id(&self) -> &str;
    fn bind(
        &self,
        provider_model: &str,
        descriptor: ModelDescriptor,
        source: ModelUsageSource,
    ) -> Result<Arc<dyn Model>, Fault>;
}
