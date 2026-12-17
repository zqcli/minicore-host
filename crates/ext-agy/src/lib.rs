//! Antigravity driver package for MiniCore.
mod adapter;
mod permissions;
mod profile;

pub use adapter::AgyAdapter;
use minicore_ext_acp::AcpDriver;
use minicore_host_core::extensions::{ExtensionPackage, ExtensionRegistrar};
use minicore_host_protocol::{ExtensionId, Fault};
pub use profile::{
    AgyConfig, AgyLaunchSpec, BuiltinToolsPolicy, MINICORE_BRIDGE_AGENT, expand_tilde,
    resolve_agy_launch, sync_minicore_bridge_plugin,
};
use std::sync::Arc;

pub fn agy_driver() -> AcpDriver {
    AcpDriver::new(Arc::new(AgyAdapter))
}

pub struct AgyPackage;
impl ExtensionPackage for AgyPackage {
    fn id(&self) -> ExtensionId {
        "agy".parse().unwrap()
    }
    fn register(&self, registrar: &mut ExtensionRegistrar) -> Result<(), Fault> {
        registrar.register_driver(Arc::new(agy_driver()))
    }
}
