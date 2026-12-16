use super::{CommandBinding, CommandProvider, ExternalAgentDriver, QuotaProvider, ToolProvider};
use crate::{BeforePromptHook, BeforeToolcallHook, HookRegistry, ObserveHook, ToolId};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ExtensionHealthState, ExtensionId, ExtensionKind, ExternalAgentId, Fault, FaultKind,
};
use minicore_host_runtime::tools::ToolSpec;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExtensionInstanceId(pub u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionHealth {
    pub state: ExtensionHealthState,
    pub detail: Option<String>,
}

pub trait ExtensionInstance: Send + Sync + 'static {
    fn instance_id(&self) -> ExtensionInstanceId;
    fn extension_id(&self) -> &ExtensionId;
    fn kind(&self) -> ExtensionKind;
    fn health(&self) -> ExtensionHealth;
    /// Signal cancellation without blocking; shutdown confirms cleanup separately.
    fn begin_force_shutdown(&self) {}
    fn shutdown(&self) -> BoxFuture<'_, Result<(), Fault>>;
}

pub trait ExtensionPackage {
    fn id(&self) -> ExtensionId;
    fn register(&self, registrar: &mut PackageRegistrar) -> Result<(), Fault>;
}

pub type ExtensionRegistrar = PackageRegistrar;
pub(super) type ToolBindings = BTreeMap<String, (ToolId, ToolSpec, Arc<dyn ToolProvider>)>;

#[derive(Default)]
pub(super) struct PackageContributions {
    pub driver: Option<(ExternalAgentId, Arc<dyn ExternalAgentDriver>)>,
    pub quota: Option<(ExternalAgentId, Arc<dyn QuotaProvider>)>,
    pub tools: ToolBindings,
    pub commands: BTreeMap<String, CommandBinding>,
    pub hooks: HookRegistry,
    pub hook_ids: crate::config::ExtensionRequirements,
}

/// A package can only stage its own declarations. Any rejected declaration
/// aborts the transaction even if the package discards the error.
pub struct PackageRegistrar {
    extension_id: ExtensionId,
    pending: Result<PackageContributions, Fault>,
}

impl PackageRegistrar {
    pub(super) fn collect(
        package: &dyn ExtensionPackage,
        id: ExtensionId,
    ) -> Result<PackageContributions, Fault> {
        let mut registrar = Self {
            extension_id: id,
            pending: Ok(PackageContributions::default()),
        };
        package.register(&mut registrar)?;
        registrar.pending
    }

    fn stage(
        &mut self,
        owner: &str,
        add: impl FnOnce(&mut PackageContributions) -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        let pending = self.pending.as_mut().map_err(|fault| fault.clone())?;
        let result = if self.extension_id.as_str() == owner {
            add(pending)
        } else {
            Err(invalid(format!(
                "contribution does not belong to package {}",
                self.extension_id
            )))
        };
        if let Err(fault) = &result {
            self.pending = Err(fault.clone());
        }
        result
    }

    pub fn register_driver(&mut self, driver: Arc<dyn ExternalAgentDriver>) -> Result<(), Fault> {
        let id = driver.id();
        self.stage(id.as_str(), |pending| {
            if pending.driver.is_some() {
                return Err(invalid("duplicate external agent driver"));
            }
            pending.driver = Some((id.clone(), driver.clone()));
            Ok(())
        })
    }

    pub fn register_quota(
        &mut self,
        id: ExternalAgentId,
        provider: Arc<dyn QuotaProvider>,
    ) -> Result<(), Fault> {
        self.stage(id.as_str(), |pending| {
            if pending.quota.is_some() {
                return Err(invalid("duplicate quota provider"));
            }
            pending.quota = Some((id.clone(), provider));
            Ok(())
        })
    }

    pub fn register_command_provider(
        &mut self,
        provider: Arc<dyn CommandProvider>,
    ) -> Result<(), Fault> {
        self.stage(provider.extension_id(), |pending| {
            for description in provider.commands() {
                let name = &description.name;
                if !(1..=64).contains(&name.len())
                    || !name.as_bytes()[0].is_ascii_alphanumeric()
                    || !name
                        .bytes()
                        .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
                    || pending.commands.contains_key(name)
                {
                    return Err(invalid("invalid or duplicate extension command name"));
                }
                pending.commands.insert(
                    name.clone(),
                    CommandBinding {
                        description,
                        provider: provider.clone(),
                    },
                );
            }
            Ok(())
        })
    }

    pub fn register_tool_provider(&mut self, provider: Arc<dyn ToolProvider>) -> Result<(), Fault> {
        let owner = provider.extension_id();
        self.stage(owner, |pending| {
            for spec in provider.specs() {
                // ToolSpec only accepts a validated runtime ToolName.
                let id = ToolId {
                    extension_id: owner.into(),
                    name: spec.name().clone(),
                };
                let name = id.name.as_str();
                if id.is_reserved() || pending.tools.contains_key(name) {
                    return Err(invalid(format!(
                        "reserved or duplicate extension tool {name}"
                    )));
                }
                pending
                    .tools
                    .insert(name.to_owned(), (id, spec, provider.clone()));
            }
            Ok(())
        })
    }

    pub fn register_before_prompt(&mut self, hook: Arc<dyn BeforePromptHook>) -> Result<(), Fault> {
        self.stage(hook.meta().extension_id, |pending| {
            pending.hooks.register_before_prompt(hook.clone())?;
            pending
                .hook_ids
                .hooks_before_prompt
                .push(hook.meta().hook_id.into());
            Ok(())
        })
    }
    pub fn register_before_toolcall(
        &mut self,
        hook: Arc<dyn BeforeToolcallHook>,
    ) -> Result<(), Fault> {
        self.stage(hook.meta().extension_id, |pending| {
            pending.hooks.register_before_toolcall(hook.clone())?;
            pending
                .hook_ids
                .hooks_before_toolcall
                .push(hook.meta().hook_id.into());
            Ok(())
        })
    }
    pub fn register_observe(&mut self, hook: Arc<dyn ObserveHook>) -> Result<(), Fault> {
        self.stage(hook.meta().extension_id, |pending| {
            pending.hooks.register_observe(hook.clone())?;
            pending
                .hook_ids
                .hooks_observe
                .push(hook.meta().hook_id.into());
            Ok(())
        })
    }
}

pub(super) fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
}
