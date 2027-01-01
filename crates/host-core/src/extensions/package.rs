use super::{CommandBinding, CommandProvider, ExternalAgentDriver, ToolProvider};
use crate::{BeforePromptHook, BeforeToolcallHook, HookRegistry, ObserveHook, ToolId};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ExtensionHealthState, ExtensionId, ExternalAgentId, Fault, FaultKind,
};
use minicore_host_runtime::tools::ToolSpec;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExtensionInstanceId(pub u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionHealth {
    pub state: ExtensionHealthState,
}

pub trait ExtensionInstance: Send + Sync + 'static {
    fn instance_id(&self) -> ExtensionInstanceId;
    fn extension_id(&self) -> &ExtensionId;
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
pub(super) type ToolBindings = BTreeMap<String, (ToolId, ToolSpec, ToolBinder)>;

#[derive(Clone)]
pub(crate) enum ToolBinder {
    Builtin(Arc<dyn ToolProvider>),
    Process(Arc<super::process::ProcessToolProvider>),
}

impl ToolBinder {
    pub(crate) fn bind(
        &self,
        id: &ToolId,
        spec: &ToolSpec,
        ctx: super::ToolBindContext,
        capability: Option<crate::TurnCapability>,
    ) -> Result<Arc<dyn minicore_host_runtime::tools::Tool>, Fault> {
        match self {
            Self::Builtin(provider) => provider.bind(id, ctx),
            Self::Process(provider) => provider.bind(spec, ctx, capability),
        }
    }
}

#[derive(Default)]
pub(super) struct PackageContributions {
    pub model_provider: Option<Arc<dyn super::ModelProvider>>,
    pub driver: Option<(ExternalAgentId, Arc<dyn ExternalAgentDriver>)>,
    pub process_driver: Option<Arc<super::process::ProcessExternalAgentDriver>>,
    pub tools: ToolBindings,
    pub commands: BTreeMap<String, CommandBinding>,
    pub hooks: HookRegistry,
}

/// A package can only stage its own declarations. Any rejected declaration
/// aborts the transaction even if the package discards the error.
pub struct PackageRegistrar {
    extension_id: ExtensionId,
    pending: Result<PackageContributions, Fault>,
}

impl PackageRegistrar {
    pub(super) fn collect(
        id: ExtensionId,
        register: impl FnOnce(&mut Self) -> Result<(), Fault>,
    ) -> Result<PackageContributions, Fault> {
        let mut registrar = Self {
            extension_id: id,
            pending: Ok(PackageContributions::default()),
        };
        register(&mut registrar)?;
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

    pub(super) fn register_process_driver(
        &mut self,
        driver: Arc<super::process::ProcessExternalAgentDriver>,
    ) -> Result<(), Fault> {
        use super::ExternalAgentDriver as _;
        let id = driver.id().clone();
        let owner = id.to_string();
        let erased: Arc<dyn ExternalAgentDriver> = driver.clone();
        self.stage(&owner, |pending| {
            if pending.driver.is_some() {
                return Err(invalid("duplicate external agent driver"));
            }
            pending.driver = Some((id, erased));
            pending.process_driver = Some(driver);
            Ok(())
        })
    }

    pub fn register_model_provider(
        &mut self,
        provider: Arc<dyn super::ModelProvider>,
    ) -> Result<(), Fault> {
        self.stage(provider.extension_id(), |pending| {
            if pending.model_provider.replace(provider.clone()).is_some() {
                return Err(invalid("duplicate model provider"));
            }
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
        self.register_tools(
            provider.extension_id(),
            || provider.specs(),
            ToolBinder::Builtin(provider.clone()),
        )
    }

    pub(super) fn register_tools(
        &mut self,
        owner: &str,
        specs: impl FnOnce() -> Vec<ToolSpec>,
        provider: ToolBinder,
    ) -> Result<(), Fault> {
        self.stage(owner, |pending| {
            for spec in specs() {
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
            pending.hooks.register_before_prompt(hook.clone())
        })
    }
    pub fn register_before_toolcall(
        &mut self,
        hook: Arc<dyn BeforeToolcallHook>,
    ) -> Result<(), Fault> {
        self.stage(hook.meta().extension_id, |pending| {
            pending.hooks.register_before_toolcall(hook.clone())
        })
    }
    pub fn register_observe(&mut self, hook: Arc<dyn ObserveHook>) -> Result<(), Fault> {
        self.stage(hook.meta().extension_id, |pending| {
            pending.hooks.register_observe(hook.clone())
        })
    }
}

pub(super) fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
}
