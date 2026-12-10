use minicore_host_core::LogSettings;
use minicore_host_protocol::{Fault, LogLevel, LogOutput};
use minicore_host_runtime::diagnostics::{
    Context, EventData, EventSpec, Guard, Health, Options, Output, Scope, diagnostic_events,
};
use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tracing::Level;

static INSTALLED: AtomicBool = AtomicBool::new(false);

pub struct Diagnostics {
    guard: Guard,
}
impl Diagnostics {
    pub fn install(data_root: &Path, settings: LogSettings) -> Result<Self, &'static str> {
        validate_output(data_root, &settings.output)?;
        let output = match settings.output {
            LogOutput::Stderr => Output::Stderr,
            LogOutput::File { path } => Output::File(path.into()),
        };
        let options = Options {
            service: "minicore-host",
            service_version: Some(env!("CARGO_PKG_VERSION")),
            level: match settings.level {
                LogLevel::Error => Level::ERROR,
                LogLevel::Warn => Level::WARN,
                LogLevel::Info => Level::INFO,
                LogLevel::Debug => Level::DEBUG,
                LogLevel::Trace => Level::TRACE,
            },
            output,
        };
        let guard = minicore_host_runtime::diagnostics::install(options)
            .map_err(|_| "cannot initialize configured diagnostics")?;
        INSTALLED.store(true, Ordering::Relaxed);
        Ok(Self { guard })
    }
    pub fn health(&self) -> Health {
        self.guard.health()
    }
    pub fn finish(self) {
        let Self { guard } = self;
        // This bounds diagnostics only, never business draining or persistence.
        let _ = guard.shutdown(Duration::from_secs(1));
    }
}

fn validate_output(data_root: &Path, output: &LogOutput) -> Result<(), &'static str> {
    let LogOutput::File { path } = output else {
        return Ok(());
    };
    minicore_host_runtime::diagnostics::validate_file_output(data_root, Path::new(path))
}

diagnostic_events! {
    pub const STARTED: (
        Level::INFO,
        Scope::Host,
        "host.process",
        "host.started",
        "Host process started",
        ["stdio", "wss", "listen_port"]
    );
    pub const STATE: (
        Level::INFO,
        Scope::Host,
        "host.process",
        "host.shutdown_state",
        "Host shutdown state changed",
        ["lifecycle", "strategy"]
    );
    pub const SHUTDOWN_REQUESTED: (
        Level::INFO,
        Scope::Host,
        "host.process",
        "host.shutdown_requested",
        "Process requested graceful Host shutdown",
        ["reason"]
    );
    pub const STOPPED: (
        Level::INFO,
        Scope::Host,
        "host.process",
        "host.stopped",
        "Host execution, saves and cleanup stopped"
    );
    pub const DISCONNECTED: (
        Level::INFO,
        Scope::Host,
        "host.process",
        "transport.stdio_disconnected",
        "Stdio connection ended; Host ownership continues"
    );
    pub const TRANSPORT_FAILED: (
        Level::ERROR,
        Scope::Host,
        "host.process",
        "transport.failed",
        "Process transport failed",
        ["transport", "error_type", "error_code"]
    );
    pub const SHUTDOWN_BLOCKED: (
        Level::ERROR,
        Scope::Host,
        "host.process",
        "host.shutdown_blocked",
        "Host shutdown remains blocked by owner fault"
    );
    pub const STARTUP_FAILED: (
        Level::ERROR,
        Scope::Host,
        "host.process",
        "host.startup_failed",
        "Host process startup failed"
    );
    const PANICKED: (
        Level::ERROR,
        Scope::Host,
        "host.process",
        "process.panicked",
        "Process task panicked; controlled completion is not established"
    );
}

pub fn fault(spec: EventSpec, context: Context, fault: &Fault) {
    spec.emit(|| EventData::default().context(context).fault(fault));
}
pub fn panic() {
    if INSTALLED.load(Ordering::Relaxed) {
        PANICKED.emit(EventData::default);
    } else {
        eprintln!("minicore-host: internal process failure");
    }
}
