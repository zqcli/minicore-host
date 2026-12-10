//! Process-owned, structured MiniCore diagnostics.
//!
//! The application installs one subscriber, retains its [`Guard`], and shuts it
//! down **after** business cleanup. Hosts only clone [`Health`], never the guard.
//! Diagnostics do not acknowledge business persistence or change a business
//! Fault. See the crate README for the intentionally small output contract.
//!
//! ```
//! use minicore_host_runtime::diagnostics::{Context, EventData, EventSpec, Scope};
//! use tracing::Level;
//!
//! const STARTED: EventSpec = EventSpec {
//!     level: Level::INFO,
//!     scope: Scope::Host,
//!     component: "host.owner",
//!     event: "host.started",
//!     message: "Host started",
//!     attributes: &["mode"],
//! };
//! // The owner supplies its real identity; no IDs are generated for logging.
//! let context = Context::default();
//! let work = context.instrument(async {
//!     STARTED.emit(|| EventData::default().attribute("mode", "memory"));
//! });
//! # drop(work);
//! ```

mod backend;
mod record;
mod subscriber;

pub use backend::{Guard, Health, LoggingState, LoggingStatus, ShutdownOutcome};
pub use record::{Context, EventData, EventSpec, LogScalar, LogValue, Scope};
#[doc(hidden)]
pub use subscriber::capture_emitted_record;

/// Declares reviewed [`EventSpec`] constants without repeating field boilerplate.
#[macro_export]
macro_rules! diagnostic_events {
    ($(
        $vis:vis const $name:ident: (
            $level:expr,
            $scope:expr,
            $component:expr,
            $event:expr,
            $message:expr
            $(, [$($attr:expr),* $(,)?])?
        );
    )+) => {
        $(
            $vis const $name: $crate::diagnostics::EventSpec = $crate::diagnostics::EventSpec {
                level: $level,
                scope: $scope,
                component: $component,
                event: $event,
                message: $message,
                attributes: &[$($($attr),*)?],
            };
        )+
    };
}
pub use crate::diagnostic_events;

use std::{
    fmt,
    fs::{File, OpenOptions},
    io,
    path::{Path, PathBuf},
};
use tracing::{Dispatch, Level};
use tracing_subscriber::prelude::*;

/// Application-selected destination. Stdout is deliberately not an option.
#[derive(Debug)]
pub enum Output {
    Stderr,
    /// Append to exactly this path. The parent directory must already exist.
    /// The writer exclusively locks the actual file until its work has ended.
    File(PathBuf),
}

/// Startup settings, mapped by the application from its existing configuration.
/// This is not a new serializable configuration or environment-filter platform.
#[derive(Debug)]
pub struct Options {
    pub service: &'static str,
    pub service_version: Option<&'static str>,
    pub level: Level,
    pub output: Output,
}

impl Options {
    /// INFO-level JSONL to stderr. Environment variables do not override this.
    pub const fn new(service: &'static str) -> Self {
        Self {
            service,
            service_version: None,
            level: Level::INFO,
            output: Output::Stderr,
        }
    }
}

/// Startup errors are explicit and contain no path, credentials, or raw error
/// object. There is no alternate output or directory fallback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InitError {
    EmptyService,
    OpenOutput(io::ErrorKind),
    LockOutput(io::ErrorKind),
    StartWorker(io::ErrorKind),
    SubscriberAlreadyInstalled,
}

impl fmt::Display for InitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyService => f.write_str("diagnostic service name is empty"),
            Self::OpenOutput(kind) => write!(f, "cannot open diagnostic output ({kind:?})"),
            Self::LockOutput(kind) => {
                write!(f, "cannot exclusively lock diagnostic output ({kind:?})")
            }
            Self::StartWorker(kind) => write!(f, "cannot start diagnostic worker ({kind:?})"),
            Self::SubscriberAlreadyInstalled => {
                f.write_str("a process tracing subscriber is already installed")
            }
        }
    }
}
impl std::error::Error for InitError {}

/// Prepare a subscriber without changing process-global tracing state.
///
/// Embedding applications can use the returned dispatch with their own tracing
/// lifecycle. Retain the guard until application exit, after all Hosts finish.
/// This function does not create directories, rotate files, or sync business
/// storage. Discarding the dispatch does not replace the explicit guard shutdown.
pub fn prepare(options: Options) -> Result<(Dispatch, Guard), InitError> {
    if options.service.trim().is_empty() {
        return Err(InitError::EmptyService);
    }
    match &options.output {
        Output::Stderr => prepare_writer(options, io::stderr(), |_| Ok(())),
        Output::File(path) => {
            let mut opening = OpenOptions::new();
            opening.create(true).append(true);
            // Windows file locking requires read or write access, not append alone.
            #[cfg(windows)]
            opening.read(true);
            let writer = opening
                .open(path)
                .map_err(|error| InitError::OpenOutput(error.kind()))?;
            prepare_file(options, writer)
        }
    }
}

/// Install the process subscriber exactly once, from the application entrypoint.
/// An existing subscriber is an explicit error, never silently ignored.
pub fn install(options: Options) -> Result<Guard, InitError> {
    let (dispatch, guard) = prepare(options)?;
    tracing::dispatcher::set_global_default(dispatch)
        .map_err(|_| InitError::SubscriberAlreadyInstalled)?;
    Ok(guard)
}

fn prepare_file(options: Options, writer: File) -> Result<(Dispatch, Guard), InitError> {
    writer.try_lock().map_err(|error| {
        InitError::LockOutput(match error {
            std::fs::TryLockError::WouldBlock => io::ErrorKind::WouldBlock,
            std::fs::TryLockError::Error(error) => error.kind(),
        })
    })?;
    prepare_writer(options, writer, File::unlock)
}

fn prepare_writer<W: io::Write + Send + 'static>(
    options: Options,
    writer: W,
    release: fn(&W) -> io::Result<()>,
) -> Result<(Dispatch, Guard), InitError> {
    let (sender, guard) =
        backend::start(writer, release).map_err(|error| InitError::StartWorker(error.kind()))?;
    let layer = subscriber::DiagnosticsLayer::new(options, sender);
    Ok((
        Dispatch::new(tracing_subscriber::registry().with(layer)),
        guard,
    ))
}

/// Validate that a file diagnostic output path does not target Host business
/// storage (`host.json`, `agents/`, `sessions/`, or `usage/` under `data_root`).
///
/// The returned error is a static summary that never includes configured paths.
pub fn validate_file_output(data_root: &Path, path: &Path) -> Result<(), &'static str> {
    let root = std::fs::canonicalize(data_root).map_err(|_| "cannot resolve Host data root")?;
    let resolved = match std::fs::symlink_metadata(path) {
        Ok(_) => std::fs::canonicalize(path).map_err(|_| "cannot resolve diagnostic output")?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let parent = path
                .parent()
                .ok_or("cannot resolve diagnostic output parent")?;
            let name = path
                .file_name()
                .ok_or("cannot resolve diagnostic output file")?;
            std::fs::canonicalize(parent)
                .map_err(|_| "cannot resolve diagnostic output parent")?
                .join(name)
        }
        Err(_) => return Err("cannot inspect diagnostic output"),
    };
    // HostStore owns host.json, agents, sessions, and usage indexes. A separate
    // log file remains valid; diagnostics must never append to business records.
    if resolved == root.join("host.json")
        || resolved.starts_with(root.join("agents"))
        || resolved.starts_with(root.join("sessions"))
        || resolved.starts_with(root.join("usage"))
    {
        return Err("diagnostic output conflicts with Host business storage");
    }
    Ok(())
}

#[cfg(test)]
mod output_validation_tests {
    use super::*;

    #[test]
    fn rejects_business_storage_including_usage_and_allows_separate_log_files() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir_all(root.join("agents")).unwrap();
        std::fs::create_dir_all(root.join("sessions").join("s")).unwrap();
        std::fs::create_dir_all(root.join("usage")).unwrap();
        std::fs::create_dir_all(root.join("logs")).unwrap();
        for forbidden in [
            root.join("host.json"),
            root.join("agents/a.json"),
            root.join("sessions/s/history.jsonl"),
            root.join("usage/index.json"),
            root.join("usage/ephemeral.jsonl"),
        ] {
            assert_eq!(
                validate_file_output(root, &forbidden),
                Err("diagnostic output conflicts with Host business storage"),
                "expected conflict for {forbidden:?}"
            );
        }
        for allowed in [root.join("diagnostics.jsonl"), root.join("logs/host.log")] {
            assert!(
                validate_file_output(root, &allowed).is_ok(),
                "expected allowed path for {allowed:?}"
            );
        }
    }
}
