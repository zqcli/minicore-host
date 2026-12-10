//! The application owns process facilities; business execution stays in Host.
#![forbid(unsafe_code)]

#[path = "app/cli.rs"]
mod cli;
#[path = "app/diagnostics.rs"]
mod diagnostics;
#[path = "app/process.rs"]
mod process;
#[path = "app/signals.rs"]
mod signals;
#[path = "app/transport.rs"]
mod transport;

use minicore_host_protocol::{CallError, Fault, FaultKind};
use std::process::ExitCode;

fn main() -> ExitCode {
    // Panic payloads can include private configuration or execution content.
    std::panic::set_hook(Box::new(|_| {
        diagnostics::panic();
    }));
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("minicore-host: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), CallError> {
    let Some(options) = cli::Options::parse(std::env::args_os().skip(1))
        .map_err(|message| Fault::new(FaultKind::HostConfigInvalid, message))?
    else {
        eprintln!("{}", cli::HELP);
        return Ok(());
    };
    // A local Host waits on I/O; it needs no thread/allocator arena per CPU.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "cannot initialize the execution runtime",
            )
        })?;
    let mut diagnostics = None;
    let result = runtime.block_on(process::run(options, &mut diagnostics));
    // The stopped barrier has joined business work. Tokio's parked stdin read
    // is not cancellable and must not hold an otherwise stopped process alive.
    runtime.shutdown_background();
    if let Some(diagnostics) = diagnostics {
        diagnostics.finish();
    }
    result
}
