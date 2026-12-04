use crate::{
    cli::Options,
    diagnostics::{self, Diagnostics},
    signals::Signals,
    transport,
};
use minicore_host_core::{Host, HostProcessControl, HostProcessSnapshot};
use minicore_host_diagnostics::{Context, EventData};
use minicore_host_protocol::{
    CallError, Fault, FaultKind, HostLifecycle, HostShutdownRequest, HostShutdownStrategy,
    OperationId,
};
use minicore_host_resources::HostResourceBuilder;
use std::sync::Arc;
use tokio::task::JoinSet;

pub async fn run(options: Options, diagnostics: &mut Option<Diagnostics>) -> Result<(), CallError> {
    let mut signals = Signals::new().map_err(|error| {
        Fault::new(
            FaultKind::HostInternalUnexpected,
            format!("cannot initialize process signals: {error}"),
        )
    })?;
    let mut network = None;
    let host =
        Host::open_directory_configured(&options.data_root, &options.config_dir, |config| async {
            *diagnostics = Some(
                tokio::task::spawn_blocking({
                    let settings = config.logging.clone();
                    let data_root = options.data_root.clone();
                    move || Diagnostics::install(&data_root, settings)
                })
                .await
                .map_err(|_| {
                    Fault::new(
                        FaultKind::HostInternalUnexpected,
                        "diagnostic initialization worker failed",
                    )
                })?
                .map_err(|message| Fault::new(FaultKind::HostConfigInvalid, message))?,
            );
            network = transport::prepare(&options, &config.remote).await?;
            HostResourceBuilder::builtins()?.prepare(config).await
        })
        .await
        .inspect_err(|fault| {
            diagnostics::fault(diagnostics::STARTUP_FAILED, Context::default(), fault);
        })?;
    if let Some(diagnostics) = diagnostics.as_ref() {
        // This fresh Host has no binding. It receives only a read-only handle;
        // neither binding nor its later shutdown owns the process writer.
        let _ = host.bind_logging_health(diagnostics.health());
    }
    let control = host.process_control();
    let mut current = control.snapshot()?;
    let context = context(&current);
    let listen_port = network
        .as_ref()
        .and_then(|(listener, _)| listener.local_addr().ok())
        .map(|address| u64::from(address.port()));
    let wss = network.is_some();
    let mut transports = JoinSet::new();
    if options.stdio {
        let host = Arc::clone(&host);
        transports.spawn(async move {
            (
                "stdio",
                minicore_host_transport::serve_stdio(host, tokio::io::stdin(), tokio::io::stdout())
                    .await
                    .map_err(|error| CallError::Connection {
                        message: error.to_string(),
                    }),
            )
        });
    }
    if let Some((listener, tls)) = network {
        let host = Arc::clone(&host);
        transports.spawn(async move {
            (
                "wss",
                minicore_host_transport::serve_wss(host, listener, tls).await,
            )
        });
    }
    diagnostics::STARTED.emit(|| {
        let mut data = EventData::default()
            .context(context.clone())
            .attribute("stdio", options.stdio)
            .attribute("wss", wss);
        if let Some(port) = listen_port {
            data = data.attribute("listen_port", port);
        }
        data
    });
    let mut failure = None;
    while current.lifecycle != HostLifecycle::Stopped {
        tokio::select! {
            next = control.changed(&current) => {
                current = next?;
                diagnostics::STATE.emit(|| EventData::default().context(context.clone())
                    .attribute("lifecycle", lifecycle(current.lifecycle))
                    .attribute("strategy", strategy(current.shutdown_strategy)));
                if let Some(fault) = &current.shutdown_fault {
                    diagnostics::fault(diagnostics::SHUTDOWN_BLOCKED, context.clone(), fault);
                }
            }
            _ = signals.recv() => {
                request_shutdown(&control, &context, "signal")?;
            }
            Some(result) = transports.join_next(), if !transports.is_empty() => {
                let (name, result) = match result {
                    Ok(result) => result,
                    Err(_) => ("task", Err(Fault::new(
                        FaultKind::HostInternalUnexpected,
                        "transport task ended unexpectedly",
                    ).into())),
                };
                let result = if name == "wss" && result.is_ok() {
                    Err(Fault::new(FaultKind::HostInternalUnexpected, "WSS listener ended unexpectedly").into())
                } else {
                    result
                };
                if let Err(error) = result {
                    diagnostics::TRANSPORT_FAILED.emit(|| EventData::default()
                        .context(context.clone())
                        .attribute("transport", name)
                        .attribute("error_type", error.type_name())
                        .attribute("error_code", u64::from(error.code())));
                    failure.get_or_insert(error);
                }
                if name == "stdio" {
                    diagnostics::DISCONNECTED.emit(|| EventData::default().context(context.clone()));
                } else {
                    request_shutdown(&control, &context, "transport_failure")?;
                }
            }
        }
    }
    // Transport cancellation cannot cancel business work: the actual Host
    // stopped barrier has already retired every accepted execution and save.
    transports.abort_all();
    while transports.join_next().await.is_some() {}
    diagnostics::STOPPED.emit(|| EventData::default().context(context));
    drop(host);
    failure.map_or(Ok(()), Err)
}

fn request_shutdown(
    control: &HostProcessControl,
    context: &Context,
    reason: &'static str,
) -> Result<(), Fault> {
    let operation_id = OperationId::new().map_err(|_| {
        Fault::new(
            FaultKind::HostInternalUnexpected,
            "cannot allocate shutdown operation identity",
        )
    })?;
    control.shutdown(HostShutdownRequest {
        operation_id: operation_id.clone(),
        strategy: HostShutdownStrategy::Graceful,
    })?;
    // Observers may use this event as an acceptance barrier. Emit it only
    // after the Host has committed its lifecycle transition.
    diagnostics::SHUTDOWN_REQUESTED.emit(|| {
        EventData::default()
            .context(Context {
                operation_id: Some(operation_id),
                ..context.clone()
            })
            .attribute("reason", reason)
    });
    Ok(())
}
fn context(snapshot: &HostProcessSnapshot) -> Context {
    Context {
        host_id: Some(snapshot.host_id.clone()),
        host_incarnation: Some(snapshot.host_incarnation.clone()),
        ..Context::default()
    }
}
fn lifecycle(value: HostLifecycle) -> &'static str {
    match value {
        HostLifecycle::Starting => "starting",
        HostLifecycle::Running => "running",
        HostLifecycle::Draining => "draining",
        HostLifecycle::Stopping => "stopping",
        HostLifecycle::Stopped => "stopped",
    }
}
fn strategy(value: Option<HostShutdownStrategy>) -> &'static str {
    match value {
        None => "none",
        Some(HostShutdownStrategy::Graceful) => "graceful",
        Some(HostShutdownStrategy::Force) => "force",
    }
}
