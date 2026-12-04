use crate::cli::Options;
use minicore_host_core::RemoteSettings;
use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_transport::{load_tls_server_config, tls};
use std::sync::Arc;
use tokio::net::TcpListener;

pub type Network = (TcpListener, Arc<tls::ServerConfig>);

pub async fn prepare(options: &Options, remote: &RemoteSettings) -> Result<Option<Network>, Fault> {
    let Some(address) = remote.listen else {
        if options.tls.is_some() {
            return Err(invalid("TLS files require a configured remote listener"));
        }
        if !options.stdio {
            return Err(invalid("enable --stdio or configure a remote listener"));
        }
        return Ok(None);
    };
    let (cert, key) = options
        .tls
        .clone()
        .ok_or_else(|| invalid("configured WSS listener requires --tls-cert and --tls-key"))?;
    let tls = tokio::task::spawn_blocking(move || load_tls_server_config(&cert, &key))
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "TLS preparation worker failed",
            )
        })?
        .map_err(invalid)?;
    let listener = TcpListener::bind(address)
        .await
        .map_err(|error| invalid(format!("cannot bind configured WSS listener: {error}")))?;
    Ok(Some((listener, tls)))
}

fn invalid(message: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostConfigInvalid, message)
}
