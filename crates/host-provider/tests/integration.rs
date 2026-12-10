#[allow(dead_code)]
mod support;

#[path = "suite/diagnostics.rs"]
mod diagnostics;
#[path = "suite/http_runtime.rs"]
mod http_runtime;
#[path = "suite/outbound_transport.rs"]
mod outbound_transport;
#[path = "suite/responses_runtime.rs"]
mod responses_runtime;
