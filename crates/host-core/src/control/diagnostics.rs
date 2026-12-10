use super::ConnectionRegistry;
use minicore_host_protocol::Fault;
use minicore_host_runtime::diagnostics::{Context, EventData, Scope};

impl ConnectionRegistry {
    pub(super) fn diagnostic_context(&self) -> Context {
        Context {
            host_id: Some(self.host_id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
            ..Context::default()
        }
    }
    fn emit_access(
        &self,
        level: tracing::Level,
        name: &'static str,
        msg: &'static str,
        attrs: &'static [&'static str],
        data: EventData,
    ) {
        crate::diagnostics::Record::new(
            crate::diagnostics::event(level, Scope::Host, "host.access", name, msg, attrs),
            data.context(self.diagnostic_context()),
        )
        .emit();
    }
    pub(super) fn emit_connection_opened(
        &self,
        connection_number: u64,
        network: bool,
        can_operate: bool,
        control_revision: u64,
    ) {
        self.emit_access(
            tracing::Level::INFO,
            "transport.connection_opened",
            "Host connection opened",
            &[
                "connection_number",
                "transport",
                "can_operate",
                "control_revision",
            ],
            EventData::default()
                .attribute("connection_number", connection_number)
                .attribute("transport", if network { "network" } else { "local" })
                .attribute("can_operate", can_operate)
                .attribute("control_revision", control_revision),
        );
    }
    pub(super) fn emit_auth_rejected(&self, configured: bool, fault: &Fault) {
        self.emit_access(
            tracing::Level::WARN,
            "transport.auth_rejected",
            "Network connection authentication rejected",
            &["transport", "configured"],
            EventData::default()
                .fault(fault)
                .attribute("transport", "network")
                .attribute("configured", configured),
        );
    }
    pub(super) fn emit_connection_closed(
        &self,
        connection_number: u64,
        network: bool,
        released_operator: bool,
        control_revision: u64,
    ) {
        self.emit_access(
            tracing::Level::INFO,
            "transport.connection_closed",
            "Host connection closed",
            &[
                "connection_number",
                "transport",
                "released_operator",
                "control_revision",
            ],
            EventData::default()
                .attribute("connection_number", connection_number)
                .attribute("transport", if network { "network" } else { "local" })
                .attribute("released_operator", released_operator)
                .attribute("control_revision", control_revision),
        );
    }
    pub(super) fn emit_control_changed(
        &self,
        action: &'static str,
        connection_number: Option<u64>,
        operator_is_network: bool,
        control_revision: u64,
        revoked_connections: Option<u64>,
    ) {
        let mut data = EventData::default()
            .attribute("action", action)
            .attribute("operator_is_network", operator_is_network)
            .attribute("control_revision", control_revision);
        if let Some(n) = connection_number {
            data = data.attribute("connection_number", n);
        }
        if let Some(n) = revoked_connections {
            data = data.attribute("revoked_connections", n);
        }
        self.emit_access(
            tracing::Level::INFO,
            "host.control_changed",
            "Host operator control state changed",
            &[
                "action",
                "connection_number",
                "operator_is_network",
                "control_revision",
                "revoked_connections",
            ],
            data,
        );
    }
}
