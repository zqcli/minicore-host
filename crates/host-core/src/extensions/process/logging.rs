use super::protocol::InitializeParams;
use crate::config::ProcessLogMode;
use minicore_host_protocol::LogLevel;
use minicore_host_runtime::diagnostics::{EventData, EventSpec, Scope};
use serde::{Deserialize, Deserializer, de::IntoDeserializer};
use serde_json::value::RawValue;
use tokio::time::Instant;
use tracing::Level;

const LOG: EventSpec = EventSpec {
    level: Level::INFO,
    scope: Scope::Host,
    component: "extension.process",
    event: "extension.log",
    message: "Extension log event",
    attributes: &["extension_id", "instance_id", "event_code", "detail_code"],
};
const BURST: f64 = 32.0;
const PER_SECOND: f64 = 64.0;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogParams {
    #[serde(deserialize_with = "level")]
    level: LogLevel,
    event_code: i64,
    #[serde(default, deserialize_with = "super::protocol::present")]
    detail_code: Option<i64>,
}

// Serde also accepts externally tagged objects for unit variants. The log
// boundary allows only a scalar level, even when the tag itself is known.
fn level<'de, D: Deserializer<'de>>(d: D) -> Result<LogLevel, D::Error> {
    LogLevel::deserialize(String::deserialize(d)?.into_deserializer())
}

/// Owned by the single stdout reader. Rate-limit before decoding untrusted params.
pub(super) struct ProcessLogger {
    extension_id: String,
    instance_id: u64,
    last: Instant,
    tokens: f64,
}

impl ProcessLogger {
    pub fn new(params: &InitializeParams) -> Option<Self> {
        (params.logging == ProcessLogMode::Host).then(|| Self {
            extension_id: params.extension_id.clone(),
            instance_id: params.instance_id,
            last: Instant::now(),
            tokens: BURST,
        })
    }

    pub fn emit(&mut self, raw: &RawValue) {
        let now = Instant::now();
        self.tokens = (self.tokens + (now - self.last).as_secs_f64() * PER_SECOND).min(BURST);
        self.last = now;
        if self.tokens < 1.0 {
            return;
        }
        self.tokens -= 1.0;
        let raw = raw.get();
        if !raw.starts_with('{') {
            return;
        }
        let Ok(params) = serde_json::from_str::<LogParams>(raw) else {
            return;
        };
        let level = match params.level {
            LogLevel::Trace => Level::TRACE,
            LogLevel::Debug => Level::DEBUG,
            LogLevel::Info => Level::INFO,
            LogLevel::Warn => Level::WARN,
            LogLevel::Error => Level::ERROR,
        };
        EventSpec { level, ..LOG }.emit(|| {
            let data = EventData::default()
                .attribute("extension_id", self.extension_id.as_str())
                .attribute("instance_id", self.instance_id)
                .attribute("event_code", params.event_code);
            match params.detail_code {
                Some(detail) => data.attribute("detail_code", detail),
                None => data,
            }
        });
    }
}
