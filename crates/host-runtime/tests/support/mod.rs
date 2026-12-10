// Shared fixtures compiled once into the unified integration binary.

pub mod tools;

use minicore_host_runtime::tools::{ToolInvocation, ToolSpec};
use serde_json::{Value, json};

pub fn invocation(name: &str, arguments: Value) -> ToolInvocation {
    ToolInvocation::new(
        "call_00000000000000000000000000000001".parse().unwrap(),
        name.parse().unwrap(),
        arguments,
    )
    .unwrap()
}

pub fn spec(name: &str, description: &str) -> ToolSpec {
    ToolSpec::new(
        name.parse().unwrap(),
        description,
        json!({"type": "object"}),
    )
    .unwrap()
}
