//! Thin JSON-RPC wire envelopes. Business types remain identical to local
//! results, and these types contain no caller context or waiting options.
use crate::Fault;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum JsonRpcVersion {
    #[serde(rename = "2.0")]
    V2,
}
/// Transport-only correlation, independent of MessageId and OperationId.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RpcId {
    String(String),
    Integer(i64),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcRequest<P = Value, Id = RpcId, M = String> {
    pub jsonrpc: JsonRpcVersion,
    pub id: Id,
    pub method: M,
    pub params: P,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcNotification<P = Value, M = String> {
    pub jsonrpc: JsonRpcVersion,
    pub method: M,
    pub params: P,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcSuccess<T, Id = RpcId> {
    pub jsonrpc: JsonRpcVersion,
    pub id: Id,
    /// The entire typed result, not a serialized local Result::Ok wrapper.
    pub result: T,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcFailure<E = RpcError, Id = RpcId> {
    pub jsonrpc: JsonRpcVersion,
    /// Null is reserved for protocol errors that could not identify a request.
    #[serde(
        deserialize_with = "crate::nullable",
        bound(deserialize = "Id: Deserialize<'de>")
    )]
    pub id: Option<Id>,
    pub error: E,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "D: Deserialize<'de>"))]
pub struct RpcErrorObject<D> {
    /// JSON-RPC code, separate from data.code's registered business semantics.
    pub code: i64,
    pub message: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::present"
    )]
    pub data: Option<D>,
}
pub type RpcError = RpcErrorObject<Fault>;
impl RpcError {
    /// The implementation-defined JSON-RPC server-error range carries a full
    /// Fault in data; it never replaces the business code with a protocol code.
    pub fn business(fault: Fault) -> Self {
        Self {
            code: -32000,
            message: "Business operation failed".into(),
            data: Some(fault),
        }
    }
}

/// Extension errors accept peer-specific data and extra fields. Only the
/// protocol adapter may select message or data for user-facing diagnostics.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct RpcRawError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}
impl fmt::Display for RpcRawError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "remote JSON-RPC error ({})", self.code)
    }
}
impl fmt::Debug for RpcRawError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Strict variants reject a response with both result and error. An accepted
/// receipt with start_error or partial creation facts still belongs to Success.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RpcResponse<T, E = RpcError, Id = RpcId> {
    Success(RpcSuccess<T, Id>),
    Failure(RpcFailure<E, Id>),
}
impl<T> RpcResponse<T> {
    pub fn success(id: RpcId, result: T) -> Self {
        Self::Success(RpcSuccess {
            jsonrpc: JsonRpcVersion::V2,
            id,
            result,
        })
    }
    pub fn business_failure(id: RpcId, fault: Fault) -> Self {
        Self::Failure(RpcFailure {
            jsonrpc: JsonRpcVersion::V2,
            id: Some(id),
            error: RpcError::business(fault),
        })
    }
}
