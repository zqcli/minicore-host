//! Stateless reverse RPC adapter. The process transport owns all forwarding tasks.
use crate::diagnostics::Call;
use crate::operations::{dispatch_bounded, encode_bounded, protocol_error};
use minicore_host_core::{
    AutomationRpcDispatcher, AutomationRpcFuture, AutomationRpcOutcome, CallerContext, Host,
};
use minicore_host_protocol::*;
use serde_json::Value;
use std::sync::Arc;
use tracing::Instrument;

pub(crate) struct HostAutomationDispatcher;

impl AutomationRpcDispatcher for HostAutomationDispatcher {
    fn dispatch(
        &self,
        host: Arc<Host>,
        caller: CallerContext,
        id: String,
        method: String,
        params: Value,
        max_frame_bytes: usize,
    ) -> AutomationRpcFuture {
        Box::pin(async move {
            let id = RpcId::String(id);
            let mut diagnostic = Call::server(Default::default(), &method, &params);
            let mut result = async {
                use Method::*;
                match method.parse::<Method>() {
                    Ok(EventsSubscribe) => {
                        let req = serde_json::from_value::<SubscribeRequest>(params)
                            .map_err(|_| protocol_error(-32602, "Invalid method parameters"))?;
                        let subscription = host
                            .events_subscribe(&caller, req)
                            .map_err(RpcError::business)?;
                        let response = match encode_bounded(
                            &RpcResponse::success(id.clone(), subscription.result()),
                            max_frame_bytes,
                        ) {
                            Ok(bytes) => bytes,
                            Err(error) => {
                                let req = UnsubscribeRequest {
                                    subscription_id: subscription.result().subscription_id.clone(),
                                };
                                host.events_unsubscribe(&caller, &req)
                                    .map_err(RpcError::business)?;
                                return Err(error);
                            }
                        };
                        Ok(AutomationRpcOutcome::Subscribed {
                            response,
                            subscription,
                        })
                    }
                    Ok(
                        AgentGet | SessionList | SessionGet | SessionState | SessionContext
                        | SessionHistoryRead | SessionDelegations | TurnResult | SessionCreate
                        | SessionDelegate | MessageSend | TurnCancel | SessionClose
                        | EventsUnsubscribe,
                    ) => dispatch_bounded(host, caller, &method, params, &id, max_frame_bytes)
                        .await
                        .map(AutomationRpcOutcome::Response),
                    _ => Err(RpcError::business(Fault::new(
                        FaultKind::HostAccessForbidden,
                        "method is unavailable to automation",
                    ))),
                }
            }
            .instrument(diagnostic.span())
            .await;
            if let Err(error) = &mut result {
                error.data = error.data.take().map(Fault::ensure_diagnostic_id);
            }
            diagnostic.server_finished(&result);
            result.unwrap_or_else(|error| {
                let failure = |error| RpcFailure {
                    jsonrpc: JsonRpcVersion::V2,
                    id: Some(&id),
                    error,
                };
                let bytes =
                    encode_bounded(&failure(error), max_frame_bytes).unwrap_or_else(|error| {
                        serde_json::to_vec(&failure(error))
                            .expect("bounded JSON-RPC protocol error")
                    });
                AutomationRpcOutcome::Response(bytes)
            })
        })
    }
}
