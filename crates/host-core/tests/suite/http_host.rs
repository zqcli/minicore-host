//! Explicit local HTTP/SSE fixture + real Host + Runtime over loopback HTTP.
use crate::support::input_context;

use futures_util::future::BoxFuture;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel, SecretApiKey};
use minicore_host_runtime::{
    ExecutionConfig, ExecutionOptions,
    model::{ModelDescriptor, ReasoningPreference},
    prompt::DefaultPromptProvider,
    tools::ToolSet,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

struct RecordedRequest {
    body: Value,
}

enum Reply {
    Full {
        status: u16,
        content_type: &'static str,
        headers: String,
        body: String,
        fragment: usize,
    },
}
impl Reply {
    fn sse(body: String) -> Self {
        Self::Full {
            status: 200,
            content_type: "text/event-stream",
            headers: String::new(),
            body,
            fragment: 7,
        }
    }
}

struct Fixture {
    endpoint: String,
    requests: tokio::sync::oneshot::Receiver<Vec<RecordedRequest>>,
    task: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn start(replies: Vec<Reply>) -> Self {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}/v1/chat/completions");
        let task = tokio::spawn(async move {
            let mut recorded = Vec::new();
            for reply in replies {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut head = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    head.push_str(&line);
                }
                let content_length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                let mut body = vec![0; content_length];
                reader.read_exact(&mut body).await.unwrap();
                recorded.push(RecordedRequest {
                    body: serde_json::from_slice(&body).unwrap(),
                });
                let Reply::Full {
                    status,
                    content_type,
                    headers,
                    body,
                    fragment,
                } = reply;
                let head = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\n{headers}Connection: close\r\n\r\n"
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.flush().await;
                let bytes = body.as_bytes();
                for chunk in bytes.chunks(fragment.max(1)) {
                    if stream.write_all(chunk).await.is_err() {
                        break;
                    }
                    let _ = stream.flush().await;
                }
                let _ = stream.shutdown().await;
            }
            let _ = tx.send(recorded);
        });
        Self {
            endpoint,
            requests: rx,
            task,
        }
    }

    async fn finish(self) -> Vec<RecordedRequest> {
        let recorded = tokio::time::timeout(std::time::Duration::from_secs(5), self.requests)
            .await
            .unwrap()
            .unwrap();
        let _ = self.task.await;
        recorded
    }
}

struct HttpResources {
    endpoint: String,
    descriptor: ModelDescriptor,
    role: String,
}

impl ResourceResolver for HttpResources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }

    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> BoxFuture<'a, Result<BoundResources, Fault>> {
        Box::pin(async {
            Ok(BoundResources {
                execution: ExecutionConfig::new(
                    Arc::new(
                        OpenAiChatModel::new(
                            OpenAiChatConfig::new(
                                &self.endpoint,
                                "http/test-model",
                                self.descriptor.clone(),
                            ),
                            SecretApiKey::new("fixture-not-a-secret").unwrap(),
                        )
                        .unwrap(),
                    ),
                    ReasoningPreference::Auto,
                    ToolSet::default(),
                    None,
                    Arc::new(DefaultPromptProvider::new(Some(
                        minicore_host_runtime::Text::new(format!(
                            "Host framework rules\n{}",
                            self.role
                        )),
                    ))),
                )
                .unwrap(),
                options: ExecutionOptions {
                    model_retry_attempts: 1,
                    ..ExecutionOptions::default()
                },
            })
        })
    }
}

async fn http_host(endpoint: &str, role: &str) -> (Arc<Host>, ConnectionHandle, SessionRef) {
    let host = Host::memory(Arc::new(HttpResources {
        endpoint: endpoint.to_owned(),
        descriptor: ModelDescriptor::new(
            "http/test-model".parse().unwrap(),
            2_000_000,
            BTreeSet::from([ReasoningPreference::Auto]),
            true,
        )
        .unwrap(),
        role: role.to_owned(),
    }))
    .unwrap();
    let connection = host.connect().unwrap();
    let mut config = AgentConfig::default();
    config.session_defaults.model = "http/test-model".parse().unwrap();
    config.session_defaults.execution.compaction.enabled = false;
    let receipt = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "http host".into(),
                mode: StorageMode::Memory,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    (host, connection, target)
}

fn answer(text: &str) -> String {
    format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
    )
}

fn assert_user(message: &Value, expected_id: &MessageId, expected_text: &str) {
    assert_eq!(message["role"], "user");
    let (context, text) = input_context::decode(message["content"].as_str().unwrap());
    assert_eq!(context.message_id, *expected_id);
    assert_eq!(text, expected_text);
}

fn message(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.to_owned(),
        in_reply_to: None,
    }
}

async fn send_turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    input: &MessageInput,
    index: usize,
) -> TurnResultSnapshot {
    let receipt = host
        .send(caller, SendMessage::new(input.clone(), target.clone()))
        .unwrap();
    assert_eq!(receipt.result.delivery, Delivery::Accepted);
    let turns = crate::support::settled_turn_infos(host, caller, target, index + 1).await;
    host.turn_result_snapshot(caller, target, &turns[index].id)
        .await
        .unwrap()
}

fn payload_reply(body: String) -> Reply {
    Reply::Full {
        status: 200,
        content_type: "text/event-stream",
        headers: String::new(),
        body,
        fragment: 4093,
    }
}

#[tokio::test]
async fn host_preserves_large_input_role_response_and_next_turn_history() {
    let role = "Role 世界\n".repeat(30_000);
    let input = "请求 🐈\n".repeat(30_000);
    let output = "回复 世界🐈\n".repeat(30_000);
    assert!(role.len() > 262_144 && input.len() > 262_144 && output.len() > 262_144);
    let server = Fixture::start(vec![
        payload_reply(answer(&output)),
        Reply::sse(answer("follow-up complete")),
    ])
    .await;
    let (host, connection, target) = http_host(&server.endpoint, &role).await;
    let caller = connection.caller();
    let empty = host
        .send(&caller, SendMessage::new(message(""), target.clone()))
        .unwrap_err();
    assert_eq!(empty.kind(), Some(FaultKind::SessionInputInvalid));
    let input_message = message(&input);
    let first = send_turn(&host, &caller, &target, &input_message, 0).await;
    let info = first.data.info.as_ref().unwrap();
    assert_eq!(info.outcome, Some(TurnOutcome::Completed));
    assert!(first.data.partials.is_empty());
    assert_eq!(first.data.history.len(), 2);
    assert!(
        matches!(&first.data.history[0].item, HistoryItemData::User { text, .. } if text == &input)
    );
    assert!(matches!(
        &first.data.history[1].item,
        HistoryItemData::Assistant { response }
            if matches!(
                &response.content[0],
                minicore_host_runtime::model::AssistantPart::Text(text) if text.as_ref() == output
            )
    ));
    let follow_up = message("follow-up");
    let second = send_turn(&host, &caller, &target, &follow_up, 1).await;
    assert_eq!(
        second.data.info.unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    assert_eq!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .filter(|row| !matches!(row.item, HistoryItemData::TurnFinished { .. }))
            .count(),
        4
    );
    let requests = server.finish().await;
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_eq!(
            request.body["messages"][0]["content"],
            format!("Host framework rules\n{role}")
        );
        assert_user(
            &request.body["messages"][1],
            &input_message.message_id,
            &input,
        );
    }
    assert_eq!(requests[1].body["messages"][2]["content"], output);
    assert_user(
        &requests[1].body["messages"][3],
        &follow_up.message_id,
        "follow-up",
    );
}

#[tokio::test]
async fn host_keeps_large_http_partial_without_fabricating_history_or_completion() {
    let partial = "unfinished 世界🐈\n".repeat(25_000);
    assert!(partial.len() > 262_144);
    let body = format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":{"content":partial},"finish_reason":null}]})
    );
    let server = Fixture::start(vec![payload_reply(body)]).await;
    let (host, connection, target) = http_host(&server.endpoint, "Keep partials exact").await;
    let caller = connection.caller();
    let result = send_turn(&host, &caller, &target, &message("partial response"), 0).await;
    let info = result.data.info.as_ref().unwrap();
    assert_eq!(info.outcome, Some(TurnOutcome::Failed));
    assert!(info.fault.is_some());
    assert_eq!(info.requests, 1);
    assert_eq!(result.data.history.len(), 1);
    assert!(matches!(
        &result.data.history[0].item,
        HistoryItemData::User { .. }
    ));
    assert_eq!(result.data.partials.len(), 1);
    assert_eq!(result.data.partials[0].response_index, 0);
    assert!(matches!(
        &result.data.partials[0].partial.content[0],
        minicore_host_runtime::model::AssistantPart::Text(text) if text.as_ref() == partial
    ));
    assert_eq!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .filter(|row| matches!(row.item, HistoryItemData::User { .. }))
            .count(),
        1
    );
    assert_eq!(server.finish().await.len(), 1);
}
