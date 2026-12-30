//! Conversation routes through native Host owners and the stdio wire.
use crate::common::*;
use SessionTreeAnchor::Message as at;
use minicore_host::*;
use minicore_host_core::{HistoryItemData, Host, HostSettings};
use minicore_host_protocol::*;
use std::sync::atomic::Ordering;
use std::time::Duration;

async fn completed(session: &SessionClient, fixture: &FixtureResources, text: &str) -> TurnId {
    let message = input(text);
    session
        .send(BindingExpectation::Current {}, message, options(5000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), fixture.model.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let turn_id = running(session).await;
    fixture.model.finish.add_permits(1);
    wait_turn(session, &turn_id, options(5000)).await.unwrap();
    turn_id
}

async fn prompts(session: &SessionClient) -> Vec<String> {
    let mut cursor = None;
    let mut result = Vec::new();
    let mut count = 0;
    loop {
        let page = session
            .history(
                HistoryReadRequest {
                    anchor_turn_id: None,
                    cursor,
                    limit: 2,
                    direction: HistoryDirection::Forward,
                },
                options(5000),
            )
            .await
            .unwrap();
        for row in page.data.items {
            assert_eq!(row.position, count);
            count += 1;
            if let HistoryItemData::User { text, .. } = row.item {
                result.push(text);
            }
        }
        cursor = page.data.next_cursor;
        if cursor.is_none() {
            assert_eq!(count, page.data.upper_bound);
            return result;
        }
    }
}

async fn select(session: &SessionClient, turn_id: TurnId) {
    let response = session
        .tree_select(
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    turn_id.clone(),
                )),
                edit_prompt: false,
            },
            options(5000),
        )
        .await
        .unwrap();
    assert!(matches!(
        response.data.selected,
        Some(SessionTreeAnchor::Message(_))
    ));
    assert!(response.data.draft.is_none());
}

async fn stop(client: &HostClient) {
    client
        .shutdown(
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Graceful,
            },
            options(5000),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.info(options(5000)).await.unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routes_copy_and_reopen_without_replaying_turns() {
    let dir = tempfile::tempdir().unwrap();
    let (_, fixture) = fixture();
    let host = Host::open_persistent(
        dir.path(),
        HostSettings {
            name: "tree fixture".into(),
        },
        fixture.clone(),
    )
    .await
    .unwrap();
    let (client, server) = stdio(host.clone()).await;
    let mut create = create_request();
    create.mode = StorageMode::Persistent;
    let receipt = client.create_agent(create, options(5000)).await.unwrap();
    let original = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    let session = client.session(original.clone());
    let first = completed(&session, &fixture, "shared parent").await;
    let long_input = "原始提示词😀 ".repeat(600);
    let left = completed(&session, &fixture, &long_input).await;

    let observer = HostClient::in_process(host.clone())
        .unwrap()
        .session(original.clone());
    assert_eq!(
        observer
            .tree(SessionTreeRequest::default(), options(5000))
            .await
            .unwrap()
            .data
            .selected,
        Some(at(4))
    );
    assert!(matches!(
        observer
            .tree_select(
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(first.clone())),
                    edit_prompt: false,
                },
                options(5000),
            )
            .await,
        Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::HostAccessReadOnly)
    ));

    let draft = session
        .tree_select(
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    left.clone(),
                )),
                edit_prompt: true,
            },
            options(5000),
        )
        .await
        .unwrap();
    assert_eq!(draft.data.selected, Some(at(1)));
    assert_eq!(draft.data.draft.as_deref(), Some(long_input.as_str()));
    assert!(!draft.data.read_only);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 2);
    let right = completed(&session, &fixture, "new branch").await;

    let initial = session
        .tree(
            SessionTreeRequest {
                offset: None,
                limit: 1,
            },
            options(5000),
        )
        .await
        .unwrap()
        .data;
    assert_eq!(initial.start_offset, 5);
    assert_eq!(initial.nodes[0].anchor, at(8));
    assert_eq!(initial.next_offset, None);

    for (index, (position, parent)) in [
        (0, None),
        (1, Some(0)),
        (3, Some(1)),
        (4, Some(3)),
        (7, Some(1)),
        (8, Some(7)),
    ]
    .iter()
    .enumerate()
    {
        let page = session
            .tree(
                SessionTreeRequest {
                    offset: Some(index as u64),
                    limit: 1,
                },
                options(5000),
            )
            .await
            .unwrap();
        assert_eq!(page.data.selected, Some(at(8)));
        assert_eq!(page.data.start_offset, index as u64);
        assert_eq!(page.data.nodes.len(), 1);
        let node = &page.data.nodes[0];
        assert_eq!(node.anchor, at(*position));
        assert_eq!(node.parent, parent.map(at));
        assert!(node.preview.as_ref().unwrap().len() < long_input.len());
        assert_eq!(
            page.data.next_offset,
            (index != 5).then_some(index as u64 + 1)
        );
    }
    assert_eq!(prompts(&session).await, ["shared parent", "new branch"]);
    let old_page = session
        .history(
            HistoryReadRequest {
                anchor_turn_id: None,
                cursor: None,
                limit: 1,
                direction: HistoryDirection::Forward,
            },
            options(5000),
        )
        .await
        .unwrap();
    assert!(old_page.data.next_cursor.is_some());
    select(&session, left.clone()).await;
    assert!(matches!(
        session
            .history(
                HistoryReadRequest {
                    anchor_turn_id: None,
                    cursor: old_page.data.next_cursor,
                    limit: 1,
                    direction: HistoryDirection::Forward,
                },
                options(5000),
            )
            .await,
        Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::SessionHistoryCursorInvalid)
    ));
    assert_eq!(
        prompts(&session).await,
        ["shared parent".to_owned(), long_input.clone()]
    );

    let fork = session
        .fork_session(
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    right.clone(),
                )),
                placement: SessionForkPlacement::Child,
            },
            options(5000),
        )
        .await
        .unwrap()
        .data
        .session;
    let child = client.session(fork.clone());
    assert_eq!(prompts(&child).await, ["shared parent", "new branch"]);
    let child_info = child.info(options(5000)).await.unwrap();
    assert_eq!(child_info.tree_parent.as_ref(), Some(&original));
    assert_eq!(child_info.forked_from.unwrap().session, original);

    let child_tree = child
        .tree(SessionTreeRequest::default(), options(5000))
        .await
        .unwrap();
    assert_eq!(child_tree.data.nodes.len(), 4);
    let child_leaf = child_tree.data.selected.unwrap();
    let duplicate = child
        .fork_session(
            SessionForkRequest {
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                anchor: Some(child_leaf),
                placement: SessionForkPlacement::Sibling,
            },
            options(5000),
        )
        .await
        .unwrap()
        .data
        .session;
    let sibling = client.session(duplicate.clone());
    let sibling_info = sibling.info(options(5000)).await.unwrap();
    assert_eq!(sibling_info.tree_parent.as_ref(), Some(&original));
    assert_eq!(sibling_info.forked_from.unwrap().session, fork);
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 3);

    drop(observer);
    stop(&client).await;
    drop(client);
    server.abort();
    drop(host);
    let reopened = Host::open_persistent(
        dir.path(),
        HostSettings {
            name: "tree fixture".into(),
        },
        fixture.clone(),
    )
    .await
    .unwrap();
    let client = HostClient::in_process(reopened).unwrap();
    let session = client.session(original);
    let reopened_page = session
        .tree(
            SessionTreeRequest {
                offset: None,
                limit: 1,
            },
            options(5000),
        )
        .await
        .unwrap()
        .data;
    assert_eq!(reopened_page.start_offset, 3);
    assert_eq!(reopened_page.selected, Some(at(4)));
    assert_eq!(reopened_page.nodes[0].anchor, at(4));
    assert_eq!(reopened_page.next_offset, Some(4));
    assert_eq!(
        prompts(&session).await,
        ["shared parent".to_owned(), long_input]
    );
    select(&session, right).await;
    assert_eq!(prompts(&session).await, ["shared parent", "new branch"]);
    assert_eq!(
        prompts(&client.session(duplicate)).await,
        ["shared parent", "new branch"]
    );
    assert_eq!(fixture.model.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn an_executing_session_cannot_reselect_or_copy_its_route() {
    let (host, fixture) = fixture();
    let client = HostClient::in_process(host).unwrap();
    let session = create(&client).await;
    let message = input("still running");
    session
        .send(BindingExpectation::Current {}, message, options(5000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), fixture.model.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let turn_id = running(&session).await;

    assert!(matches!(
        session
            .tree_select(
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    anchor: None,
                    edit_prompt: false,
                },
                options(5000),
            )
            .await,
        Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::SessionBusy)
    ));
    assert!(matches!(
        session
            .fork_session(
                SessionForkRequest {
                     binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    anchor: None,
                    placement: SessionForkPlacement::Child,
                },
                options(5000),
            )
            .await,
        Err(CallError::Business(fault)) if fault.kind() == Some(FaultKind::SessionBusy)
    ));

    fixture.model.finish.add_permits(1);
    wait_turn(&session, &turn_id, options(5000)).await.unwrap();
}
