//! Real Session scheduling/storage, with an explicitly mocked model.
use super::*;
use minicore_host_runtime::model::ModelMessage;

struct CapturedModel {
    inner: Arc<FixtureModel>,
    requests: Mutex<Vec<ModelRequest>>,
}
impl Model for CapturedModel {
    fn descriptor(&self) -> &ModelDescriptor {
        self.inner.descriptor()
    }
    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        self.requests.lock().unwrap().push(request.clone());
        self.inner.start(request, context)
    }
}
async fn complete(fixture: &Fixture, text: &str, count: usize) -> TurnId {
    send(fixture, text);
    until(fixture, |state| {
        state.completed.len() == count && state.active.is_none()
    })
    .await;
    fixture.session.state.lock().unwrap().completion_order[count - 1].clone()
}
#[tokio::test]
async fn branch_selection_changes_actual_requests_without_replaying_work() {
    let model = Arc::new(CapturedModel {
        inner: model(vec![
            final_events("answer A"),
            final_events("answer B"),
            final_events("answer C"),
        ]),
        requests: Mutex::new(Vec::new()),
    });
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let caller = fixture.connection.caller();
    let first = complete(&fixture, "first prompt", 1).await;
    let exact = format!("second prompt\n{}", "长内容".repeat(80));
    let second = complete(&fixture, &exact, 2).await;
    let cursor = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 1,
            },
        )
        .await
        .unwrap()
        .data
        .next_cursor;
    let selection = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                turn_id: Some(second.clone()),
                edit_prompt: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(selection.selected.as_ref(), Some(&first));
    assert_eq!(selection.draft.as_deref(), Some(exact.as_str()));
    assert_eq!(model.requests.lock().unwrap().len(), 2);
    let error = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor,
                limit: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionHistoryCursorInvalid));
    let third = complete(&fixture, "new branch C", 3).await;
    {
        let requests = model.requests.lock().unwrap();
        let users = requests[2]
            .messages()
            .iter()
            .filter_map(|m| {
                if let ModelMessage::User(s) = m {
                    Some(s.as_ref())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(users.len(), 2);
        assert!(users[0].ends_with("\n\nfirst prompt"));
        assert!(users[1].ends_with("\n\nnew branch C"));
        assert!(
            !serde_json::to_string(requests[2].messages())
                .unwrap()
                .contains("answer B")
        );
    }
    let tree = fixture
        .session
        .tree(&caller, SessionTreeRequest::default())
        .await
        .unwrap();
    assert_eq!(tree.nodes.len(), 3);
    assert_eq!(tree.nodes[2].parent.as_ref(), Some(&first));
    assert_eq!(tree.selected, Some(third.clone()));
    let page = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap()
        .data;
    assert_eq!(
        page.items
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        (0..6).collect::<Vec<_>>()
    );
    let raw = records(&fixture);
    assert_eq!(raw.len(), 10);
    assert_eq!(fixture.session.usage_history_delta(0).await.unwrap().3, 10);
    let branch = fixture
        .session
        .export_for_fork(&caller, Some(second.clone()))
        .await
        .unwrap();
    assert_eq!(branch.len(), 6);
    assert!(branch.iter().any(
        |r| matches!(&r.entry, HistoryEntry::Input { user, .. } if user.input.as_text()==exact)
    ));
    fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                turn_id: Some(second),
                edit_prompt: false,
            },
        )
        .await
        .unwrap();
    fixture
        .session
        .control(
            &caller,
            SessionControlRequest {
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlKind::Load,
        )
        .unwrap();
    until(&fixture, |state| {
        state.residency == Residency::Loaded && !state.preparing
    })
    .await;
    assert_eq!(fixture.session.state.lock().unwrap().history.len(), 4);
    let retained = fixture
        .session
        .turn_result_snapshot(&caller, &third)
        .await
        .unwrap();
    assert_eq!(
        retained
            .data
            .history
            .iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    let saved = fixture
        .session
        .backend
        .read_saved_turn(&third)
        .await
        .unwrap();
    assert_eq!(
        saved.iter().map(|row| row.position).collect::<Vec<_>>(),
        [3, 4, 5]
    );
    assert_eq!(model.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn queued_input_blocks_tree_selection_and_root_export_is_empty() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(Vec::new()),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let caller = fixture.connection.caller();
    assert!(
        fixture
            .session
            .export_for_fork(&caller, None)
            .await
            .unwrap()
            .is_empty()
    );
    fixture.session.pause(&caller).unwrap();
    send(&fixture, "queued");
    let error = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                turn_id: None,
                edit_prompt: false,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionBusy));
}

#[tokio::test]
async fn failed_tree_selection_save_reconciles_without_second_append_or_model() {
    for failure in [
        crate::backend::TestAppendFault::NoWrite,
        crate::backend::TestAppendFault::FullWrite,
    ] {
        let inner = model(vec![final_events("A")]);
        let stored = Arc::new(Mutex::new(None));
        let fixture = setup(
            Arc::new(Resources {
                model: inner.clone(),
                tools: ToolSet::default(),
            }),
            |backend| {
                *stored.lock().unwrap() = Some(backend.clone());
                backend
            },
        );
        complete(&fixture, "A", 1).await;
        stored
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .inject_next_append_fault(failure);
        let caller = fixture.connection.caller();
        let error = fixture
            .session
            .tree_select(
                &caller,
                SessionTreeSelectRequest {
                    turn_id: None,
                    edit_prompt: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        assert!(fixture.session.state.lock().unwrap().history_work.is_some());
        fixture.session.resume(&caller).unwrap();
        until(&fixture, |state| {
            state.history_work.is_none() && !state.preparing
        })
        .await;
        assert_eq!(records(&fixture).len(), 4);
        assert_eq!(inner.calls.load(Ordering::SeqCst), 1);
        assert!(fixture.session.state.lock().unwrap().history.is_empty());
        assert!(
            fixture
                .session
                .tree(&caller, SessionTreeRequest::default())
                .await
                .unwrap()
                .selected
                .is_none()
        );
    }
}
