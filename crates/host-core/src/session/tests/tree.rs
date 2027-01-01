//! Real Session scheduling/storage, with an explicitly mocked model.
use super::*;
use crate::storage::testing::JournalTestExt as _;
use minicore_host_protocol::SessionTreeAnchor::Message as at;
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
        state.runner.completed.len() == count && state.runner.active.is_none()
    })
    .await;
    fixture
        .session
        .state
        .lock()
        .unwrap()
        .runner
        .last_visible_result
        .clone()
        .unwrap()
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
    let (page, cursor) = fixture
        .session
        .history_read_with_cursor(
            &caller,
            &HistoryReadRequest {
                anchor_turn_id: None,
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(page.data.next_cursor.is_none());
    let cursor = cursor.after(1).unwrap();
    let selection = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                    second.clone(),
                )),
                edit_prompt: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(selection.selected.as_ref(), Some(&at(1)));
    assert!(
        fixture
            .session
            .snapshot(&caller)
            .unwrap()
            .data
            .last_result
            .is_none()
    );
    assert_eq!(selection.draft.as_deref(), Some(exact.as_str()));
    let (baseline, output) = fixture
        .session
        .observation_baseline(None, true, true, None, false)
        .unwrap();
    assert!(baseline.iter().any(
        |item| matches!(item, crate::StateEvent::Turn { source, .. } if source.turn_id == first)
    ));
    assert!(!baseline.iter().any(
        |item| matches!(item, crate::StateEvent::Turn { source, .. } if source.turn_id == second)
    ));
    assert!(output.iter().all(|position| match &position.source {
        OutputSource::Model { source } => source.turn.turn_id != second,
        OutputSource::Toolcall { source } => source.turn.turn_id != second,
    }));
    let audit = fixture
        .session
        .observation_baseline(Some(&second), true, true, None, false)
        .unwrap();
    assert!(audit.0.iter().any(
        |item| matches!(item, crate::StateEvent::Turn { source, .. } if source.turn_id == second)
    ));
    assert_eq!(model.requests.lock().unwrap().len(), 2);
    let error = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                anchor_turn_id: None,
                direction: HistoryDirection::Forward,
                cursor,
                limit: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionHistoryCursorInvalid));
    let third = complete(&fixture, "new branch C", 3).await;
    assert_eq!(
        fixture
            .session
            .snapshot(&caller)
            .unwrap()
            .data
            .last_result
            .unwrap()
            .turn_id,
        third
    );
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
    assert_eq!(tree.nodes.len(), 6);
    assert_eq!(tree.nodes[4].parent.as_ref(), Some(&at(1)));
    assert_eq!(tree.selected, Some(at(8)));
    let page = fixture
        .session
        .history_read(
            &caller,
            &HistoryReadRequest {
                anchor_turn_id: None,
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
    assert_eq!(
        fixture
            .session
            .usage_cold_records(0)
            .await
            .unwrap()
            .unwrap()
            .len(),
        9
    );
    let branch = fixture
        .session
        .export_for_fork(
            &caller,
            Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                second.clone(),
            )),
            BindingExpectation::Current {},
        )
        .await
        .unwrap();
    assert_eq!(branch.records.len(), 6);
    assert!(branch.records.iter().any(
        |r| matches!(&r.entry, HistoryEntry::Input { user, .. } if user.input.as_text()==exact)
    ));
    fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(second)),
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
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
    until(&fixture, |state| {
        state.lifecycle.residency == Residency::Loaded && !state.runner.preparing
    })
    .await;
    assert_eq!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .runtime_items
            .len(),
        4
    );
    let retained = fixture
        .session
        .turn_result_snapshot(&caller, &third)
        .await
        .unwrap();
    assert_eq!(
        retained
            .history()
            .into_iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    fixture
        .session
        .control(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Unload,
        )
        .unwrap();
    let saved = fixture
        .session
        .turn_result_snapshot(&caller, &third)
        .await
        .unwrap();
    assert_eq!(
        saved
            .history()
            .into_iter()
            .map(|row| row.position)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(saved.saved_terminal().unwrap().position, 5);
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
            .export_for_fork(&caller, None, BindingExpectation::Current {})
            .await
            .unwrap()
            .records
            .is_empty()
    );
    fixture.session.pause(&caller).unwrap();
    send(&fixture, "queued");
    let error = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: None,
                edit_prompt: false,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionBusy));
}

#[tokio::test]
async fn failed_tree_selection_save_blocks_and_resume_reloads_disk_state() {
    for failure in [
        crate::backend::TestAppendFault::NoWrite,
        crate::backend::TestAppendFault::FullWrite,
    ] {
        let (expected_records, expect_selected) = (3, true);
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
                    binding: BindingExpectation::Current {},
                    anchor: None,
                    edit_prompt: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), Some(FaultKind::SessionHistoryWriteFailed));
        assert_eq!(
            fixture
                .session
                .state
                .lock()
                .unwrap()
                .lifecycle
                .block_reason
                .as_ref()
                .unwrap()
                .kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        fixture.session.resume(&caller).unwrap();
        until(&fixture, |state| {
            state.lifecycle.block_reason.is_none() && !state.runner.preparing
        })
        .await;
        assert_eq!(records(&fixture).len(), expected_records);
        assert_eq!(inner.calls.load(Ordering::SeqCst), 1);
        let selected = fixture
            .session
            .tree(&caller, SessionTreeRequest::default())
            .await
            .unwrap()
            .selected;
        if expect_selected {
            assert_eq!(selected, Some(at(1)));
        } else {
            assert!(selected.is_none());
        }
    }
}

#[tokio::test]
async fn cold_tree_pages_rebuild_once_and_resident_append_checkpoints_only_the_tail() {
    let model = model(vec![final_events("live reply")]);
    let retained = Arc::new(Mutex::new(None));
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: ToolSet::default(),
        }),
        |backend| {
            *retained.lock().unwrap() = Some(backend.clone());
            backend
        },
    );
    let backend = retained.lock().unwrap().clone().unwrap();
    let ids = (0..300).map(|_| TurnId::new().unwrap()).collect::<Vec<_>>();
    let mut journal = fixture.store.open_journal().unwrap();
    journal
        .append_entries(
            ids.iter()
                .map(|id| HistoryEntry::TurnFinished {
                    remote_delivery: None,
                    turn_id: id.clone(),
                    finished_at: Timestamp::now(),
                    requests: 0,
                    tool_rounds: 0,
                    model_attempts: Vec::new(),
                    outcome: TurnOutcome::Completed,
                    reason: None,
                })
                .collect(),
        )
        .unwrap();
    drop(journal);
    let caller = fixture.connection.caller();
    let request = SessionTreeRequest {
        offset: None,
        limit: 50,
    };
    let (page, again) = tokio::join!(
        fixture.session.tree(&caller, request),
        fixture.session.tree(&caller, request)
    );
    let page = page.unwrap();
    assert_eq!(page, again.unwrap());
    assert_eq!(page.start_offset, 250);
    assert_eq!(page.nodes.len(), 50);
    assert_eq!(page.nodes[49].parent, Some(at(298)));
    assert_eq!(page.selected, Some(at(299)));
    assert_eq!(backend.tree_native_reads(), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 0);
    assert!(
        fixture
            .session
            .state
            .lock()
            .unwrap()
            .transcript
            .records
            .is_none()
    );
    // Editing native history outside the resident owner invalidates its stamp.
    let mut journal = fixture.store.open_journal().unwrap();
    journal
        .append_entries(vec![HistoryEntry::TreeSelected {
            turn_id: Some(ids[10].clone()),
        }])
        .unwrap();
    drop(journal);
    let old_anchor = fixture.session.tree(&caller, request).await.unwrap();
    assert_eq!(old_anchor.start_offset, 0);
    assert_eq!(old_anchor.selected, Some(at(10)));
    assert_eq!(backend.tree_native_reads(), 2);
    let cache = fixture.store.canonical_path().join("tree-index");
    let first_page = std::fs::read(cache.join("page-0.json")).unwrap();
    let first_stamp = std::fs::metadata(cache.join("page-0.json"))
        .unwrap()
        .modified()
        .unwrap();
    complete(&fixture, "resident branch", 1).await;
    let saved = fixture.store.read_tree_page(None, 50).unwrap().unwrap();
    assert_eq!(saved.start_offset, 252);
    assert_eq!(saved.nodes.len(), 50);
    assert_eq!(saved.selected, Some(at(302)));
    assert_eq!(saved.nodes[48].parent, Some(at(10)));
    assert_eq!(
        std::fs::read(cache.join("page-0.json")).unwrap(),
        first_page
    );
    assert_eq!(
        std::fs::metadata(cache.join("page-0.json"))
            .unwrap()
            .modified()
            .unwrap(),
        first_stamp
    );
    fixture
        .session
        .control(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: (&fixture.session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Unload,
        )
        .unwrap();
    backend.release().await.unwrap();
    let restarted = JournalHistory::new(fixture.store.clone());
    let cold = restarted.tree_page(request).await.unwrap().unwrap();
    assert_eq!(cold.selected, Some(at(302)));
    assert_eq!(cold.nodes.len(), 50);
    assert_eq!(restarted.tree_native_reads(), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    // Cache damage cannot turn valid native history into a failed conversation.
    std::fs::write(cache.join("manifest.json"), b"invalid").unwrap();
    let repaired = restarted.tree_page(request).await.unwrap().unwrap();
    assert_eq!(repaired, cold);
    assert_eq!(restarted.tree_native_reads(), 1);
}

#[tokio::test]
async fn derived_checkpoint_cannot_bless_an_external_native_edit() {
    let retained = Arc::new(Mutex::new(None));
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![final_events("answer")]),
            tools: ToolSet::default(),
        }),
        |inner| {
            *retained.lock().unwrap() = Some(inner.clone());
            inner
        },
    );
    complete(&fixture, "question", 1).await;
    assert!(fixture.store.read_tree_page(None, 50).unwrap().is_some());
    // Mutate through the fixture's already owned handle: Windows correctly
    // denies a second writer opening the journal, even in a corruption test.
    let mut bytes = crate::storage::testing::read_history_bytes(
        fixture.store.canonical_path().join("history.jsonl"),
    )
    .unwrap();
    bytes.push(b' ');
    retained
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .overwrite_owned_history_for_test(&bytes)
        .unwrap();
    assert!(fixture.store.read_tree_page(None, 50).unwrap().is_none());
    fixture.session.checkpoint_tree().await;
    assert!(fixture.store.read_tree_page(None, 50).unwrap().is_none());
}

#[tokio::test]
async fn indexed_preview_does_not_wait_for_native_decode_and_release_fences_both_readers() {
    use crate::backend::TestReadGate;
    use std::time::Duration;
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![final_events("answer")]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    complete(&fixture, "question", 1).await;
    fixture.session.backend.release().await.unwrap();
    let backend = Arc::new(JournalHistory::new(fixture.store.clone()));
    let gate = TestReadGate::new();
    backend.gate_cold_read(gate.clone());
    let reader = {
        let backend = backend.clone();
        tokio::spawn(async move { backend.read_cold().await })
    };
    gate.reached().await;
    let page = tokio::time::timeout(
        Duration::from_millis(500),
        backend.tree_page(SessionTreeRequest {
            offset: None,
            limit: 50,
        }),
    )
    .await
    .expect("a valid preview must not wait for authoritative native decoding")
    .unwrap()
    .unwrap();
    assert_eq!(page.selected, Some(at(1)));
    let mut release = {
        let backend = backend.clone();
        tokio::spawn(async move { backend.release().await })
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut release)
            .await
            .is_err()
    );
    gate.release();
    reader.await.unwrap().unwrap();
    release.await.unwrap().unwrap();
    assert_eq!(
        backend
            .tree_page(SessionTreeRequest::default())
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionLifecycleClosed)
    );

    let backend = Arc::new(JournalHistory::new(fixture.store.clone()));
    let preview_gate = TestReadGate::new();
    let preview = backend.hold_tree_preview_for_test(preview_gate.clone());
    preview_gate.reached().await;
    let mut release = {
        let backend = backend.clone();
        tokio::spawn(async move { backend.release().await })
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut release)
            .await
            .is_err()
    );
    preview_gate.release();
    preview.await.unwrap();
    release.await.unwrap().unwrap();
    assert_eq!(
        backend
            .tree_page(SessionTreeRequest::default())
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionLifecycleClosed)
    );
}

#[tokio::test]
async fn failed_turn_messages_remain_navigable_without_rerunning() {
    use crate::SessionTreeNodeKind::{Assistant, Failed, User};
    use minicore_host_runtime::model::ModelFinishReason;

    let output_limit = |text: &str| {
        vec![
            ModelEvent::text_delta(text),
            ModelEvent::Finish {
                reason: ModelFinishReason::Length,
            },
        ]
    };
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![
                final_events("last final"),
                output_limit("work one"),
                output_limit("work two"),
                vec![ModelEvent::Finish {
                    reason: ModelFinishReason::Length,
                }],
            ]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let caller = fixture.connection.caller();
    for (count, input) in ["start", "continue one", "continue two", "continue three"]
        .into_iter()
        .enumerate()
    {
        complete(&fixture, input, count + 1).await;
    }
    let tree = fixture
        .session
        .tree(&caller, SessionTreeRequest::default())
        .await
        .unwrap();
    let rows = tree.nodes.iter().map(|node| node.kind).collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            User, Assistant, User, Assistant, Failed, User, Assistant, Failed, User, Failed
        ]
    );
    assert_eq!(tree.selected.as_ref(), Some(&tree.nodes[9].anchor));
    let third_prompt = tree.nodes[8].anchor.clone();
    let second_reply = tree.nodes[6].anchor.clone();
    assert_eq!(tree.nodes[6].preview.as_deref(), Some("work two"));
    let fork = fixture
        .session
        .export_for_fork(
            &caller,
            Some(third_prompt.clone()),
            BindingExpectation::Current {},
        )
        .await
        .unwrap();
    assert_eq!(fork.draft.as_deref(), Some("continue three"));
    assert!(!fork.records.iter().any(|row| matches!(&row.entry, HistoryEntry::Input { user, .. } if user.input.as_text() == "continue three")));
    let selected = fixture
        .session
        .tree_select(
            &caller,
            SessionTreeSelectRequest {
                binding: BindingExpectation::Current {},
                anchor: Some(second_reply.clone()),
                edit_prompt: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(selected.selected, Some(second_reply));
    let reopened = fixture.store.read_tree_page(None, 50).unwrap().unwrap();
    assert_eq!(reopened.selected, selected.selected);
    assert_eq!(reopened.nodes, tree.nodes);
}
