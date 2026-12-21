//! Disk-page tests use synthetic previews; branch correctness is covered by
//! core's native-history tests rather than reconstructed here.
use super::*;
use minicore_host_core::{SessionTreeNode, SessionTreeNodeKind};
use minicore_host_protocol::SessionTreeAnchor as Anchor;

fn nodes(count: usize) -> Vec<SessionTreeNode> {
    let mut result = Vec::new();
    let mut parent = None;
    for index in 0..count {
        let anchor = Anchor::Message(index as u64);
        result.push(SessionTreeNode {
            anchor: anchor.clone(),
            parent,
            preview: Some(format!("prompt {index}")),
            kind: SessionTreeNodeKind::User,
        });
        parent = Some(anchor);
    }
    result
}

fn publish(store: &SessionStore, nodes: &[SessionTreeNode]) -> TreeIndexMeta {
    let meta = TreeIndexMeta {
        source: store.tree_index_source().unwrap(),
        records_len: 0,
        total_nodes: nodes.len() as u64,
        selected: nodes.last().map(|node| node.anchor.clone()),
        copy_anchor: nodes.last().map(|node| node.anchor.clone()),
        selected_offset: nodes.len().checked_sub(1).map(|index| index as u64),
    };
    for (page, chunk) in nodes.chunks(TREE_INDEX_PAGE_SIZE as usize).enumerate() {
        store.write_tree_page(page as u64, chunk).unwrap();
    }
    assert!(store.publish_tree_index(&meta).unwrap());
    meta
}

#[test]
fn cold_tree_window_reads_only_requested_pages_and_includes_selected_anchor() {
    let fixture = Fixture::new();
    let nodes = nodes(600);
    publish(&fixture.session, &nodes);
    let page = fixture
        .session
        .read_tree_page(Some(254), 5)
        .unwrap()
        .unwrap();
    assert_eq!(page.start_offset, 254);
    assert_eq!(page.nodes, nodes[254..259]);
    let page = fixture.session.read_tree_page(None, 50).unwrap().unwrap();
    assert_eq!(page.start_offset, 550);
    assert_eq!(page.nodes, nodes[550..600]);

    // An unreadable unrelated page does not affect a local window after reopen.
    let cache = fixture.session.canonical_path().join("tree-index");
    fs::write(cache.join("page-0.json"), "not JSON").unwrap();
    let reopened = fixture
        .host
        .session(fixture.session.id().clone(), StorageMode::Persistent);
    assert_eq!(
        reopened
            .read_tree_page(Some(520), 20)
            .unwrap()
            .unwrap()
            .nodes,
        nodes[520..540]
    );
    assert!(reopened.read_tree_page(Some(0), 20).unwrap().is_none());
    assert!(reopened.read_tree_page(Some(0), 257).is_err());
    assert!(reopened.read_tree_page(Some(0), 0).is_err());
}

#[test]
fn tree_cache_rejects_stale_native_stamp_and_updates_only_tail_page() {
    let fixture = Fixture::new();
    let mut nodes = nodes(300);
    let mut meta = publish(&fixture.session, &nodes);
    let cache = fixture.session.canonical_path().join("tree-index");
    let first_page = fs::read(cache.join("page-0.json")).unwrap();
    let mut journal = fixture.session.open_journal().unwrap();
    journal
        .append_entries(vec![input(TurnId::new().unwrap(), LoopId::new().unwrap())])
        .unwrap();
    // Cache metadata reads must coexist with an owned writer, including Windows.
    assert!(fixture.session.read_tree_page(None, 50).unwrap().is_none());
    assert!(!fixture.session.publish_tree_index(&meta).unwrap());

    nodes.push(SessionTreeNode {
        anchor: Anchor::Message(300),
        parent: nodes.last().map(|node| node.anchor.clone()),
        preview: Some("new tail".into()),
        kind: SessionTreeNodeKind::Assistant,
    });
    meta.source = fixture.session.tree_index_source().unwrap();
    meta.records_len = 1;
    meta.total_nodes = 301;
    meta.selected = nodes.last().map(|node| node.anchor.clone());
    meta.copy_anchor = meta.selected.clone();
    meta.selected_offset = Some(300);
    fixture.session.write_tree_page(1, &nodes[256..]).unwrap();
    assert!(fixture.session.publish_tree_index(&meta).unwrap());
    assert_eq!(fs::read(cache.join("page-0.json")).unwrap(), first_page);
    assert_eq!(
        fixture
            .session
            .read_tree_page(None, 1)
            .unwrap()
            .unwrap()
            .nodes,
        nodes[300..]
    );
    fs::write(cache.join("manifest.json"), "unfinished derived metadata").unwrap();
    assert!(fixture.session.read_tree_page(None, 50).unwrap().is_none());
    drop(journal);
    assert_eq!(fixture.session.read_history().unwrap().records.len(), 1);
}

#[test]
fn deleting_session_removes_only_owned_tree_pages_and_interrupted_temporaries() {
    let fixture = Fixture::new();
    publish(&fixture.session, &nodes(2));
    let cache = fixture.session.canonical_path().join("tree-index");
    let nonce = minicore_host_protocol::OperationId::new().unwrap();
    fs::write(cache.join(format!(".page-0.json.{nonce}.tmp")), "partial").unwrap();
    fs::write(cache.join(format!(".manifest.json.{nonce}.tmp")), "partial").unwrap();
    fs::write(cache.join("unrelated.txt"), "do not remove").unwrap();
    let mut record = fixture.session.load().unwrap();
    record.data.closed = Some(SessionClosure {
        reason: "done".into(),
    });
    fixture.session.save(&record).unwrap();
    assert!(matches!(
        fixture.session.delete_closed(),
        Err(StorageError::DirectoryNotEmpty)
    ));
    assert!(fixture.history_path().exists());
    fs::remove_file(cache.join("unrelated.txt")).unwrap();
    fixture.session.delete_closed().unwrap();
    assert!(!fixture.session.canonical_path().exists());
}
