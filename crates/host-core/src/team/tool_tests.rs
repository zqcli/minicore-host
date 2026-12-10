use super::history::compact_history_items;
use minicore_host_protocol::*;
use serde_json::Value;

fn history_page(text: &str) -> HistoryPageData<crate::HistoryRecordData> {
    HistoryPageData {
        items: (41..=46)
            .map(|position| crate::HistoryRecordData {
                position,
                recorded_at: Timestamp::from_unix_milliseconds(0).unwrap(),
                turn_id: None,
                response_index: None,
                delegations: Vec::new(),
                item: crate::HistoryItemData::Summary {
                    text: text.to_owned(),
                },
            })
            .collect(),
        next_cursor: Some("older-page".to_owned()),
        upper_bound: 47,
    }
}

fn positions(items: &[Value]) -> Vec<u64> {
    items
        .iter()
        .map(|item| item["position"].as_u64().unwrap())
        .collect()
}

#[test]
fn history_projection_preserves_owner_order() {
    for direction in [HistoryDirection::Forward, HistoryDirection::Backward] {
        for default_page in [true, false] {
            let (items, truncated) =
                compact_history_items(history_page("summary").items, direction, default_page)
                    .unwrap();
            assert_eq!(positions(&items), vec![41, 42, 43, 44, 45, 46]);
            assert!(!truncated);
        }
    }
}

#[test]
fn history_budget_keeps_requested_edge_in_owner_order() {
    let page = history_page(&"x".repeat(12 * 1024));
    for (default_page, forward, backward) in [
        (true, vec![41, 42], vec![45, 46]),
        (false, vec![41, 42, 43, 44, 45], vec![42, 43, 44, 45, 46]),
    ] {
        for (direction, expected) in [
            (HistoryDirection::Forward, forward),
            (HistoryDirection::Backward, backward),
        ] {
            let (items, truncated) =
                compact_history_items(page.items.clone(), direction, default_page).unwrap();
            assert_eq!(positions(&items), expected);
            assert!(truncated);
        }
    }
}
