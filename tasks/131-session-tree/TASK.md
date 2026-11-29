# Local conversation routes on 0.13.6

- Baseline Host: `626f0a3360abd1a18c83e8a4c899d0f07e9c1818`.
- Baseline TUI: `5ac0c570d9466892b9c7af300883286f8167d1f5`.
- Use Host-owned append-only routes and thin TUI projection. Fork creates an
  independent child Session; duplicate creates a sibling with the same history
  import mechanism. Historical source and tree placement are separate from
  delegation. New usage and local-file changes belong to the new Session only.
- Include a large tree in verification. Small chronological pages carry previews,
  not whole prompts. Selecting an earlier prompt returns its actual draft;
  preview rendering stays bounded by the terminal viewport.
- Host and TUI package versions stay 0.13.6. Local changes only; no push, tag,
  or remote CI. Workers requested with gpt-6-astra/max; effective runtime
  settings are not independently attested.

## Paging and validation

- `/tree` requests 50 completed Turns at a time, no more than 100 user/reply
  items (plus the start row where applicable). The first page includes the
  currently selected Turn. Earlier and later pages are requested only while
  navigating; filtering is scoped to the displayed page.
- Keep `session.json`, native `history.jsonl`, and the rebuildable index separate.
  The Host browsing index is derived from the native journal. A valid index
  can serve a page without reading the journal bodies. Missing/stale indexes
  need one rebuild. Browsing does not create an execution context; selecting
  or copying a cold history still uses authoritative validation.
- Whole-tree search is not bundled into ordinary browsing. A future explicit
  search can scan the preview index in the background, return bounded matches,
  and jump to a result's page. Preview search would not imply full-text search.

## Initial comparison

The bundled evidence compares the indexed candidate with Host
`3a2c4070b9c45eef075150afae129a9372e08a28` prior to the durable view.
A generated journal has 30,000 completed Turns, 60,000 visible message rows,
and about 41 MB of native history. Over real stdio on the old candidate with
50 Turns per request, the first cold page took 2,626 ms. This is not a
production provider measurement.

The indexed build at `99af769fcb22b1569f12a78de9b9a4ef67559857` measured:

| Request | Release Host over stdio |
| --- | ---: |
| First open with no valid index (rebuild once) | 3,087 ms |
| First 50-Turn page after restarting with an index | 1.21 ms |
| Adjacent earlier 50-Turn page | 0.83 ms |
| Oldest requested 50-Turn page | 0.76 ms |
| Select an old prompt and return the exact draft from cold native history | 2,784 ms |

The indexed restart read counted about 46 KB across the Host process and
returned an 8.1 KB response. The native journal was still about 41 MB.
These are single local timings, not a production SLA. The page performance
does not cover resuming a large model context or copying a large branch.

## Integration evidence

- Exact Host code `99af769fcb22b1569f12a78de9b9a4ef67559857`:
  the 160 core tests passed. The independent reader regression proved that
  an indexed page can return while native decoding is blocked and that
  lifecycle release safely waits. Broad subscription hydration returns
  only the selected route; explicit Turn inspection retains branch audit.
- Host's full Linux quality gate (format, Clippy, all targets, doctests and
  Rustdoc) passed on the preceding indexed checkpoint `a668d37`. The final
  lock and observation changes were validated separately on their exact code.
- In a real 140×45 PTY with that pinned Host, the generated 30,000-Turn
  conversation rendered its first 50-Turn page in 66.5 ms. A previous page
  rendered in 9.3 ms. Opening it read about 46 KB. The small real terminal
  workflow also passed prompt recovery, new route, fork, duplicate and
  source navigation without model replay.
- Exact pinned TUI: all-targets passed 613 cases (6 intentionally ignored).
  The tests and terminal workflow use the actual TUI and execution components
  with a loopback simulated model, not a live provider.
- No remote push, CI, release, live-provider test, macOS test or Windows test.
  Independent review is still separate.

Exact paired TUI commit: `eee62606590962616655821e1b186d58c80ef651` on local branch `local-session-tree-0136`.
