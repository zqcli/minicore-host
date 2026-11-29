# Session diffs and cold history paging (0.13.6)

- Baseline Host: `a58fd94d5e60fe73ecd1753bbd826069670fcdf9`.
- Baseline TUI: `067837ba08bbec96d99e83693610c9dcce215763`.
- Scope: retain actual Session file-tool writes independent of workspace scope;
  reuse `changes.list` and snapshot-based `changes.diff`. Existing per-call
  Ask and path policy, Git workspace views, and storage formats are unchanged.
- Cache validated pages for bounded cold-history continuations without loading
  the Session runtime. Active/retained history stays authoritative.
- Companion TUI keeps `/diff` for Git, adds `/diff session` with local scope
  filtering, and reuses the rendered shape of an unchanged diff on scroll.
- Excluded: shell write attribution, recording manual edits, durable file
  snapshots, and any change to the release channels.

Code checkpoints:
- Session file edits: `7ff9a66274700e746127751f82de572fdad52740`.
- Cold history: `b5fc609fb2701aff149d8e07645bd8a5b7dcd1be`.

The first cold page still validates the entire saved journal. Subsequent pages
within the same fixed cursor window can use a neighboring batch (up to 256
records and 2 MiB of serialized source records). Independent first-page
queries, pages beyond this batch, and oversized records continue to use
the existing validated read.

## Local verification

- Compiled Host: `9b236d03eff3a3efcc4bb32d1ffb2551002d9748`.
  Later Host changes in this checkpoint are test/documentation only.
- Paired TUI: `5ac0c570d9466892b9c7af300883286f8167d1f5`, with the exact
  compiled Host as its locked dependency.
- Host / Linux: full scripts/check.sh passed (formatting, strict Clippy,
  workspace all-targets, doctests, rustdoc and 28 Python checks).
- TUI / Linux: locked all-targets tests (606 passed, 6 ignored), formatting,
  strict Clippy and rustdoc. A writable test HOME is needed for scaffold tests.
- A real TUI PTY with the embedded Host and a loopback model fixture exercised
  inside/outside writes, Ask deny and allow, the Outside tab, the independent Git
  view, and the preserved tool snapshot after an unrelated later disk edit.
- Host A/B: 750 persisted records, 50 per page, five cold runs in both
  directions. Median complete pagination 409 to 86 ms, with identical page
  content. Focused tests verify 3 rather than 15 full decodes.
- TUI A/B: 120-by-40 PTY, 5000 diff lines, 25 scroll actions, three paired runs.
  Median of frame p95 fell from 31.502 to 2.967 ms. First open still fetches and
  wraps the selected diff; this comparison does not promise faster initial
  load. The 200-line workload and first-open timing are recorded separately.
- These local Linux results use mocked models, not live providers. No macOS or
  Windows run here. No remote push or CI on these commits.
