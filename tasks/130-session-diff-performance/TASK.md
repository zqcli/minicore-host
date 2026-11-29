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

Verification and publication pending.

Code checkpoints:
- Session file edits: `7ff9a66274700e746127751f82de572fdad52740`.
- Cold history: `b5fc609fb2701aff149d8e07645bd8a5b7dcd1be`.

The first cold page still validates the entire saved journal. Subsequent pages
within the same fixed cursor window can use a neighboring batch (up to 256
records and 2 MiB of serialized source records). Independent first-page
queries, pages beyond this batch, and oversized records continue to use
the existing validated read.
