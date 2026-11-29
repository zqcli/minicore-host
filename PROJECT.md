# MiniCore Host

## Current local change: conversation trees (0.13.6)

[Task 131](tasks/131-session-tree/TASK.md) records same-Session tree
navigation, independent history copies, and on-demand paging in TUI. This
work is local only, retains the package versions, and has no remote CI.

## Previous checkpoint: Host 0.13.6

[Task 130](tasks/130-session-diff-performance/TASK.md) records the Session diff
and cold history paging changes, their 0.13.5 baselines, and paired TUI checks.

## Previous checkpoint: Host 0.13.2

[Task 129](tasks/129-host-tui-api-cleanup/TASK.md) records the API cleanup and
paired TUI verification. Compare the Host code checkpoint
`62038d5c34507d0bea42d26ccdb318fbace5731a` to
`fdc07b97618504b81a4fb536caf36dcbd4bf456a`.

## Previous checkpoint: Host 0.13.0

The first simplification batch is recorded in
[Task 127](tasks/127-host-simplification/TASK.md). The code checkpoint is
`12486d63048e5fa3266fd0ff5337fdb0df5b569e`, compared with
`44355a312d52e2acd1ae5feffb663a6f2c2b1800`. The public wire, storage format,
and SPEC v4.11.13 are unchanged. Assistant representation, Agent send
parameters and public API narrowing remain outside this batch.

## Previous checkpoint: Host 0.12.18

The Host 0.12.18 code checkpoint on `dev` is [`3edc6aad5f07d7ed6a37c95b72cf39b2aaf30ead`](https://github.com/zqcli/minicore-host/commit/3edc6aad5f07d7ed6a37c95b72cf39b2aaf30ead).
[Host CI #97](https://github.com/zqcli/minicore-host/actions/runs/46010344345)
passed all nine jobs on that commit: quality, four platform test jobs and four
platform package jobs. These are CI fixtures, not live-provider acceptance.
The first TUI 0.12.18 `dev` checkpoint [`0b15ce554cd86de1e9dc8462a99be85f630f88d6`](https://github.com/zqcli/minicore-tui/commit/0b15ce554cd86de1e9dc8462a99be85f630f88d6)
pins that Host commit. The Host run does not validate TUI's separate CI.

- [Provider/model migration](docs/configuration.md#providers-and-models): named
  providers share connection settings; existing model aliases still resolve.
  Responses defaults to SSE and opts in to WSS per provider. The original
  transport and hosted-search work is recorded in [Task 125](tasks/125-responses-transport/TASK.md).
- [Editor file references](tasks/126-editor-file-references/TASK.md): opt-in
  `workspace.list` file metadata and Session workspace scope, without changing
  directory-only callers.
- [Session previews](tasks/session-user-preview/TASK.md): bounded first-user
  metadata, separate from explicit titles, with no catalog-driven history load.

Compare the provider split, file browsing and preview changes with baseline
`ce2733b15400761b2ccf379b5062e6547374f1ab`. The task records distinguish focused
local checks and published commits. Independent review remains separate.

## Previous work: Agent action defaults and delegation grants (Task 124)

[Task 124](tasks/124-agent-action-defaults/TASK.md) records the create shorthand,
current-Session inspect default, explicit per-delegation grant and direct-child
limit, and the model-facing tool description update.
The comparison baseline is Host `dev`
`fc971505eb36efe46762aabe0ca5ff8349634c46`; package and SPEC version labels stay
unchanged. The fixed implementation checkpoint is
`ba93f3e0eebbd8b103515fbb60d66688016779c3`; focused checks and their limits
are recorded with the task. Independent review remains pending. Ordinary
messages, closure and other actions retain their existing behavior.

## Previous work: Markdown instruction files (Task 123)

[Task 123](tasks/123-markdown-instructions/TASK.md) records the shared
Host/Agent/Role instruction loader, Host field migration and validation.
Review this change against Host `dev` baseline
`a900fc45d19e0f104e3b9bbc4502642dd7788e99`.

## Previous work: Host/TUI 0.12.11 (Task 122)

[Task 122](tasks/122-version-01211/TASK.md) fixes the confirmed findings of a
long-running TUI test: transient model failures retry while nothing was shown,
mid-turn compaction keeps the active request, tool failures carry their reason
and local operations report failed outcomes, bash output reaching the model is
bounded with an explicit omission count, and the agent tool defaults its
targets and inherits the caller's settings. SPEC advances to 4.11.6. The Host
gate passes 1,269 of 1,274 enumerated cases; the one failure needs `/bin/kill`,
which this container lacks. This work is local; no push, tag, merge or release.

## Previous work: Host 0.12.9 Responses metadata (Task 121)

[Task 121](tasks/121-responses-metadata/TASK.md) accepts identity-matched
`response.metadata` advisory events without relaxing the Responses completion
barrier. Two isolated live TUI 0.12.8 requests reproduced rejection of this event
immediately before a valid `response.completed`; removing only that frame made
both captures pass the unchanged adapter. The fix preserves sequence, identity,
error, snapshot and tool-execution checks, with seven synthetic regression tests.
All fourteen Host package versions and internal requirements advance to 0.12.9;
external dependency records and SPEC 4.11.5 remain unchanged.

The owner authorizes a normal push to `origin/dev` and explicitly waives local
tests for this small repair. Formatting and static diff/version review are
performed; no new build, test, Clippy, Rustdoc or remote CI success is claimed.
Earlier prototype verification is recorded separately in the task. TUI's Host
pin, installed binaries and failure-paused Session scheduling are unchanged.
No release tag or main merge is part of this task.

## Previous checkpoint: Host/TUI 0.12.8 (Task 120)

[Task 120](tasks/120-version-0128/TASK.md) aligns both repositories to 0.12.8
without changing behavior. The verified `dev` baselines are Host
`02c7558b7eff324f2f83557305d921912a4dce74` and TUI
`783ad1d954e74ff77afbabb0df6ac8f339a44829`. All fourteen Host packages and their
internal dependency requirements advance from 0.12.6 to 0.12.8. TUI advances
from 0.12.7, pins the resulting exact Host commit and updates its version headers.
The 225 Host external lock records, all Rust source, schema 3 and SPEC 4.11.5
remain unchanged. Historical task and release records retain their original
versions. This work is local; no push, tag, merge or release is authorized here.

The Rust 1.90.0 Host gate passes 1,263 uniquely enumerated Rust cases, seven
doctests and 28 Python checks, plus formatting, strict Clippy and strict Rustdoc.
Independent review confirms unchanged Rust source and external dependencies.
The separate TUI exact-pin gate follows this fixed Host commit; no new remote CI,
platform-package, live-provider or terminal-interaction acceptance is claimed.

## Previous implementation: Host 0.12.6 / TUI 0.12.7 (Task 119)

[Task 119](tasks/119-agent-cards/TASK.md) implements the approved original-startup
agent card contract under SPEC 4.11.5. Existing Session owners expose typed
accepted input ranges and true delegated settlement through current state,
ToolCall and message observations. Native history retains the small recorded
anchor facts alongside unchanged Runtime values; child output remains with its
own Session. A later send references the original card, and a later delegation
reusing that child Session receives a new anchor.

The Host worker updates the shared facts, direct-owner projections, native
history metadata, focused owner tests and SDK preview prefix discard. The
separate TUI worker implements rendering and observation reuse. Both repository
versions advance by one patch: Host 0.12.5 to 0.12.6 and TUI 0.12.6 to 0.12.7,
with the external dependency graph unchanged.
Workers were requested with `gpt-6-astra` / `max`; these are requested settings.
The original Host feature checkpoint `95cc1dd4a42d25372be7c3402c6cc4611f98fd15`
passed all nine jobs in [CI run 44108519829](https://github.com/zqcli/minicore-host/actions/runs/44108519829).
TUI `60c3a0f3420a24d8167df8114fc49a9f652fe3d5` failed compilation in
[CI run 44110508243](https://github.com/zqcli/minicore-tui/actions/runs/44110508243);
its tests did not run. Neither feature was integrated into `dev` at takeover.

The November 18 continuation preserves these checkpoints and repairs the TUI
compile failures, saved send references and bounded recent-preview recovery.
Independent review also found that the new original-parent lookup incorrectly
blocked valid sends after a temporary intermediate parent was reclaimed. The
repair uses the existing child delegation permit and fixed terminal facts,
without changing execution ownership or notification destinations. New native
owner and frontend regressions are present. The complete local Host gate now
passes 1,263 uniquely enumerated Rust cases, seven doctests and 28 Python checks,
with formatting, strict Clippy and strict Rustdoc. The TUI exact-pin gate is a
separate coordinator check. Earlier green CI does not validate these repairs;
integration, publication, new cross-platform CI and release acceptance remain
pending.

## Previous delivery: Host/TUI 0.12.5 (Task 118)

[Task 118](tasks/118-transcript-boundaries/TASK.md) repairs two reported display
regressions: Responses reasoning parts lost their separators before reaching
the TUI, and zero-row Assistant projections added an extra gap between tool
cards. SPEC 4.11.4 assigns genuine reasoning boundaries to the provider and
visible block spacing to the frontend while retaining canonical history
identity, original provider replay items and meaningful internal whitespace.
The specification checkpoint precedes implementation. Both repositories are
0.12.5, with no external dependency or schema change. Three workers were
requested with `gpt-6-astra` / `max` for implementation, reference analysis and
independent review; no Codex CLI or coding-model subprocess was used.

Host `355d4b8bac4a3a634cd83a49fbf33fea7b67a262` and TUI
`ecccdd9c2ea0ce99a29f121746e76629bbccc7c8` are published on `dev`; the TUI pins
that exact Host revision. Published source trees match the reviewed and locally
tested trees. The complete Host gate passes 1,259 uniquely enumerated Rust
cases, seven doctests and 28 Python checks. The TUI gate passes 515 cases with
four existing ignored cases (519 enumerated), including all 54 snapshot checks.
Formatting, strict Clippy/rustdoc and the release build pass. The 225 Host and
272 TUI external lock records remain unchanged.

A fresh native desktop comparison reproduces both defects on 0.12.4 and verifies
the repairs on 0.12.5 while streaming, after completion and after reopening the
same Session. Each version executes one real Host Turn with four identical
scripted Responses streams and three real tool executions. Mouse expansion,
thinking visibility, Find and window resizing retain correct geometry; Bash
output retains meaningful internal blank lines. The 48 original screenshots,
51 logical actions, four clean exits and both unchanged reopened histories are
retained in the QA record. This is an explicit local simulated-provider test,
not a live-model or performance claim. Previously concatenated reasoning text
is not migrated. Eight previous QA archives/reports remain byte-for-byte intact.

**All release CI gates passed on the exact published source checkpoints.** Host
[run 43726944284](https://github.com/zqcli/minicore-host/actions/runs/43726944284)
completed all nine jobs successfully: quality, four native test platforms and
four platform packages. TUI
[run 43727578961](https://github.com/zqcli/minicore-tui/actions/runs/43727578961)
completed all eight jobs successfully: quality, Linux/macOS/Windows tests and
four platform packages. Both passed on attempt 1. The coordinator verified each
completed workflow and every job on 2026-11-15. The final closeout changes only
this project record and Task 118; the tested implementation and TUI Host pin
remain unchanged.

## Previous delivery: Host/TUI 0.12.4 (Task 117)

[Task 117](tasks/117-tui-functional-fixes/TASK.md) implements the three approved
frontend repairs: pasted Find/Sessions/Models/Agents queries, forward-delete
undo/redo, and stable Session-picker short IDs when long titles clip alike.
SPEC 4.11.3 and the TUI design contract were committed before implementation.
Host -> Agent -> SessionController, schema-3 storage and native identities remain
unchanged. All 468 tracked Host Rust files, including tests, are unchanged.

Host `667f0923b827fea9b5fdb60f75a21f5369e44193` and TUI
`be80bfe570358a6d9f408f321ffe817a9acec733` are published on `dev`; the TUI pins
that exact Host revision. Canonical publication preserves the locally reviewed
Git trees. No history rewrite, release tag or main merge was performed. Workers
were requested with `gpt-6-astra` / `max`; these are requested settings, not an
independent runtime attestation. No Codex CLI was used.

The complete local Host gate passed 1,255 uniquely enumerated Rust cases,
seven doctests and 28 Python checks, plus formatting, strict Clippy and rustdoc.
The canonical-pin TUI gate exited 0 with 509 passed and four existing ignored
cases (513 enumerated), including 16 net additional regression cases; its
54 snapshot checks also passed. Third-party lock entries remain unchanged:
225 for Host and 272 for TUI. An independent release audit passed all 53 checks.

Fresh desktop verification retained 66 screenshots and 177 logical actions
across three clean native exits and two restarts. All four query paste surfaces,
Delete/Ctrl+D history, visible Session IDs, targeted renaming and draft isolation
were exercised. The final canonical binary completed and persisted two
concurrent 45-second fixture Turns under one Agent; native history and API
records account for exactly five explicit inputs and five requests overall.
Two earlier 120-second fixture Turns reached the configured HTTP deadline and
remain recorded as failed/timeouts, not successful completions. The final
restart changed no Session metadata/history or API-log bytes. The provider was
an explicit local simulated fixture; no live-model or performance claim is made.

**All release CI gates passed on the exact published source checkpoints.** Host
[run 43718763910](https://github.com/zqcli/minicore-host/actions/runs/43718763910)
completed all nine jobs successfully, including five quality/native checks and
four platform packages. TUI
[run 43720128579](https://github.com/zqcli/minicore-tui/actions/runs/43720128579)
completed all eight jobs successfully: quality, Linux/macOS/Windows tests and
four platform packages. The coordinator verified both completed workflow
conclusions and every job on 2026-11-15. Themes, F4, clipboard
readback, provider-history limitations and other deferred findings stay outside
this repair; previous QA reports and archives remain byte-for-byte unchanged.

## Previous delivery: Host/TUI 0.12.3 (Task 116)

[Task 116](tasks/116-error-context/TASK.md) implements SPEC 4.11.2: preserve safe
upstream error messages and source details, bind current identities for agent
invocations, retain actionable validation errors, and improve TUI diagnostics
and bounded previews. Three collaboration workers were requested with
`gpt-6-astra` / `max`; no Codex CLI is used. The existing missing-tool
configuration and synthetic parallel-tool concerns are outside this scope.
Host local validation passes 1,255 uniquely enumerated Rust tests, seven doctests,
28 Python checks, formatting and strict Clippy/rustdoc. Final TUI validation against
the immutable Git dependency passes 493 default tests, with four existing optional
or explicitly invoked helper cases (497 enumerated), strict Clippy/rustdoc and a
single crossterm version. All final async-target regressions are included.
Host `dbaaa8175780759b84d26e0519aa4b27ced5f8f4` and TUI
`0b7d4dc799fbe8c124661713bf8300fc3686ca78` are published on `dev`; the TUI embeds
that exact Host commit. [Task 116](tasks/116-error-context/TASK.md) records source
tree equivalence, unchanged external dependency graphs and the exact native
Linux/macOS/Windows CI/package workflows. Publication creates no release tag.
The report checkpoint passed all nine Host jobs, and the TUI checkpoint passed
all eight jobs, including all platform packages. An earlier Windows run exposed
an existing named-pipe shutdown fixture race. The Task 116 follow-up reuses the
native disconnect helper and adds bounded diagnostic waits to that single test;
production source, the TUI source pin, versions and SPEC remain unchanged.
The corrected test checkpoint `b1c4cb85bae201d4dfb4b2ec6188021a3541c363` passed
all nine jobs on its first attempt in
[run 43692339426](https://github.com/zqcli/minicore-host/actions/runs/43692339426),
including the Windows ordinary-user checks and all four platform packages.
The formerly stalled test passed on Windows in 0.02 seconds. This final
completion record changes only documentation; source and tests remain exactly
those of that fully validated checkpoint.

## Previous delivery: Host/TUI 0.12.2 (Task 115)

[Task 115](tasks/115-config-references/TASK.md) implements SPEC 4.11.1,
committed first at `d95ab422dbb844b79ed3a9a386345f3175c69c39`.
File-managed configuration bodies live only in the configuration directory;
owner records keep stable identities, source keys, applied fingerprints and
revisions. Missing declarations fail before startup writes or reload publication.
Dynamic Agents and standalone Hosts retain inline configuration. Sessions keep
independent effective configuration and history in the flat schema-3 layout.
Configuration, data and scaffolded logs use separate native-home defaults;
TUI uses the shared path resolver and owns its JSON preferences and commands.
Old object formats are rejected without migration or snapshot recovery.

Local Linux validation passed the full Host gate: formatting, strict Clippy,
1,240 enumerated native test cases, seven doctests, strict rustdoc and 28 Python
checks. TUI default tests passed (483 passed; three optional performance cases
and one explicitly invoked subprocess helper excluded from the default run),
with strict Clippy/rustdoc and real in-process Host integration.
The delivered Host source `2f149145304c7cf6fd3271da937000b6e8593cbd` passed
all nine jobs in [CI 43676489905](https://github.com/zqcli/minicore-host/actions/runs/43676489905),
including native Linux, both macOS architectures, Windows ordinary-user checks
and four platform packages. TUI `a7b2c0fab2fe43aa56a404a52364a4e351c2096b`
pins that exact Host source and passed all eight jobs in
[CI 43676748923](https://github.com/zqcli/minicore-tui/actions/runs/43676748923).
Both completed on attempt 1; their workflow conclusions and every job were
independently checked on 2026-11-15. No release tag is created.
The completion environment has no callable Astra/max subagent facility; the
implementation and local validation were performed directly. Earlier requested
worker settings are not evidence of effective execution in this environment.
A subsequent three-worker read-only review, requested with `gpt-6-astra` / `max`,
confirmed these configuration contracts remain implemented in Host 0.12.5 and
TUI 0.12.6. The paused parallel candidate was not published over later work.

## Previous checkpoint: Host 0.12.1 integration (Task 114)

[Task 114](tasks/114-sync-0121/TASK.md) merges fetched upstream
`21c7ff1610c8c7000694df2d141c62a74790e4be` into local
`b340c0bf8e624fc66b5123f9f999d58206bcd60c` on `sync/upstream-0121`.
SPEC 4.11.0, JSON configuration directories and Host directory selection are
retained together with local compaction ordering and Responses repairs.
All 14 workspace packages and 14 internal dependency declarations move to
0.12.1; third-party dependencies and historical task records stay unchanged.
Remote Linux integration validation passes 1,234 unique Rust cases, 7 doctests
and 28 Python checks, formatting and strict Clippy/rustdoc. Independent `--list`
enumeration excludes nested subprocess output; permission-sensitive tests run
without root DAC bypass capabilities. All 225 external lock entries match both
parents. Exact commands, log hashes and limits are in Task 114 and its
[validation record](tasks/114-sync-0121/validation.json). The integration is one
local two-parent commit, `chore(integration): merge upstream and release Host 0.12.1`;
its returned SHA is the coordinator's immutable TUI pin checkpoint. R1/R2 remain
deferred; no TUI, live-model, publication or native macOS/Windows validation is
included. The coordinator still needs to sync final Git objects to the scratch
runner and check final committed whitespace before its downstream handoff.

## Previous local checkpoint: Responses compatibility repairs (Tasks 111–113)

[Task 111](tasks/111-responses-stream/TASK.md),
[Task 112](tasks/112-responses-replay/TASK.md), and
[Task 113](tasks/113-responses-overload/TASK.md) repair the approved Responses
issues on the local 0.11.0 dev line. Tool argument completion reconciles only
matching missing suffixes; terminal reasoning can fill absent encryption;
incomplete message, tool and reasoning items retain the actual failure terminal
without becoming executable. Cross-model request projection validates original
replay before omitting model-bound reasoning and item metadata, preserving
visible history and tool-call/result identity. The documented server overload
code uses the existing bounded safe-retry policy. No new dependency, setting,
public API, durable format or TUI change is introduced.

Integrated implementations are `c919df6`, `beba4a1`, `24d3b6c`, and `14541ec`.
The exact checked code checkpoint is
`35873c69b306b7aafdffa8c461ab9dd40d111625`. Remote Linux `scripts/check.sh`
passes **1,196 unique Rust tests, 7 doctests and 28 Python checks**, whitespace,
formatting and strict Clippy/rustdoc. Tests are enumerated separately rather
than counting nested subprocess output. Root DAC bypass capabilities are removed
for permission-sensitive tests; assertions are unchanged. Independent review
accepted the completed reasoning follow-up. Per-task red/green evidence and
[integrated validation](tasks/111-responses-stream/integration.json) record the
requested `gpt-6-astra:medium` worker configuration and exact limits.

The unclosed-tool history projection and cancellation handoff review findings
remain explicitly deferred. No local Rust compilation, live-provider validation,
new native macOS/Windows validation, binary installation or publication is
claimed. The existing TUI dependency pin and installed binary remain unchanged.

## Previous checkpoint: manual compaction tool ordering (Task 110)

[Task 110](tasks/110-compaction-tool-order/TASK.md) fixes daily acceptance F2
on the local 0.11.0 dev line, based on
`32f074c57868533af81b0c6491440bae24b872c8`. The production compaction resolver
normalizes selected tool declarations by name, matching ordinary Turn binding
while preserving duplicate/unknown-tool validation and Runtime's strict request
contract. Regression coverage uses three orders of the same builtin toolset
and real manual compaction/continuation through a scripted loopback Responses
provider. No TUI, dependency pin, version or durable format changes are made.
Implementation: `8fb386d6ee070d9edf291fde32b8ed57f099ff38`. Remote Linux gates
pass 1,180 unique Rust tests, 7 doctests, 28 Python checks, formatting and strict
Clippy/rustdoc; the permission-sensitive suite runs with root DAC bypass
capabilities removed. Both new regressions fail with the fix reverted. Exact
commands, environment limits and the local-source TUI resolution recommendation
are recorded in the task. No local compilation, push or live-provider/TUI
acceptance is claimed.
## Previous upstream checkpoint: JSON configuration directories (Task 111)

[Task 111](tasks/111-config-directory/TASK.md) is complete on dev. SPEC 4.11.0
was committed before implementation; Host and TUI are 0.12.0. The shared
host-config package loads host.json, keyed Agent declarations and reusable
Roles, while Host/Agent owners apply values and preserve identities and history.
TUI passes --config-dir to its embedded Host and handles tui.json locally.
Web configuration belongs to its independent deployment. Optional Host, Role
and Agent instructions are assembled in order with native Session/Turn snapshots.
Three implementation workers and an independent reviewer were requested with
gpt-6-astra / max.

Verified Host source
[`2f5344d2`](https://github.com/zqcli/minicore-host/commit/2f5344d2e8cfb6e49d11cf1b188381264f8ee7fa)
has tree `f19f925495066e6181233d13d9f10fdd75fb5659`.
[Host CI 43588511364](https://github.com/zqcli/minicore-host/actions/runs/43588511364)
passed all nine jobs on attempt 1: Linux quality, four native platforms and four
release packages. Independent listings count 1,216 Rust cases on Linux, 1,208
on each macOS architecture and 1,193 on Windows, with 7 doctests per platform.
The complete gate also passed 28 Python checks, formatting and strict
Clippy/rustdoc. Windows passed five actual standard-user Storage/Host cases.
Every native package passed executable smoke and archive readback with 23 files.
All 225 external Host package versions, sources and checksums are unchanged.

Verified TUI source
[`8a6da1ff`](https://github.com/zqcli/minicore-tui/commit/8a6da1ffbca9cee6f4a2770fd222726ddd1bce3e)
pins that exact Host revision across all 13 native dependencies.
[TUI CI 43589491558](https://github.com/zqcli/minicore-tui/actions/runs/43589491558)
passed all eight jobs: quality, Linux/macOS/Windows native tests and four packages.
Linux and macOS each passed 472 default cases; Windows passed 471. The three
optional performance tests were not run, and the ignored subprocess helper was
executed by its passing integration cases. Every downloaded TUI artifact digest
and actual BUILD.txt source pin was verified. The initial JSON change removes
obsolete TOML dependencies without unrelated external upgrades.

Independent review findings and the actual CI fixture failures are resolved and
retained in the task record, together with exact commands, platform counts,
artifact links and limits. Provider integration uses actual Host/resource paths
with controlled loopback model responses; no live-provider claim is made.
The configuration guides and examples received a final bounded consistency
review. This completion record changes only PROJECT.md and Task 111 with
`[skip ci]`; code/tests and verified artifacts are unchanged. No tag, GitHub
Release or main merge was requested or performed.

## Previous checkpoint: Host 0.11.1 directory picker (Task 110)

[Task 110](tasks/110-workspace-directory-picker/TASK.md) implements authenticated
Host-level `workspace.roots/list/mkdir` for the independent minicore-web client.
Public SPEC 4.10.3 commit `19390dfe` precedes implementation `d03e5c1d`; the existing
compaction tool-ordering correction follows at `a0b560ee`. The complete public
commit sequence and local preparation mappings are retained in the task record.
All 13 workspace packages and internal pins are 0.11.1. The picker uses explicit
canonical roots, actual filesystem operations, requested pagination and existing
Host authority/receipt/shutdown owners; no Session is required. All 225 external
locked packages are unchanged.

The verified source is
[`d58e1af6dbb01b0056afccd9f51d183cdefecc98`](https://github.com/zqcli/minicore-host/commit/d58e1af6dbb01b0056afccd9f51d183cdefecc98),
tree `44f2db3364fc1f49f0e7f98da91e5885d032d5a8`.
[Native CI run 43558286748](https://github.com/zqcli/minicore-host/actions/runs/43558286748)
completed successfully on attempt 1 with all nine jobs: Linux quality, native
Clippy/tests on Linux x64, macOS ARM64/x64 and Windows x64, and four native packages.
The full quality gate passed formatting, strict Clippy/rustdoc, workspace tests,
7 doctests and 28 Python checks. Native independent `--list` steps counted **1,194
Rust cases on Linux, 1,186 on each macOS architecture and 1,171 on Windows**;
each platform passed 7 doctests. Counts exclude nested subprocess output and
repeated standard-user executions. Windows additionally passed all 5 existing
Storage/Host cases under a verified non-administrator account with a loaded
profile and denied executable writes.

Every native package passed its actual executable smoke test and archive readback,
with exactly 20 files and one Host executable whose SHA-256 matched the tested
binary. All four 0.11.1 artifacts were uploaded from the verified source:
[Linux x64](https://github.com/zqcli/minicore-host/actions/runs/43558286748/artifacts/14099342041),
[macOS ARM64](https://github.com/zqcli/minicore-host/actions/runs/43558286748/artifacts/14099142519),
[macOS x64](https://github.com/zqcli/minicore-host/actions/runs/43558286748/artifacts/14099117832),
and [Windows x64](https://github.com/zqcli/minicore-host/actions/runs/43558286748/artifacts/14099377121).
The task record links all nine jobs and preserves the precise commands, platform
counts, package checks and validation limits. A remote `v0.11.1` tag is not attested
by this checkpoint.

The preceding CI failures remain documented. The
[first run](https://github.com/zqcli/minicore-host/actions/runs/43553519487) exposed
macOS rejecting the fixture's non-UTF-8 filename with OS error 92 before Host ran;
`1b347046` separates portable Unix name/display assertions from the Linux directory
fixture. The [second run](https://github.com/zqcli/minicore-host/actions/runs/43555557066)
exposed an existing history test mistaking non-running retained metadata work for
completion; `b20f6fee` adds the actual owner barrier before fault injection. The
[third run](https://github.com/zqcli/minicore-host/actions/runs/43557234311) passed
all four native platforms but timed out in a separate Linux quality shutdown
fixture; its shared-helper log could not identify which wait expired. Bounded
source review found the same history-path/metadata I/O windows, and `d58e1af6`
isolates nine such windows across five cases in four test files. These fixture
corrections preserve production behavior, original assertions and single business
calls. The final native run actually passed all affected cases on every platform.

Independent Web/Host browser integration is recorded by the coordinator separately;
these Host results use actual owners/filesystems/transports and controlled model
fixtures, with no live-provider claim. This completion record changes only
`PROJECT.md` and Task 110 and uses `[skip ci]`; validated code and tests are unchanged.

## Previous checkpoint: Host client capabilities (Task 109)

[Task 109](tasks/109-host-capabilities/TASK.md) implements the approved Host-only
capability work against dev `7a1881c85e57a97c85724c1a90a87852a1930bd8`.
SPEC was updated first to 4.10.2. All 13 Host workspace packages use 0.11.0:
Responses, single-file apply_patch, positioned fixed-window history, and actual
Session/history activity metadata. Tool argument generation observation, TUI/Web
changes and old-data migration are excluded. The implementation and fixture
follow-ups are published on dev as
[`aae9588`](https://github.com/zqcli/minicore-host/commit/aae95883bf03114ec19525c72bf8169ecc095295),
with the exact locally validated tree. Independent source review findings are
resolved. The full local gate passes **1,178 unique Rust cases, 7 doctests and
28 Python checks**, formatting and strict Clippy/rustdoc. The Linux release
package contains 20 files and one executable; smoke and archive readback pass.
All 225 external locked package versions, sources and checksums are unchanged.
[Native CI](https://github.com/zqcli/minicore-host/actions/runs/43400316403)
passed all nine jobs: quality, native checks on Linux x64, macOS ARM64/x64 and
Windows x64, and four release packages. Windows standard-user checks passed;
every native package passed its actual executable smoke test and archive
verification with 20 files and one Host executable. The
[CI record](tasks/109-host-capabilities/ci-source.json),
[validation record](tasks/109-host-capabilities/validation.json) and
[publication record](tasks/109-host-capabilities/publication.json) retain exact
checkpoints, commands, results and limits. The requested remote `v0.11.0` tag
still requires an authenticated tag writer; branch publication does not create
that tag. Object schema 2 and history schema 3 explicitly reject older envelopes
without migration or rewriting. No live-provider or TUI validation is claimed.

## Previous checkpoint: provider decoding and assembly (Task 108)

[Task 108](tasks/108-provider-assembly/TASK.md) implements the approved review
item 5 against dev `913b736bd4e3d72ef5f9a9a7d9d0b381925a6a7a`: directly decode
ordinary provider frames and make Runtime the single owner of raw tool argument
assembly and parsing. The SPEC clarifies original argument preservation,
protocol metadata in partial results and unchanged execution/retry boundaries.
Host remains 0.10.1; external dependencies and the durable format are unchanged.
The full local gate passes 1,126 unique Rust cases, 6 doctests and 28 Python
checks, formatting and strict Clippy/rustdoc. Implementation is published as
`37295d788e76929a47c400899c91b152c83604f5`. The requested six-pair performance
recheck ran after publication: all 48 process outputs match, all 24 paired mean
costs decrease, large-argument memory decreases, and small-case RSS increases
remain reported. [Results and limits](tasks/108-provider-assembly/REPORT.md)
distinguish this local stream-processing evidence from complete Host latency.
The [first native CI](https://github.com/zqcli/minicore-host/actions/runs/43348681669)
exposed an existing Windows shutdown-test synchronization race. The isolated
test fix waits for real queued storage work before Force and strengthens the
shutdown assertions; 14 target cases and 100 independent repeats pass locally.
Production source and dependencies remain identical to the measured version.
Follow-up [dev CI](https://github.com/zqcli/minicore-host/actions?query=branch%3Adev)
validates the fix across the supported native platforms and package targets.

## Previous checkpoint: execution overhead (Task 107)

[Task 107](tasks/107-execution-overhead/TASK.md) implements the owner's approved
review items 1–4: lighter tool-output capabilities, one model-output buffer,
shared frozen tool declarations, and less repeated compaction work. Its exact
baseline is dev `5911d56a64bb2302e075b11cd44d667643999f07`. Host 0.10.1,
SPEC 4.10.1 and the provider decoder were unchanged in that task. Its published
implementation is dev `913b736`, the source baseline of Task 108.

## Previous checkpoint: integrated execution layer (0.10.1)

[Task 106](tasks/106-host-runtime/TASK.md) implements the owner's approved
SPEC 4.10.1 design: Runtime becomes an internal Host workspace package,
Session drives each complete public Turn, and ordinary and compaction model
requests share the same execution implementation. The source checkpoints are
Host `685806af4761eaaa75bae11cd70e5d7a7a0177b0` and its actual Runtime dependency
`3aa47629929906832dcb309afb7d242c1ae3e53f`.

The implementation is published on dev as
[`1e198a8`](https://github.com/zqcli/minicore-host/commit/1e198a8af2643c64ac4497ac006834adfe65f50d),
with the exact tree of the locally verified source `6b2f217`. All 13 workspace
packages use 0.10.1. The local full gate passes **1,110 unique Rust cases,
6 doctests and 28 Python checks**, formatting, strict Clippy/rustdoc and whitespace.
The Linux release package contains one executable and passes smoke/readback checks.
All 225 external locked package versions, sources and checksums are unchanged.

[Native CI run 43242142126](https://github.com/zqcli/minicore-host/actions/runs/43242142126)
passed all nine jobs on its first attempt: quality, native tests on Linux x64,
macOS ARM64/x64 and Windows x64, and all four native packages. Each package was
downloaded and independently checked against its archive and executable hashes;
each contains exactly 19 files and one Host executable. The
[CI record](tasks/106-host-runtime/ci-source.json) retains the exact evidence.
The remote still has only dev;
publication used a leased fast-forward and preserved its prior history.
The requested `v0.10.1` tag awaits an authenticated Git push: the available
connector can update branches but cannot create tags, and terminal Git has no
push authentication. This verification record does not attest a remote tag.

[Performance evidence](tasks/106-host-runtime/performance/README.md) retains
the initial three paired rounds and a balanced four-round confirmation. The
confirmation's ordinary-request medians are shorter, while compaction medians
increase by about 0.29 ms and 1.38 ms for its 256/1,024-group fixtures. Both sets,
including their opposite results and order effects, remain available. Source
review found no new history-size traversal or deep copy in the inspected paths,
but did not establish a cause for that slowdown signal. This checkpoint does not
claim general acceleration or proven absence of regressions.

[Task 106](tasks/106-host-runtime/TASK.md),
[validation](tasks/106-host-runtime/validation.json) and
[publication mapping](tasks/106-host-runtime/publication.json) record the exact
source identities, commands, outcomes, limitations and remaining tag step.

## Previous checkpoint: native multi-platform CI (0.9.20)

[Task 105](tasks/105-multiplatform-ci/TASK.md) completes native Linux x64, macOS
ARM64, macOS x64 and Windows x64 CI and gated release packaging against dev
`6ea85fda737635e26b9d7cad17c3df1e54911bd9`. The verified code is
[`f29d3c9c`](https://github.com/zqcli/minicore-host/commit/f29d3c9c7b7d2f10ed6bcc72a131ca3d85cd37a6),
tree `a8d5817c9fef4e2802340b396588e481eea3ba41`.
[Run 43068086506](https://github.com/zqcli/minicore-host/actions/runs/43068086506) passes all nine jobs:
Linux quality, four native test jobs and four native release packages.

| Native platform | Unique Rust cases | Doctests | Release package |
| --- | ---: | ---: | --- |
| Linux x64 | 967 | 4 | tar.gz, verified and uploaded |
| macOS ARM64 | 960 | 4 | tar.gz, verified and uploaded |
| macOS x64 | 960 | 4 | tar.gz, verified and uploaded |
| Windows x64 | 948 | 4 | ZIP, verified and uploaded |

Each native listing has 127 targets. Counts exclude nested subprocess output
and are not summed across platforms. Linux's full gate also passes 28 Python
checks, formatting, strict Clippy/rustdoc and whitespace. Windows additionally
passes five existing storage/Host contracts under an actual ordinary user;
its profile, restricted executable access and account cleanup are verified.

Every package contains one Host executable, configuration and documentation.
The actual staged binary runs successfully before archive readback verifies
the exact file set, executable SHA-256 and Unix permissions. Runtime 0.10.0
at `3aa47629929906832dcb309afb7d242c1ae3e53f` is compiled into Host 0.9.20 through
the existing pinned Cargo dependency. SPEC, Host/Runtime request handoff and
Turn/Step/compaction ownership remain unchanged.

Independent final review found no remaining P1/P2 findings in this scope.
Published dev `282a678b0ab7ee94ba774451619f640a62d9a050` also passes all nine
jobs in [run 43071596301](https://github.com/zqcli/minicore-host/actions/runs/43071596301),
including four uploaded native packages. The owner's 2026-11-12 branch
integration request joins the two completed Windows investigation histories
into dev, retaining the verified implementation and recording the explicit
resolution in Task 105. The main and multi-platform implementation branch tips
were already ancestors of dev. The integration changes only these project/task
records; production, tests, dependencies, workflows and scripts retain their
verified blobs. The resulting merge commit has its own automatic CI run.
Exact jobs, artifact URLs and distinct binary/archive/artifact hashes are in
[the validation record](tasks/105-multiplatform-ci/validation.json). See
[the CI guide](docs/ci.md) for downloads, local NTFS requirements and optional
Git Bash prerequisites. This task does not change versions or create a tag.

## Included performance checkpoint

[Task104](tasks/104-performance/TASK.md) implements eight selected optimizations
against dev `4ee5e819`: compaction request sizing, protocol/provider/RPC encoding,
strict JSON decoding and history/workspace paging. Three requested Astra/max
workers implemented disjoint scopes and cross-reviewed the integrated changes.
Version 0.9.20, SPEC, dependency pins and historical evidence are preserved.

[The performance report](tasks/104-performance/REPORT.md) records all 61 cases
from four paired release-probe rounds (240 commands), including regressions and
measurement limits. The deterministic 1,024-group compaction fixture changes
prepare + generate median time from 6,159.14 ms to 19.39 ms, with a median paired
reduction of 99.67%; this excludes live-model inference. No general Host speedup
is claimed. Fresh real-Host scenarios pass in three runs per version, with mixed
timings and materially different system load.

Code checkpoint `dccb62be` passes 964 Rust cases, 4 doctests and 28 Python checks,
plus formatting, strict Clippy/rustdoc and whitespace. All 956 baseline cases
remain. [Validation](tasks/104-performance/validation.json) and
[publication mapping](tasks/104-performance/publication.json) retain exact
source/tree identities. The planned publication contains the reviewed optimized
code, tests, probes, measurement runner and auditors, all 61 aggregate results,
and a [checksum-only evidence manifest](tasks/104-performance/evidence-manifest.json).

The raw evidence package is retained separately and withheld from publication
after automatic approval review rejected public upload of opaque gzip/base64
payloads. Its reviewed contents contain synthetic fixtures, compiler/test output,
machine paths, PIDs and resource counters; no credentials were identified. The
automatic review decision remains binding, and raw-evidence publication awaits
explicit owner authorization. Recomputing the recorded summaries requires the
separately supplied full `evidence/` package; the public report and manifest alone
do not supply those inputs.

## Organization checkpoint: 0.9.20

[Task103](tasks/103-project-organization/TASK.md) implements the approved project
organization review. Direct owners and public crate-root APIs are preserved;
Session execution/loading/closing/query modules, transport adapters, resource
composition, tool projections and storage validation now follow their existing
responsibilities. Shared test support is no longer owned by an old task directory.

All 12 Host packages inherit **0.9.20** from the workspace. The 34 internal
requirements retain their original constraint semantics; external dependency
revisions and features are unchanged. The GitHub release source is
[`7152b1be`](https://github.com/zqcli/minicore-host/commit/7152b1be236497630d79e96d64dc57316c8040db),
with the identical tree to the validated local source `fa2c4004`.
[Publication mapping](tasks/103-project-organization/publication.json) records
all actual GitHub identities and preserves the original remote ancestry. The
owner explicitly authorized this `dev` publication.

Three independently assigned Astra/max workers implemented disjoint scopes and
cross-reviewed the other scopes, with no blocking findings. These are requested
model settings, not an independent runtime attestation. The integrated release
gate passes **956 unique Rust cases, 4 doctests and 28 Python checks**, formatting,
strict Clippy/rustdoc and whitespace. The authoritative listing has 126 targets,
including 114 integration test binaries (four fewer after owner diagnostic grouping).
The sole added case checks real-owner message/ToolCall inspect projections.

[Validation](tasks/103-project-organization/validation.json) records the exact
commands, source/tree, counting method, log hashes, dependency comparison and
unchanged historical performance verification. Rust physical lines change by
+448 in non-test-source files and +287 in explicit tests/support. This release
improves responsibility boundaries and type projections; it claims no measured
performance increase. The 12-crate layout, trusted embedding hooks and frozen
performance harnesses remain deliberately intact.

## Included owner-path simplification

[Task101](tasks/101-owner-path-simplification/TASK.md) implements the approved
simplification review on top of `dev`
[`6ea03b85a318374f3dcb94c38dbe11ac1878f110`](https://github.com/zqcli/minicore-host/commit/6ea03b85a318374f3dcb94c38dbe11ac1878f110).
Local code checkpoint `0a40a563`, published with the identical tree as
[`4ba0afa0`](https://github.com/zqcli/minicore-host/commit/4ba0afa0ad1d2022195be1a11a08cbacb19976ff),
passes the complete gate: **955 unique Rust cases, 4 doctests and 28 Python checks**,
strict Clippy/rustdoc, rustfmt and whitespace. The fixed baseline contains 953
cases. Rust source/test lines net **-1,265** (938 non-test-source, 327 explicit
test/support); [the manifest](tasks/101-owner-path-simplification/validation.json)
records the exact accounting and local validation boundaries.

The change unifies creation and owner metadata commits, reuses delegation facts
and protocol/SDK templates, derives history-saving state from the actual save
work, and shares duplicated integration fixtures. All 52 canonical methods and
typed/stdio/WSS access stay in scope. Synchronous Rust creation conveniences and
implementation-stage catalog APIs are intentionally removed; migration details
are recorded in Task101 and the core/protocol crate guides.

The preceding [Task100 review fixes](tasks/100-review-r1-r4/TASK.md) remain part of
the baseline: creation/shutdown phase handoff, public-Turn ToolCallId rejection,
saved-result `agent inspect`, and actual input provenance. The simplification
preserved SPEC v4.93, dependency pins and the lockfile; the 0.9.10 version bump
updates only the 12 Host package versions in that lockfile. Long-history
representation and measured performance changes are separate work.

## Implemented scope and closed findings

- Strict protocol/Fault/receipt contracts, direct identities, real persistent/memory storage, OS ownership locks, full-history validation and original-save confirmation.
- Host/Agent/Session lifecycle, defaults, immutable Turn configuration, controls, deletion, graceful/force shutdown, ownership and reclamation; Session-owned input queues and complete Turn execution, internal Runtime model/tool calls, authoritative complete/partial history, independent save/cleanup failures.
- Production HTTP/SSE resources; builtin agent/read/edit/write/bash, frozen Ask/Auto/ReadOnly approvals, real process supervision and file/edit ownership, manual/automatic compaction and independent delegation/notification scopes.
- All 52 catalogue routes have real shared typed/stdio/WSS implementations, including authentication/operator rights, reload, observations/UTF-8 catch-up and actual retained or saved result reads. Auxiliary discovery/workspace queries deliberately retain their basic specified scope, not a generic platform.
- Complete reconstructed business diagnostic scope is fixed in [Task053](tasks/053-business-diagnostics/TASK.md). Runtime actual retry waits, first force claims, rejected resource/message attempts and true failure/save-recovery scheduling are source-derived facts, not observer reconstruction or acknowledgements.

The original saved-result restart P1 and invalid-wire P2 are closed by [Task091](tasks/091-saved-result-review/TASK.md). The automatic-compaction 3702→4999 replacement is closed by [Task092](tasks/092-compaction-review/TASK.md), with original utility and independent persistence Faults retained. [Task093](tasks/093-session-handoff-cleanup-review/TASK.md) gives separate scoped approvals for all final diagnostic slices. [Task094](tasks/094-convergence-audit/TASK.md) reconciles the historical 52-method audit without claiming method count proves all behavior. [Task095](tasks/095-saved-history-diagnostics/TASK.md) confirms saved-read errors were already correctly logged; no redundant production hook was added. No demonstrated production finding remains open in these scoped reviews.

## Running and performance evidence

Use the [executable guide](crates/host-app/README.md) and
[tool approval guide](docs/tool-approval.md). The process uses protocol-only
stdout; builtins are agent/read/edit/write/bash. `apply_patch` is not implemented
or required by name in SPEC. The README configuration smoke and its limits remain
recorded in [Task097](tasks/097-usage-docs/TASK.md).

The retained measurement entry is `scripts/task090_perf.py`; `task058_perf.py`
is its frozen predecessor. Their shared-looking code is intentionally retained
byte-for-byte: Task090 and Task098 validate the original harness hashes. New
measurements need their own source/evidence record. Organization changes do not
rewrite those hashes or turn old measurements into current performance claims.

The existing [c22d8c8 measurements](docs/performance-c22d8c8.md) and
[older f36761a report](docs/performance-f36761a.md) describe their fixed historical
sources. Their raw evidence and recomputation scripts remain available. They are
not measurements of this simplification or evidence of a performance increase.

## Dependencies and six-stage boundary

- The current complete design baseline is SPEC v4.10.1, SHA-256 `b1426061eb63478f392e8f5638792df1c7d8a1bad08d80c80f3203288816182b`.
- Runtime is the internal `minicore-host-runtime` 0.10.1 package at `crates/host-runtime`, referenced through a workspace path dependency. Its imported source was external Runtime 0.10.0 `3aa47629929906832dcb309afb7d242c1ae3e53f`; Host no longer builds against that Git dependency. The standalone loop/report lifecycle is removed. The shared model driver returns authoritative output and actual retry waits, while Session owns the Turn and history. The prior external-source [publication evidence](docs/runtime-retry-wait-publication.json) remains historical evidence.
- The original Runtime repository, reference Agent baseline `f36a87366d8e2fe0a1c8216463887902e471c739`, and TUI baseline `3beeb1d8a525e58ce6352e05061f242c5580e248` are outside this change. Agent remains a code reference. No joint TUI integration is claimed.

| Stage | Actual boundary | Remaining |
| --- | --- | --- |
| 1. Contracts/storage | Implemented; real files, locks, corruption, saved-result and save-barrier tests | External whole-contract review; no new unpublished-creation recovery API |
| 2. Host/entities | Implemented; ownership, config/defaults, shutdown/delete/reclaim and diagnostics exercised | External final review |
| 3. Session/Runtime | Implemented; real execution, queues, history, tools, approval, compaction and delegation exercised | Real authorized external-provider trial; external final review |
| 4. Client access | Typed/stdio/authenticated WSS, operation rights/reload, observation and queries exercised | Actual consuming TUI acceptance; external final review |
| 5. Actual TUI | Intentionally unchanged this round | Explicitly deferred, not passed |
| 6. Convergence | Scoped reviews, complete fixed gates, real performance evidence and incremental dev backups | External final acceptance and main decision; not automatically authorized by green CI |

Local-use limits remain explicit: uncontrolled destruction is not normal stopped shutdown; unpublished-create save failure has no new recovery endpoint; workspace Git checks assume stable local configuration/attributes. Task 106 verifies this source on the four native runners established by Task 105; filesystem and local-tool requirements remain documented in [the CI guide](docs/ci.md). No speculative defensive platform was added.

## Historical review index

Detailed findings, failed attempts, exact source mappings and test evidence stay
in their original task/handoff records. Earlier status statements describe those
checkpoints, not the current open-work list.

| Checkpoint or topic | Preserved record |
| --- | --- |
| R1-R4 fixes; code `564a4865`, documentation `6ea03b85`; 953 Rust cases | [Task100](tasks/100-review-r1-r4/TASK.md), [validation manifest](tasks/100-review-r1-r4/validation.json) |
| Backend review `be0e9955`; 939 Rust cases; publication/source mapping | [Task099](tasks/099-backend-review-handoff/TASK.md), [fixed handoff](docs/recovery-checkpoint-review.md), [publication map](docs/recovery-publication.json), [validation](docs/backend-review-validation.json) |
| Final diagnostic integration and contract audit | [Task053](tasks/053-business-diagnostics/TASK.md), [Task091](tasks/091-saved-result-review/TASK.md), [Task092](tasks/092-compaction-review/TASK.md), [Task093](tasks/093-session-handoff-cleanup-review/TASK.md), [Task094](tasks/094-convergence-audit/TASK.md), [Task095](tasks/095-saved-history-diagnostics/TASK.md), [Task096](tasks/096-convergence-checkpoint/TASK.md) |
| Executable, query, saved-history and input-provenance checkpoints | [Executable handoff](docs/executable-review-handoff.md), [historical method audit](docs/current-contract-audit.md) |
| Execution integration; original 650-case checkpoint and lease correction | [Task041](tasks/041-execution-integration/TASK.md), [execution handoff](docs/execution-review-handoff.md), [linear source map](docs/execution-linear-map.json) |
| Owner/resource integration `c6d8a5e1`; 506 Rust cases | [Task029](tasks/029-owner-resource-integration/TASK.md), [integration handoff](docs/integration-review-handoff.md), [publication map](docs/owner-integration-publication.json) |
| Tool cleanup, terminal claim and root-lease findings | [Task033](tasks/033-turn-tool-cleanup/TASK.md), [Task034](tasks/034-history-lock-reopen/TASK.md) |
| Initial foundation `82583b31`; 340 Rust cases | [Task028](tasks/028-host-publication/TASK.md), [foundation handoff](docs/review-handoff.md), [publication map](docs/host-publication.json) |
| Workspace replacement and unavailable old unpublished evidence | [Task083](tasks/083-second-workspace-recovery/TASK.md) |
| Built-in tool scope | [Task056](tasks/056-built-in-tool-scope/TASK.md) |

The complete earlier project narrative remains in
[the fixed baseline](https://github.com/zqcli/minicore-host/blob/6ea03b85a318374f3dcb94c38dbe11ac1878f110/PROJECT.md).
Historical evidence is preserved; lost unpublished objects are not claimed as
recovered. Development integrates into `dev` with ordinary history-preserving
updates. External whole-product review, actual TUI/external-provider acceptance,
and a subsequent main-branch decision remain separate work.
