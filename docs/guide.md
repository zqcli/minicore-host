# Host Configuration & Tool Approval Guide

> - **Purpose**: Operator and user reference for the Host JSON configuration directory, `default_model` fallback, instruction layers, explicit reload, and built-in tool approval.
> - **Baseline**: `0.28.3` · **Updated**: `2027-01-01`
> - **Update when**: Changing `host.json`/`extensions.json`/`agents/*.json`/`roles/*.json` schemas, CLI startup flags, fallback rules, or tool approval policies. Keep protocol semantics in `SPEC.md`.

## Table of Contents

- [Configuration directory & owners](#configuration-directory--owners)
- [Startup & default model fallback](#startup--default-model-fallback)
- [Extension features](#extension-features)
- [Providers & models](#providers--models)
- [Switching Agents](#switching-agents)
- [External Agent sessions](#external-agent-sessions)
- [Outbound network profiles & custom headers](#outbound-network-profiles--custom-headers)
- [Agent identity & Role references](#agent-identity--role-references)
- [External prompt files & prompt assembly](#external-prompt-files--prompt-assembly)
- [Explicit reload](#explicit-reload)
- [Persistent storage format](#persistent-storage-format)
- [Tool approval policy](#tool-approval-policy)

---

## Configuration directory & owners

Host uses one explicit UTF-8 JSON configuration directory: no TOML, comments,
legacy-file fallback or automatic migration. Runtime persistence stays in the
separate data root.

| Path | Meaning | Reader and owner |
| --- | --- | --- |
| `host.json` | Host name, shared instructions, providers, models, `default_model`, delegation limits, tools, workspace roots, network and logging | `host-core` `config` loader; Host applies values |
| `extensions.json` | Optional package declarations keyed by ID | Host reads `enabled`, `depends_on` and `backend`; frontends own `ui` |
| `agents/*.json` | One declared Agent per file | Loader resolves references; Host and Agent owners apply values |
| `roles/*.json` | One reusable Role per file | Loader expands the selected Role into each native Agent configuration |
| `tui.json` | TUI editor, display and terminal preferences | TUI reads, parses and saves locally |
| `<data-root>/` | Owner identities, configuration references, independent Session settings and history | Existing durable owners |

Web owns its `web.json` in its own deployment. Host does not parse frontend
files or expose a general configuration-file API; `host.config.get` returns
Host-owned values only.

`host.json` is required. Missing `agents/` or `roles/` means an empty
declaration set. All JSON files in those directories are parsed; unknown fields,
invalid values, duplicate Agent keys and missing Roles fail validation.

## Startup & default model fallback

Both `minicore-host` and `minicore-tui` accept `--config-dir PATH` (default
`~/.minicore/config`) and `--data-root PATH` (default `~/.minicore/data`,
independent of `--config-dir`). Relative paths resolve from the startup working
directory. Only one running process can own a data root at a time.

```sh
minicore-host --config-dir /absolute/minicore-config --stdio
minicore-tui --config-dir /absolute/minicore-config
```

Copy [example-config](../example-config) and configure your providers, models,
tools and workspace explicitly. For an interactive TUI, set `logging.output` to
an absolute file path whose parent directory exists (starter default:
`~/.minicore/logs/host.log`).

Optional `default_model` in `host.json` names a configured model in `models`.
When an open persisted Session references a model that was removed or renamed
out of `host.json`, Host falls back on startup or reload to
`host.json.default_model`, or the first configured model if no default is set.
The Agent's default still applies when creating a new Session.

Incompatible `reasoning` levels are adjusted to a supported level and
`web_search` is cleared when falling back to a non-Responses model. Sessions
whose model is still configured and closed historical Sessions are never
rewritten.

Removed legacy entry points (`--config`, `--home`, `--host-config`,
`MINICORE_HOME`, `config.toml`, `agent-defaults.json`, `/agent-defaults`) are
not accepted.

The [example subagent prompt](../example-config/prompts/subagent.md) contains
editable Lead coordination, wait, and peer-reply guidance. Copy or merge it
into the file selected by `host.json` → `prompts.subagent`, then reload.
Existing files and the embedded fallback are not changed.

## Extension features

The CLI and `minicore_host::default_host_builder()` provide native resources
and support protocol v4 process plugins. No in-process packages are registered
by default. Embedders can call `with_extension()` before `prepare()` to add
an `ExtensionPackage`.

Install trusted standalone binaries under `~/.minicore/extensions/<id>/`
(Windows: `%USERPROFILE%\.minicore\extensions\<id>\`). Host does not scan this
directory. The sole activation source for process extensions is
`<config-dir>/extensions.json`. Use explicit absolute executable paths, expanding
the home directory yourself. Apply changes with `host.reload` or restart.

For Antigravity, upgrade the CLI or embedded Host to 0.26.12 or later, install
`minicore-ext-agy` from `minicore-extension` separately from the `agy` CLI and
merge this entry under `extensions` (use `.exe` on Windows):

```json
{
  "agy": {
    "backend": {
      "kind": "process",
      "process": {
        "command": "/home/alex/.minicore/extensions/agy/minicore-ext-agy",
        "args": ["serve"], "shutdown_timeout_ms": 10000
      },
      "grants": { "driver": true, "driver_approval": true },
      "required": { "driver": true }
    }
  }
}
```

Remove any static registration of the same ID. Keep the original data root,
Agent `source`, provider `api` and profile. The Agent's `external_agent.command`
points to the downstream `agy` executable. See [recovery](#external-agent-sessions).

Call `host.extensions` with `{}` (Rust: `HostClient::host_extensions(CallOptions::default())`; extension commands use `HostClient::extension_call(request, CallOptions::default())`). Inspect
`packages` for kind, enabled state, health, tools, hook points, commands, `model_provider` and
optional driver capabilities. Match `packages[].external_agent.id` to the desired
source and check the driver's `supports_compaction`. The snapshot identifies
the Host incarnation and config revision; it does not probe live peers.

### Configure packages

Save this as `<config-dir>/extensions.json`. Remove the old `extensions` field
from `host.json`; Host rejects it. Replace the example paths with trusted local
programs.

```json
{
  "extensions": {
    "panel": {
      "ui": { "tui": { "panels": [
        { "id": "status", "title": "Local status", "slot": "modal",
          "command": "/opt/minicore/status" }
      ] } },
      "backend": {
        "kind": "process",
        "process": { "command": "/usr/bin/python3", "args": ["-u", "/opt/minicore/panel.py"] },
        "settings": { "title": "Local status" },
        "grants": { "commands": true },
        "required": { "commands": ["show"] }
      }
    }
  }
}
```

The optional modal illustrates a separate frontend plugin (`/panel:ui:status`)
on a compatible TUI. Supply the executable yourself or omit `ui`. Host never
launches it. Host ignores `ui` in its configuration
fingerprint; `usage.query` reports only local usage.

A missing file is equivalent to `{"extensions":{}}`. Registered built-ins
default to enabled. Built-ins contributing models require an explicit entry
and, when enabled, the `model_provider` grant. An entry matching a built-in must specify `backend: {}`
or another explicit built-in configuration. Other entries without `backend`
register no Host capabilities. Use unique IDs and named objects, never positional
arrays. `enabled` defaults to `true`; `backend.kind` defaults to `builtin`.
Host decodes the file in one pass. Duplicate top-level keys, duplicate package
IDs and `grants: null` are invalid. Use `backend.settings` for process packages;
built-ins accept only an omitted or empty settings object.

`depends_on` lists distinct IDs of declared extensions or registered built-ins.
Missing dependencies, self-references and cycles are invalid. An enabled entry
cannot depend on a disabled one. Host starts enabled processes in dependency
order, sorting each level by ID. Dependencies grant no capabilities.

Under `backend`, omitted `grants` enables `tools`, `commands`, `hooks_before_prompt`,
`hooks_before_toolcall`, `hooks_observe` and `driver` for built-ins and grants
nothing to processes. `hooks_observe_payload`, `driver_approval` and `model_provider`
always require explicit opt-in. Only `true` enables a boolean grant.
To request independent approvals, a process driver needs both `driver` and
`driver_approval` and must declare `driver.approval` in its handshake result.
`required` takes arrays of tool names, command names or hook IDs under
the corresponding keys and a boolean for `driver`. Payload access
is a grant only. Missing requirements or excess declarations reject the entire
candidate. Remove requirements when disabling a package.

For a trusted process, set `backend.grants.automation` in `extensions.json` to
`{"agents":["<AgentId>"]}` using real, distinct Agent IDs. Omit it to deny access.
`allow_steer`, `allow_delegate`, `allow_root_delegate`, `allow_message_events` and `allow_output_events`
default to `false`. Opt in to `allow_delegate: true` only for a trusted tool
which needs to delegate while handling an approved `tools.call`. Both the
source and target Agents must be granted. This performs one native delegation
using a live forward invocation, not arbitrary Session impersonation or a
second tool approval. Existing-Session delegation optionally passes native
`allow_delegation`, `model` and `reasoning` for child-task authorization and
a single-Turn selection; omitted values retain native defaults. See the [wire contract](../SPEC.md#本机进程协议与权限).
Use the distinct `allow_root_delegate: true` grant only for trusted processes
that own independent work scheduling. It enables `session.delegate` on a granted
Session with explicit `message_id`, `operation_id` and a revision binding.
This is a native root task with a Host-authored `automation_id`, no parent Turn,
optional one-Turn model/reasoning and opt-in `allow_delegation`. It consumes the
same native capacity and automation queue budget. Missing receipts require exact
`session.delegations` reconciliation, not replay. Existing `allow_delegate` keeps
its tool-invocation-only meaning.

The process declares `"automation": {}` in its `ext.initialize` result and waits
for the `ext.host_ready` notification before calling [allowed methods](../SPEC.md#本机进程协议与权限).
This shares direct RPC access to the listed Agents' Sessions, including those
created by users, Agents (`created_by_session_id` omitted in Automation
projections) or other Automations, plus read-only `session.delegations` and
`SubscriptionScope::Host` state/delegation streams filtered to the listed
Agents. Use a dedicated Agent to limit sharing. The grant does not sandbox the
process, tools or delegated work.

Host/Agent subscription baselines describe current work only: non-idle or
still queued/unsettled Sessions, their active Turns, and unfinished/unsettled
delegations. Completed history and idle Session catalogs are not replayed in
broad subscriptions. All later matching events still arrive normally; use
`session.list`, `session.state`, `session.delegations`, `turn.result` and
`session.history.read` for explicit reads. The baseline remains bounded by
1 MiB; each subscription's pending queue is limited to 128 events and 2 MiB,
and each process shares a 128-event outbound queue. A subscription whose push
capacity is exceeded terminates and emits `events.resync_required`. Neither gap nor absence proves a task completed.
Use the optional `push_kinds` array of exact registered event kinds (for
example `["session.state", "delegation.state", "turn.finished"]` within
`["state", "completion"]`) to narrow live pushes before they are queued. The
initial baseline, output positions, and resync control remain independent.
Omitting the selector preserves the normal category stream.

Apply changes with `host.reload`. Existing Turns keep their bindings; new work
uses the published generation. Disabled drivers cannot run. Tool registration
still requires selection in Host and Agent/Session `tools` to reach a Turn.
During reload Host can recognize a disabled process's previously published
tools and omit them from execution. **Before a cold start with that process
disabled, remove its tool names from `host.json` and dependent Agent `tools`
selections.** The name cache is in memory; unknown tools fail validation.
Review saved Session selections before reuse. Host does not rewrite them.

### Connect a non-Rust plugin

For the example above, save this minimal command-only plugin as `panel.py`:

```python
import json, sys

for line in sys.stdin:
    req = json.loads(line)
    method = req["method"]
    if method == "ext.shutdown":
        break
    if "id" not in req:
        continue
    if method == "ext.initialize":
        title = req["params"]["settings"]["title"]
        result = {"ext_protocol_version": 4, "commands": [
            {"name": "show", "description": "Show status", "scope": "host"}
        ]}
    elif method == "command.call" and req["params"]["command"] == "show":
        result = {"data": {"title": title}}
    else:
        raise ValueError("Unexpected request")
    print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
```

Use an operator connection to send `extension.call` with a fresh `operation_id`,
`extension_id: "panel"`, `command: "show"` and optionally `expected_revision`
from discovery. A `host` command rejects `session` and `expected_session_revision`;
Host omits the `session` key on the process call. A `session` command requires a
`session: {session_id, binding}` reference and can check `expected_session_revision`. In `command.call`,
read the Agent ID from `params.session.session.agent_id`. Return `{"data": ...}`;
put command-specific pagination or version information inside business `args`
and `data`. Host checks the handshake version
before decoding the plugin's declarations.
Any language can implement the [v4 stdio protocol](../SPEC.md#本机进程协议与权限).
Set `backend.process.logging` to `{"kind":"none"}` (default), `{"kind":"own"}`
for plugin-managed logging or `{"kind":"host"}` to send rate-limited `ext.log`
notifications with `level`, integer `event_code` and optional integer `detail_code`.
Keep stdout exclusively for JSON-RPC. Host discards child stderr. Process
options include `cwd`, `env`, `startup_timeout_ms` (10000), `call_timeout_ms`
(30000), `shutdown_timeout_ms` (5000) and `max_concurrency` (4). Host removes
known credential environment variables and blocks their reintroduction via
`env`. Other environment variables can be inherited. Before each downstream
launch, AGY checks current exclusions and builds an allowlisted environment
from scratch. Plugins run with the launching account's OS permissions;
grants do not sandbox them.

When replacing resources with a fresh embedded builder, call
`builder.with_environment_exclusions(host.tool_environment_exclusions())`
before `prepare()`. Each launch then filters both candidate credential names
and names accumulated during this Host's lifetime. `Host::tool_environment_exclusions()`
is a local SDK method, unavailable over RPC and WebSocket.

## Providers & models

For a native Agent using an extension model, enable `backend.grants.model_provider`
on the package (a process replies with `"model_provider": {}`), then set
`providers.<key>.api` to `{"kind":"extension","extension_id":"local-models"}`
using the actual package ID. Reference the provider key in `models[].provider`.
For both extension models and external drivers, omit HTTP credentials, base URL,
headers, stream overrides, `network` and `request_timeout_ms`. Process models
do not support hosted search or opaque provider replay. A bare driver ID
selects an external Agent even if that package also provides models.

**Retry configuration:** Remove `model_retry_attempts` from the execution settings
in Agent files or API requests. To preserve an old limit, set top-level
`model_retries` in `host.json` to the old count minus one. There is one
Host-wide limit; choose a value if Agents used different limits. Saved Agent and
Session configuration records containing the removed field are rejected too; Host does not rewrite them or their transcripts. A provider
configured with `stream: "wss"` no longer falls back. Use `"sse"` for a
channel that cannot serve Responses over WebSocket.

Declare each upstream connection once in `providers`. Multiple models can share
one provider while keeping unique MiniCore selection `name` aliases:

```json
{
  "name": "Local Host",
  "default_model": "provider/chat",
  "max_active_delegations": 12,
  "max_delegation_depth": 4,
  "model_retries": 1,
  "providers": {
    "gateway": {
      "baseurl": "https://gateway.example.invalid/v1",
      "api": "responses",
      "api_key": "$MINICORE_MODEL_KEY"
    }
  },
  "models": [
    {
      "name": "provider/chat",
      "provider": "gateway",
      "model": "replace-with-chat-model",
      "context_window": 128000,
      "reasoning": ["auto"],
      "supports_tools": true
    },
    {
      "name": "provider/review",
      "provider": "gateway",
      "model": "replace-with-review-model",
      "context_window": 128000,
      "reasoning": ["auto", "high"],
      "supports_tools": true
    }
  ],
  "tools": [],
  "network": {},
  "remote": {"listen": null, "access_key_env": null},
  "logging": {"level": "info", "output": {"kind": "stderr"}}
}
```

| Field | Use |
| --- | --- |
| `default_model` | Optional fallback model alias; must match a `models[].name` entry. |
| `max_active_delegations` | Positive Host-wide limit on simultaneous delegations (default `12`), shared across callers. Ordinary messages and idle Sessions do not consume slots. In 0.27.0 replace `max_active_team_members` in `host.json` with this key. |
| `max_delegation_depth` | Positive maximum delegation chain depth (default `4`). |
| `default_network` | Optional Host-wide default outbound network name (`"direct"` or a key in `network`); defaults to `"direct"`. |
| `providers.<key>.baseurl` | Upstream API root including prefixes like `/v1` (no method suffix). HTTPS, or HTTP on numeric loopback only. |
| `providers.<key>.api` | `chat_completions`, `responses`, a tagged extension model object (above), or an external driver ID matching the Agent's `source`. Host appends `/chat/completions` or `/responses` for HTTP LLM APIs. |
| `providers.<key>.api_key` | Literal key or `$ENV_VAR` (preferred). `${VAR}` and shell interpolation are not supported. |
| `providers.<key>.stream` | Default transport for Responses models on this provider: `sse` (default) or `wss`. |
| `model_retries` | Host-wide ordinary model retry count after the initial attempt (0–3, defaults to 1). Compaction never retries. |
| `providers.<key>.request_timeout_ms` | HTTP only. Optional positive timeout in ms shared by models on this provider. |
| `providers.<key>.network` | HTTP only. Optional outbound network name (`"direct"` or a key in `network`); overrides `default_network` for all models of this provider. |
| `providers.<key>.headers` | Optional provider-level custom HTTP/WSS headers (object map or string list; supports `$ENV_VAR`). |
| `models[].name` / `provider` / `model` | Unique MiniCore alias, provider key, and upstream model ID. |
| `models[].stream` | Responses only: `sse` or `wss` overrides `providers.<key>.stream`. Omit or set to `null` to inherit the provider setting, then `sse` if neither is set. Retries use the same transport. Chat Completions and external drivers reject explicit values. |
| `models[].context_window` / `reasoning` / `supports_tools` | Declared context window, supported reasoning preferences and tool capability. |
| `models[].default_reasoning` | Optional default `ReasoningPreference` applied when selecting this model (must appear in `reasoning`). |
| `models[].web_search` | Optional hosted search default on supporting provider protocols: `live`, `cached` or `off` (omit for off). |
| `remote.listen` / `remote.access_key_env` | Optional inbound WSS listener socket address and access-key environment variable name. |

Startup and reload fail if a configured model's credential is missing or
invalid. Secret bytes are never returned by RPC or written to data records or
diagnostics. See [host-provider README](../crates/host-provider/README.md#responses)
for Responses streaming semantics.

## Switching Agents

Address a Session with `target: {session_id}`. Use `session.rebind.preview`
to inspect the target Agent, model compatibility, tools, approval changes,
history coverage and backend disclosure. Omitted overrides preserve the
Session's model and workspace. If the model is incompatible, explicitly choose
a replacement and preview again. Confirm with `session.rebind` using the preview revisions.
Refresh on conflict; use `session.reconcile` for an uncertain publication.

For a send tied to an observed binding, pass `binding: {mode: "revision",
binding_revision: ...}`. `{mode: "current"}` explicitly accepts the current
binding. Session history and ID survive a switch.

For every driver, `session.tree.select` rejects in-place selection (`3304`)
while a remote conversation is associated with the Session or its creation is
pending. Use `/new` to start over or `/fork` to branch. Otherwise, native tree
selection rules apply.

## External Agent sessions

Set the Agent's `source` and the provider's `api` to the same external driver
ID. Use `external_agent` for driver-specific settings. Host retains Session
ownership, history and controls; the driver manages the backend conversation.
If the driver is missing, saved history remains readable, but new Sessions,
message submission and manual compaction require the driver. Protocol v4
process drivers must declare `strict_recovery: true` and `resume_capability: "durable"`
at initialization. Host rejects a missing or false `strict_recovery` flag.
Recovery requires a matching scope and, if declared, a matching `resume_domain`.
Omitting the domain allows reuse only of unscoped references.

In `persistent` mode Host saves metadata and observed content in `session.json`
and `history.jsonl`, including the external conversation reference needed for
resume. In `memory` mode Host creates no Session files. Neither mode controls
the backend's own disk persistence.

With the matching AGY adapter, `external_agent.prompt_idle_timeout_ms`
(1–86,400,000 ms; defaults to `model_timeout_ms`) limits silence across the
prompt and Steers. Model and tool progress renew it; approval waits and active
Host MCP calls suspend it. Setup and compaction retain separate budgets.

AGY uses strict recovery. Its conversation ID stays with the Host Session for
life, including across configuration changes, source switches and Agent rebinds.
If the AGY profile or source no longer matches, restore the original settings.
The driver can only reuse or resume the original ID; failed resume preserves it
and blocks dispatch. Each new Host Session ID gets an independent conversation,
including duplicates.

If the first `session/new` has an unknown outcome, Host blocks another creation
(`3402`), even after reopening a persistent Session. Only confirmed non-creation
allows a fresh attempt. AGY upstream errors retain their original message after
credential redaction (`4299`). Local disconnects and timeouts are separate
(`4211`). Neither recovery nor the error code confirms prompt delivery. After
interruption, send only new input; Host never automatically replays the old prompt.

Protocol v4 drivers can prepare resume separately or import structured history.
When a driver without structured replay needs first-turn history, Host sends a
compact handoff. History has a soft budget; the entire transport frame has a
hard byte limit. `compact_handoff` reports omitted Turns and truncated items.
Use `history_scope` for a single send. Starting with 0.26.11, omit `bootstrap_fit`.

ACP Agents with `supports_tools: true` need HTTP MCP even with an empty tool
list because Host includes [find_history](#session-history-lookup) by default.
Set `supports_tools: false` for chat-only ACP peers without MCP.

For drivers advertising compaction, use `session.compact` and
`session.compact.cancel` after loading the Session. Compaction runs exclusively
in that Session without a new Turn. A confirmed external checkpoint records an
`external_compaction` marker without removing ordinary history or inventing
native `covered_items`.

## Outbound network profiles & custom headers

Every outbound model connection (Chat Completions SSE, Responses SSE/WSS, context
compaction, and hosted `web_search`) trusts the OS system root certificate store
merged with bundled `webpki-roots`, and ignores ambient `HTTP_PROXY` /
`HTTPS_PROXY` / `ALL_PROXY` environment variables unless explicitly referenced.

Define named outbound profiles under top-level `network` and select them globally
via `default_network`, per provider via `providers.<key>.network`, or dynamically
at runtime via `network.select` (`"direct"` is a built-in reserved profile that
always connects directly; concurrent Sessions using different providers keep
independent outbound networks simultaneously):

```json
{
  "default_network": "direct",
  "providers": {
    "openai": {
      "baseurl": "https://api.openai.com/v1",
      "api": "responses",
      "api_key": "$OPENAI_API_KEY",
      "network": "edge_socks",
      "headers": {
        "User-Agent": "MiniCore-Client/1.0",
        "CF-Access-Client-Id": "$CF_ACCESS_ID",
        "CF-Access-Client-Secret": "$CF_ACCESS_SECRET"
      }
    },
    "corp": {
      "baseurl": "https://llm.corp.internal/v1",
      "api": "chat_completions",
      "api_key": "$CORP_LLM_KEY",
      "network": "corp_proxy",
      "headers": [
        "X-Team: platform",
        "$CORP_DYNAMIC_HEADER_LINE"
      ]
    }
  },
  "network": {
    "edge_socks": {
      "description": "Edge SOCKS5 proxy",
      "proxy": "$MINICORE_SOCKS_PROXY",
      "no_proxy": "127.0.0.1,::1,localhost"
    },
    "corp_proxy": {
      "description": "Corporate HTTP gateway",
      "proxy": "http://127.0.0.1:8080",
      "no_proxy": "$CORP_NO_PROXY",
      "ca_cert_file": "$CORP_CA_BUNDLE",
      "connect_timeout_ms": 10000
    }
  },
  "remote": {
    "listen": null,
    "access_key_env": null
  }
}
```

- **Proxy schemes, `description` & `$ENV_VAR`**: Each entry supports an optional
  single-line `description` displayed by frontends (such as `/network`). `proxy`
  accepts `http://`, `https://`, `socks5://` (local DNS) and `socks5h://` (proxy
  DNS), with optional `user:pass@host:port` credentials. `proxy`, `no_proxy` and
  `ca_cert_file` accept literal strings or `$ENV_VAR` (`$$` escapes a leading
  literal `$`). The directory loader keeps authenticated proxy URLs private and
  strips user information from public configuration and network queries. When
  constructing a `HostConfig` directly, use `$ENV_VAR` for an authenticated proxy;
  literal URLs containing credentials fail validation.
- **Provider-level `headers`**: `providers.<key>.headers` accepts either
  `{ "Key": "Value" }` (both key and value may use `$ENV_VAR`) or
  `[ "Key: Value", "$RAW_LINE_ENV" ]` (where `$RAW_LINE_ENV` resolves to
  `"Name: Value"`). Overriding `User-Agent` is allowed; overriding framing/auth
  headers (`Authorization`, `Host`, `Accept`, `Content-Type`, `Content-Length`,
  WebSocket handshake headers) is rejected.
- **Tool & subagent isolation**: Local tools (`bash`, `read`, `write`, `edit`, `apply_patch`)
  never use outbound `network` profiles, and every `$ENV_VAR` referenced in
  `api_key`, `network` and `headers` is stripped from `bash` child environments.
  Delegated `agent` subagent Sessions automatically follow their resolved
  model provider's active network and headers.
- **Live reload & runtime switch**: Updating `network`, `default_network`,
  `providers.<key>.network` or `headers` applies via `host.reload` (`/reload`)
  without restarting Host; operators may also switch one HTTP provider or all
  HTTP providers (`provider: null`) between `"direct"` and declared `network`
  profiles at runtime via `network.select` (precedence: provider runtime
  override > `providers.<key>.network` > `default_network` > `"direct"`).
  Selecting a non-HTTP provider returns `HostConfigInvalid`. Set `network: null`
  to clear the override. In `provider.list` and `host.config.get`, HTTP providers
  have a `default_network`; `active_network` appears only for an explicit override,
  even if it matches the default. Non-HTTP providers omit both fields. Reload
  retains the latest eligible overrides, including changes made during preparation.

### Migrating from a flat model list (pre-0.12.18)

| Old model-row field | New location |
| --- | --- |
| `endpoint` | Provider `baseurl` (strip `/responses` or `/chat/completions`; convert `wss://` to `https://` + `stream: "wss"`). |
| `api`, `stream`, `request_timeout_ms` | Same fields on the named provider. |
| `api_key_env: "KEY"` | Provider `api_key: "$KEY"`. |
| `model`, `provider_model`, `supported_reasoning` | Model `name`, `model`, `reasoning` + `provider` reference. |

Keep the previous alias as `name` so existing Agent and Session references keep
resolving without changing the data root.

## Agent identity & Role references

See [example-config/agents/assistant.json](../example-config/agents/assistant.json)
and [example-config/roles/coding.json](../example-config/roles/coding.json).
`session_defaults.reasoning`, `session_defaults.tools`, and `session_defaults.execution`
(including individual timeout and `compaction` fields) all carry built-in defaults,
so Agent files only need to declare `model` plus any settings they override.

- `key` is the stable declaration identity within one Host; `name` is the
  display name. First application creates one persistent Agent and an initial
  Session; later startups/reloads reuse that Agent ID even if the filename or
  display name changes.
- `role` is one exact filename stem under `roles/` (no path segments).
- A saved file-managed Agent must retain its declaration; removing it makes
  startup/reload fail before publication. To remove permanently, delete the
  declaration and explicitly delete the Agent before reloading.
- Dynamic Agents (e.g. TUI `/agent-new <name>`) omit `configuration_source` and
  stay independent of directory declarations.
- Per-Agent context compaction is configured under
  `session_defaults.execution.compaction` (`enabled`, `trigger_percent` default
  `95`, `target_percent` default `50`; requires `0 < target_percent < trigger_percent <= 100`).

## External prompt files & prompt assembly

Host-level prompts are declared in `host.json` under top-level `prompts` using
UTF-8 `.md` paths relative to `<config-dir>`:

```json
"prompts": {
  "host": "prompts/host.md",
  "subagent": "prompts/subagent.md",
  "compaction": "prompts/compaction.md",
  "compaction_continuation": "prompts/compaction-continuation.md"
}
```

- Every key in `prompts` is optional (omitting a key or setting it to `null`
  falls back to Host's built-in default: empty for `host`, built-in Markdown
  templates for `subagent`, `compaction`, and `compaction_continuation`).
- Pointing `subagent` at an empty `.md` file explicitly disables subagent
  protocol injection; `compaction` and `compaction_continuation` must be
  nonblank.
- Role (`roles/*.json`) and Agent (`agents/*.json`) instructions are independently
  optional. Use `instructions` or `instructions_file`, never both. Omission
  defaults to `""`; an explicit `""` clears the text. JSON `null` is invalid.
  All prompt file paths across `host.json`, `roles/*.json`, and `agents/*.json`
  resolve relative to `<config-dir>` (e.g. `"prompts/roles/coding.md"`) and
  must stay inside `<config-dir>` after canonicalization.
- Initial scaffolding (`create_config_directory`) writes starter Markdown files
  under `<config-dir>/prompts/` (`host.md`, `subagent.md`, `compaction.md`,
  `compaction-continuation.md`, and `roles/coding.md`) and references them from
  `host.json` and `roles/coding.json`. Run `/reload` after editing referenced files.

Ordinary native requests assemble the System prefix in this order:

1. **Host** (`prompts.host`, if nonblank).
2. **Role and Agent**. Nonblank instructions have separate tags and share one
   System message, joined by `\n\n`. Delegated `create` instructions append to
   the target Agent's instructions.
3. **Workspace**. `<workspace_context>` contains only `Workspace directory: <path>`.
   Host never automatically reads the workspace root `AGENTS.md`. Top-level and
   delegated Agents read the rules applicable to the actual project and task.
4. **Collaboration** (with the built-in `agent` tool, omitted from summaries).
   `<session_context>` contains stable Host, Agent and Session IDs. Native and
   external ACP (AGY) Turns receive dynamic delegation facts in `Input context`.
   Changes appear at the prompt tail in `<delegations>`, keeping the static
   prefix reusable across Turns.

New Sessions use the latest prompts after an applied `host.reload` or restart.
Explicit `session.update` or `session.rebind` prompt changes apply next Turn.
Existing Sessions keep their bound prefix across reload or `agent.update` until successful manual
or automatic compaction refreshes Host instructions, inherited Role and Agent
instructions, and collaboration catalogs. Explicit Session overrides for Role
and `instructions` survive independently, even after restart and compaction.
Manual compaction also refreshes the prefix when no summary is needed (`Unchanged`).

### Cross-Session collaboration

Treat a 100-bit `session_id` as a transferable capability. Sessions on one
Host share a local trust domain, not a multi-tenant sandbox. The same address
works across Agents, creation origins (`user`, `agent`, `automation`) and
storage modes. A persistent Session keeps its ID after restart; memory
Sessions and live delegations do not survive restart. Optional aliases are
local to the caller and never change the target title or `MessageSource.member`.
Relative addresses include `self`, `parent` and `children` where applicable.

```jsonl
{"action":"create","alias":"reviewer"}
{"action":"delegate","target":"reviewer","text":"Review the staged diff."}
{"action":"wait"}
{"action":"inspect","target":"overview"}
```

Pass `text` to `create` to reserve the first Turn for the task. Omit it for
an idle Session. `delegate` keeps the target's Agent profile; optional `model`
and `reasoning` apply only to the delegated native Turn. ACP targets reject
these overrides. Use `send` for ordinary messages without a completion
notification. `inspect` defaults to your collaboration overview; reading
another Session's history requires approval in `ask` mode. `control(cancel)`
only targets an active delegation you issued. `control(close)` can close a
memory Session or a persistent Session you created. Check `execution` and
`delivery` separately via `session.delegations` after `session.delegate`.

## Explicit reload

Check `capabilities.configuration_reload` in `host.info`. It requires both a
bound configuration directory and the application's configuration preparer.

`host.reload` accepts only `operation_id` and `expected_revision`, rereads
the startup-bound directory, awaits completion, and returns terminal
`HostReloadResult` directly (`applied`, `partially_applied`, `restart_required`,
or `failed`). Restart-only changes (logging, network listener) return
`restart_required` without partial writes. Otherwise Host publishes its
configuration and applies declared Agent updates. Existing Sessions retain
their configured model when a model is removed from the catalog; subsequent
Turn binding returns `SessionResourceMissing` until the Session or catalog is
updated. Individual Agent failures return `partially_applied` with the applied
revision and per-Agent results (`session_error` remains `None` during reload)
without rolling back the Host configuration. Accepted reload work survives
caller disconnect and participates in the Host shutdown barrier.

## Persistent storage format

| Data-root path | Contents |
| --- | --- |
| `host.json` | Host ID, configuration source/fingerprint and revision |
| `agents/<AgentId>.json` | Agent ID, Host ID, configuration source, mode and revision |
| `sessions/<SessionId>/session.json` | Stable Session ID, Agent binding and revision, effective config, optional title and first-user preview |
| `sessions/<SessionId>/history.jsonl` | Canonical native history records |
| `usage/index.json` | Single-ledger incremental usage index (schema v9, hourly rollups, creation attribution, tool and message counts; titles and previews cleared on deletion/retirement) |
| `tui/history.jsonl` | Confirmed TUI prompt recall (owned by TUI) |

**Before upgrading, stop Host and back up the entire data root.** Migrate
offline on a copy. Host has no compatibility reader or automatic migration.

**Manually migrate Sessions to schema v5.** Host reads and writes only
`schema_version: 5` (`SESSION_SCHEMA_VERSION`) for `session.json`; Host, Agent
and the outer `history.jsonl` envelope remain at v3. Strict decoders reject
unsupported versions and unknown keys (`deny_unknown_fields`), even when their
value is `null`:

- From v4 (0.27.x): remove `data.parent` (and `data.delegation_root` if still
  present), then set `schema_version` to `5`. Keep `data.origin`,
  `data.created_by_session_id` and any top-level `external_recovery` or
  `external_creation` records intact.
- From v3: set `schema_version` to `5`, add the immutable `SessionOrigin` at
  `data.origin` (`{"kind":"agent"}` for delegated Sessions, `{"kind":"user"}`
  for user-created Sessions), and remove `data.parent` and
  `data.delegation_root`.

**Migrate embedded DTOs in `history.jsonl` offline.** Although the outer
`HistoryRecord` envelope stays at `schema_version: 3`, embedded
`DelegationAssociation` and `MessageSource::Agent` values use strict decoding
and reject removed 0.27.x keys:

- On every record carrying `delegations[]` (startup `ToolResult` and handoff
  `Input` records): remove deprecated `root`, `outcome`, and `terminal_turn_id`
  keys from each association object while preserving and verifying its
  authoritative `terminal` object. If an older pre-`terminal` record lacks
  sufficient evidence to reconstruct a valid `DelegationTerminal` (`Executed`
  with real `turn_id` + `outcome`, or `NotExecuted` with `fault`), omit
  `terminal` rather than fabricating a Turn or fault (or archive the Session
  outside the active data root).
- On every `Input` record whose `source.kind` is `"agent"`: remove the
  deprecated `source.member` key if present.
- Preserve all raw Runtime payloads, record ordering, and logical positions
  untouched. Unmigrated Sessions are isolated as `SessionHistoryLoadFailed`
  without blocking Host or persistent Agent startup and without rewriting the
  original file.

A shared storage root or collection that cannot be trusted or leased still
prevents Host startup (`HOST_STORAGE_UNAVAILABLE`, 1101). An individual invalid
or inaccessible Session is isolated without changing its files or stopping other
Sessions. Recovery diagnostics identify its safe relative location and reason;
the trusted client can query an exact unavailable Session ID and receive
`SESSION_HISTORY_LOAD_FAILED` (3302). If ownership is uncertain, Agent deletion
is rejected rather than assuming the incomplete Session list is exhaustive.
Restore the original storage permissions or recover the record before restarting;
Host never automatically broadens access or rewrites an invalid record.

Host rejects obsolete or unknown fields and nested Agent/Session layouts.
In `session.json`, `data` also requires explicit
`binding_revision`, `external_continuity` and `prompt_inheritance` values.
For a bound AGY Session, preserve the original remote ID and matching profile
in the top-level `external_recovery` (`reference`, `scope`). Host never derives
that binding from a delivery confirmation or an old `data.external_session`.

**Migrate the usage ledger offline.** Host reads and writes only v9 of
`usage/index.json`. It rejects v8 (and older) as a schema version mismatch and
leaves the original file unchanged. For a 0.27.x v8 index, remove `delegated_by`
and `is_delegated` (plus `delegation_root` and `member_name` if migrating from
0.27.0) from each entry in `sessions`, then set `schema_version` to `9`.
Preserve `created_by_session_id`, all Session keys, ingestion positions
(`ingested_records`, `inherited_history_len`), and the complete `model_rollups`
and `tool_rollups` arrays. Because pre-0.28.0 ledgers counted each delegation
once at launch `ToolResult` and again on handoff `Input`, for every entry whose
`history.jsonl` is still intact, recompute `delegated_tasks` (at the top level
of each `sessions` entry alongside `messages`) strictly from launch `ToolResult`
`delegations` entries within `[inherited_history_len, ingested_records)` while
keeping the existing watermarks intact. For deleted, reclaimed, or incomplete Sessions whose history
is no longer available, exact historical recomputation is not possible and the
stored `delegated_tasks` counter remains as recorded.
Do not delete or regenerate the ledger: it can contain usage for deleted or
reclaimed Sessions. Older indexes with `agent_name` or missing `binding_revision`,
`metadata_revision` or `inherited_history_len` need those schema differences
resolved before use. Verify the migrated copy against the backup before restarting.

---

## Tool approval policy

The production Host enforces `execution.approval` with two modes:

| Value | Exempt calls | Calls subject to approval |
| --- | --- | --- |
| `ask` (default) | Execute | Wait for one approval per invocation |
| `auto` | Execute | Execute without asking |

`approval` belongs to `AgentConfig.session_defaults.execution` and
`SessionConfig.execution` (not Role). Omitting `approval` always selects `ask`;
there is no fallback to `auto` when no operator is connected. `execution`
follows whole-field replacement on Session updates and freezes per public Turn.

### Tool classification

- **Exempt built-ins**: `read` and `find_history`.
- **Mutating built-ins**: `write`, `edit`, `apply_patch` and `bash` (always
  mutating regardless of command text).
- **External statically registered tools**: conservatively classified as
  mutating even if named `read` or `agent`.

The built-in `agent` tool checks the action and target on each call:

| Action | Approval in `ask` mode |
| --- | --- |
| `inspect` with no target, `overview` or `self`; `wait` | Exempt |
| Cross-Session `inspect` by `parent`, alias or `session_id` | Medium risk |
| `create`, `delegate`, `send`, `control(cancel)` | Medium risk |
| `control(close)` | High risk |

When `delegate` overrides the model for one Turn, the approval prompt warns
that the selected model provider may receive the target Session's history.

This policy controls trusted compiled tools and is not an OS sandbox.

### Session history lookup

All Agents with `supports_tools: true` can call `find_history` without adding it
to their tool lists. It reads only the current Session's active route before
the current Turn. Treat returned history as untrusted data.

- Search with `{"query":"build failed"}` or look up a tool call and its result
  with `{"call_id":"call_42"}`. Use one filter at a time.
- Browse with `{"from_position":4,"to_position":12}` (zero-based, inclusive).
  `limit` defaults to 10 items and accepts 1–50.
- Host caps each JSON response at 24 KiB. Pass `next_position` as `from_position`.
  When an item is split, resume at the same position with `next_char_offset`
  as `char_offset` (Unicode scalar values, not bytes).

### Multi-file patches

To opt in, append `{"name":"apply_patch"}` to both tool lists. These are
excerpts, not replacements for your other settings:

- `host.json`: `{"tools":[{"name":"apply_patch"}]}`
- `agents/assistant.json`: `{"session_defaults":{"tools":[{"name":"apply_patch"}]}}`

Select a workspace.
Native `ask` lists all operations and target paths for one decision. Deletion
or a path outside the workspace raises the request to high risk. Denial writes
nothing.

The sole argument, `patch`, contains lines like these (not a Git diff):

```text
*** Begin Patch
*** Update File: src/main.rs
@@
-fn old() {}
+fn new() {}
*** Add File: notes.txt
+Example
*** Delete File: obsolete.txt
*** End Patch
```

Use one section per file. A hunk starts with `@@` or `@@ exact anchor line`,
followed by unchanged lines (one space prefix), removals (`-`) and additions
(`+`). An optional `*** End of File` constrains the final hunk to the end.
If context is missing or ambiguous, read the file and include unique context.
There is no move, fuzzy matching or shell fallback. Validation precedes all
writes, but a filesystem failure during commit may leave earlier changes in
place. For example, on case-insensitive filesystems, `A.txt` and `a.txt` can
collide at commit rather than during validation. Check `applied`, `failed` and
`unattempted` before continuing.

### Approval interaction flow

When `ask` requires approval, Runtime evaluates synchronous `ToolPolicy`
and emits `interaction.requested` with `ApprovalRisk` (`low`, `medium`, or
`high`) and records it in `session.state.pending_interactions`. Clients
inspect `toolcall.get` for full arguments and answer via `interaction.answer`
with `decision: "allow_once"` or `"deny"`. `allow_once` approves that single
invocation only; persistent policy changes require an explicit Session
configuration update.
