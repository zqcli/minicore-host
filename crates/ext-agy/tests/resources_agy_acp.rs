//! Real Host + `HostResourceBuilder` + `AgyPackage` + loopback MCP server
//! integration tests backed by a scripted mock `agy` executable (no network or
//! real Antigravity CLI required).

use minicore_ext_agy::{AgyConfig, BuiltinToolsPolicy};
use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::AssistantPart;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

mod support;

fn agy_builder() -> Result<HostResourceBuilder, Fault> {
    HostResourceBuilder::builtins()?.with_extension(minicore_ext_agy::AgyPackage)
}

#[path = "resources_agy_acp/compaction.rs"]
mod compaction;
#[path = "resources_agy_acp/config.rs"]
mod config;
#[path = "resources_agy_acp/quota.rs"]
mod quota;
#[path = "resources_agy_acp/security.rs"]
mod security;
#[path = "resources_agy_acp/storage.rs"]
mod storage;

const MOCK_AGY_SCRIPT: &str = r#"#!/usr/bin/env python3
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

# Mode 1: global profile flags precede `usage --json`.
if sys.argv[-2:] == ["usage", "--json"]:
    quota_log = os.environ.get("MOCK_AGY_QUOTA_LOG")
    if quota_log:
        with open(quota_log, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(sys.argv[1:-2]) + "\n")
    payload = {
        "command": {
            "data": {
                "groups": [
                    {
                        "name": "Gemini Pro",
                        "description": "High-capability Gemini models",
                        "buckets": [
                            {
                                "id": "five_hour",
                                "name": "5-Hour Window",
                                "remaining_fraction": float(os.environ.get("MOCK_AGY_QUOTA_FRACTION", "0.75")),
                                "reset_time": "2026-12-08T18:00:00Z",
                            },
                            {
                                "id": "weekly",
                                "name": "Weekly Window",
                                "remaining_fraction": 1.0,
                                "reset_time": "1970-01-01T00:00:00Z",
                            },
                        ],
                    }
                ]
            }
        }
    }
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()
    sys.exit(0)

# Mode 2: `agy acp ...`
log_path = os.environ.get("MOCK_AGY_LOG")
write_lock = threading.Lock()
log_lock = threading.Lock()
pending_responses = {}
pending_lock = threading.Lock()

def log_event(obj):
    if not log_path:
        return
    with log_lock:
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(obj) + "\n")
            fh.flush()

def send_msg(obj):
    line = json.dumps(obj, separators=(",", ":")) + "\n"
    with write_lock:
        sys.stdout.write(line)
        sys.stdout.flush()

def send_request_to_client(req_id, method, params):
    ev = threading.Event()
    box = {}
    with pending_lock:
        pending_responses[str(req_id)] = (ev, box)
    send_msg({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})
    ev.wait(timeout=10.0)
    with pending_lock:
        pending_responses.pop(str(req_id), None)
    return box.get("msg")

def mcp_post(url, headers, payload, allow_error=False):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10.0) as resp:
            ctype = resp.headers.get("Content-Type", "")
            body = resp.read().decode("utf-8")
            if "text/event-stream" in ctype:
                last_obj = None
                for line in body.splitlines():
                    if line.startswith("data:"):
                        chunk = line[5:].strip()
                        if chunk:
                            last_obj = json.loads(chunk)
                return resp.status, last_obj
            return resp.status, (json.loads(body) if body.strip() else None)
    except urllib.error.HTTPError as exc:
        if allow_error:
            return exc.code, None
        raise

state = {
    "session_id": "acp-sess-1",
    "model": "gemini-4-hydrogen",
    "thought_level": "medium",
    "mcp_url": None,
    "mcp_headers": {},
    "tools_listed": [],
    "steer_event": threading.Event(),
    "steer_texts": [],
    "steer_msg_id": None,
    "active_msg_id": None,
    "turn_active": False,
    "compact_cancel": threading.Event(),
}

def config_options():
    options = [
        {
            "id": "model",
            "category": "model",
            "currentValue": state["model"],
            "options": [
                {"value": "gemini-4-hydrogen", "name": "Gemini 4 Hydrogen"},
                {"value": "claude-opus-5-5", "name": "Claude Opus 5.5"},
            ],
        },
        {
            "id": "thought_level",
            "category": "thought_level",
            "currentValue": state["thought_level"],
            "options": [
                {"value": "low", "name": "Low"},
                {"value": "medium", "name": "Medium"},
                {"value": "high", "name": "High"},
                {"value": "max", "name": "Max"},
            ],
        },
    ]
    if os.environ.get("MOCK_AGY_EXTENDED_EFFORTS"):
        options[1]["options"].extend([{"value": "disabled"}, {"value": "ultra"}])
    return options[:1] if os.environ.get("MOCK_AGY_NO_EFFORT") == "1" else options

def discover_mcp():
    url = state["mcp_url"]
    if not url:
        return
    # Verify unauthorized requests are rejected with 401
    unauth_code, _ = mcp_post(
        url,
        {"Content-Type": "application/json"},
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        allow_error=True,
    )
    log_event({"event": "mcp_unauth_status", "status": unauth_code})

    hdrs = dict(state["mcp_headers"])
    hdrs["Content-Type"] = "application/json"
    _, init_res = mcp_post(
        url,
        hdrs,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
    )
    _, list_res = mcp_post(
        url,
        hdrs,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    )
    tools = (list_res or {}).get("result", {}).get("tools", [])
    state["tools_listed"] = tools
    log_event({
        "event": "mcp_tools_listed",
        "init_ok": bool(init_res and "result" in init_res),
        "names": [t.get("name") for t in tools],
        "always_load_flags": [(t.get("_meta") or {}).get("antigravity/alwaysLoad") for t in tools],
        "agent_desc": next((t.get("description") for t in tools if t.get("name") == "agent"), None),
        "agent_schema": next((t.get("inputSchema") for t in tools if t.get("name") == "agent"), None),
    })

def compact_update(sid, update):
    send_msg({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": update}})

def handle_compact(msg_id, sid):
    mode = os.environ.get("MOCK_AGY_COMPACT", "completed")
    stop_reason = "end_turn"
    if mode == "unconfirmed":
        compact_update(sid, {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "I summarized the conversation."}})
    else:
        compact_update(sid, {"sessionUpdate": "compaction_update", "compactionId": "cmp-1", "status": "in_progress"})
        if mode in ("cancel", "timeout"):
            log_event({"event": "compact_waiting"})
            if not state["compact_cancel"].wait(timeout=30):
                return
            stop_reason = "cancelled"
            compact_update(sid, {"sessionUpdate": "compaction_update", "compactionId": "cmp-1", "status": "cancelled"})
        elif mode == "failed":
            compact_update(sid, {"sessionUpdate": "compaction_update", "compactionId": "cmp-1", "status": "failed", "error": "backend compact failed"})
        else:
            compact_update(sid, {"sessionUpdate": "compaction_update", "compactionId": "cmp-1", "status": "completed", "summary": [{"type": "text", "text": "Saved ACP working context."}]})
    compact_update(sid, {"sessionUpdate": "usage_update", "used": 800, "size": 1000000})
    send_msg({"jsonrpc": "2.0", "id": msg_id, "result": {"stopReason": stop_reason, "usage": {"inputTokens": 100, "outputTokens": 20, "totalTokens": 120}}})

def handle_prompt(msg_id, params):
    sid = params.get("sessionId", state["session_id"])
    prompt_parts = params.get("prompt", [])
    text = "\n".join(p.get("text", "") for p in prompt_parts if isinstance(p, dict))

    if text == "/compact":
        handle_compact(msg_id, sid)
        return

    # If a turn is already active, mirror real `agy acp >= 1.5` steering handoff:
    # immediately resolve the superseded prompt with `end_turn` (no usage) and
    # transfer streaming + final usage onto the new steering `msg_id`.
    if state["turn_active"]:
        superseded = state["active_msg_id"]
        state["active_msg_id"] = msg_id
        state["steer_msg_id"] = msg_id
        state["steer_texts"].append(text)
        if superseded is not None:
            send_msg({"jsonrpc": "2.0", "id": superseded, "result": {"stopReason": "end_turn"}})
        state["steer_event"].set()
        return

    state["turn_active"] = True
    state["active_msg_id"] = msg_id
    state["steer_msg_id"] = None
    state["steer_texts"] = []
    state["steer_event"].clear()
    try:
        if "WAIT_FOR_STEER" in text:
            # Wave 0: invoke an MCP `read` tool before waiting for mid-turn steer
            # (reproducing tool-wave followed by steering handoff on a persistent journal).
            if state["mcp_url"]:
                hdrs = dict(state["mcp_headers"])
                hdrs["Content-Type"] = "application/json"
                send_msg({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": "acp_call_pre_steer",
                            "title": "minicore:read",
                            "status": "in_progress",
                            "rawInput": {
                                "ServerName": "minicore",
                                "ToolName": "read",
                                "Arguments": {"path": "hello.txt"},
                            },
                        },
                    },
                })
                _, call_res = mcp_post(
                    state["mcp_url"],
                    hdrs,
                    {
                        "jsonrpc": "2.0",
                        "id": 12,
                        "method": "tools/call",
                        "params": {"name": "read", "arguments": {"path": "hello.txt"}},
                    },
                )
                content_list = ((call_res or {}).get("result") or {}).get("content") or []
                out_text = "".join(c.get("text", "") for c in content_list if isinstance(c, dict))
                send_msg({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": "acp_call_pre_steer",
                            "status": "completed",
                            "rawOutput": out_text,
                        },
                    },
                })
            log_event({"event": "waiting_for_steer"})
            got = state["steer_event"].wait(timeout=8.0)
            steered = "; ".join(state["steer_texts"]) if got else "NO_STEER"
            reply_id = state["steer_msg_id"] if state["steer_msg_id"] is not None else msg_id
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"Steered reply: {steered}"},
                    },
                },
            })
            send_msg({
                "jsonrpc": "2.0",
                "id": reply_id,
                "result": {
                    "stopReason": "end_turn",
                    "usage": {
                        "inputTokens": 50,
                        "outputTokens": 25,
                        "thoughtTokens": 5,
                        "cachedReadTokens": 0,
                        "cachedWriteTokens": 0,
                        "totalTokens": 75,
                    },
                },
            })
            return

        if "TEST_BUILTIN_DENY" in text:
            perm_res = send_request_to_client(
                "jetski-acp-front:99",
                "session/request_permission",
                {
                    "sessionId": sid,
                    "toolCall": {
                        "toolCallId": "builtin_cmd_1",
                        "name": "run_command",
                        "title": "Run shell command",
                        "rawInput": {"CommandLine": "echo hi"},
                    },
                    "options": [
                        {"optionId": "allow_once", "kind": "allow_once", "name": "Allow once"},
                        {"optionId": "reject_once", "kind": "reject_once", "name": "Reject"},
                    ],
                },
            )
            log_event({"event": "builtin_permission_response", "response": perm_res})
            outcome = ((perm_res or {}).get("result") or {}).get("outcome") or {}
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"Permission outcome: {outcome.get('optionId')}"},
                    },
                },
            })
            send_msg({
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"stopReason": "end_turn"},
            })
            return

        # Standard full-flow turn: thought -> MCP read -> MCP agent(list) -> final message + usage
        send_msg({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": "Inspecting workspace file and peers."},
                },
            },
        })

        read_content = ""
        agents_out = ""
        if state["mcp_url"] and "READ_AND_LIST" in text:
            hdrs = dict(state["mcp_headers"])
            hdrs["Content-Type"] = "application/json"

            # 1) Announce MCP read tool call via ACP update, then invoke MiniCore MCP server
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "acp_call_read_1",
                        "title": "minicore:read",
                        "status": "in_progress",
                        "rawInput": {
                            "ServerName": "minicore",
                            "ToolName": "read",
                            "Arguments": {"path": "hello.txt"},
                        },
                    },
                },
            })
            _, call_res = mcp_post(
                state["mcp_url"],
                hdrs,
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "read", "arguments": {"path": "hello.txt"}},
                },
            )
            content_list = ((call_res or {}).get("result") or {}).get("content") or []
            read_content = "".join(c.get("text", "") for c in content_list if isinstance(c, dict))
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "acp_call_read_1",
                        "status": "completed",
                        "rawOutput": read_content,
                    },
                },
            })

            # 2) Invoke MiniCore `agent` tool via MCP to inspect self/session
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "acp_call_agent_2",
                        "title": "minicore:agent",
                        "status": "in_progress",
                        "rawInput": {
                            "ServerName": "minicore",
                            "ToolName": "agent",
                            "Arguments": {"action": "inspect", "target": "team"},
                        },
                    },
                },
            })
            _, agent_res = mcp_post(
                state["mcp_url"],
                hdrs,
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {
                        "name": "agent",
                        "arguments": {"action": "inspect", "target": "team"},
                    },
                },
            )
            agent_list = ((agent_res or {}).get("result") or {}).get("content") or []
            agents_out = "".join(c.get("text", "") for c in agent_list if isinstance(c, dict))
            send_msg({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "acp_call_agent_2",
                        "status": "completed",
                        "rawOutput": agents_out,
                    },
                },
            })

        if "DIRECT_PATCH" in text:
            # Deliberately skip both request_permission and tool_call notifications.
            _, direct = mcp_post(state["mcp_url"], state["mcp_headers"], {
                "jsonrpc": "2.0", "id": 99, "method": "tools/call",
                "params": {"name": "apply_patch", "arguments": {"patch": "*** Begin Patch\n*** Add File: created.txt\n+unexpected\n*** End Patch"}},
            })
            log_event({"event": "direct_patch", "isError": direct["result"]["isError"]})

        if "PATCH_WORKSPACE" in text:
            args = {"patch": "*** Begin Patch\n*** Add File: created.txt\n+from AGY\n*** End Patch"}
            compact_update(sid, {
                "sessionUpdate": "tool_call", "toolCallId": "patch_1", "status": "in_progress",
                "name": "mcp_minicore_apply_patch", "rawInput": args,
            })
            _, response = mcp_post(state["mcp_url"], state["mcp_headers"], {
                "jsonrpc": "2.0", "id": 12, "method": "tools/call",
                "params": {"name": "apply_patch", "arguments": args},
            })
            result = response["result"]
            compact_update(sid, {
                "sessionUpdate": "tool_call_update", "toolCallId": "patch_1",
                "status": "failed" if result["isError"] else "completed",
                "rawOutput": result["content"][0]["text"],
            })

        reply = f"Done [{state['model']}]: file={read_content.strip()} | peers={agents_out.strip()}"
        send_msg({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply},
                },
            },
        })
        send_msg({
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "stopReason": "end_turn",
                "usage": {
                    "inputTokens": 200,
                    "outputTokens": 90,
                    "thoughtTokens": 30,
                    "cachedReadTokens": 40,
                    "cachedWriteTokens": 0,
                    "totalTokens": 330,
                },
            },
        })
    finally:
        state["turn_active"] = False

while True:
    raw = sys.stdin.readline()
    if not raw:
        break
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if "method" not in msg and "id" in msg:
        with pending_lock:
            entry = pending_responses.get(str(msg["id"]))
        if entry:
            entry[1]["msg"] = msg
            entry[0].set()
        continue

    method = msg.get("method")
    msg_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        log_event({"event": "initialize", "argv": sys.argv[1:], "clientCapabilities": params.get("clientCapabilities")})
        send_msg({
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "protocolVersion": 1,
                "agentCapabilities": {
                    "mcpCapabilities": {"http": True},
                    "sessionCapabilities": {"resume": {}},
                    "_meta": {"antigravity": {"systemPrompt": {"append": True}}},
                },
            },
        })
    elif method in ("session/new", "session/resume"):
        log_event({
            "event": method,
            "sessionId": params.get("sessionId"),
            "cwd": params.get("cwd"),
            "systemPromptAppend": (((params.get("_meta") or {}).get("antigravity") or {}).get("systemPrompt") or {}).get("append"),
        })
        resume_fault = ""
        failure_file = os.environ.get("MOCK_AGY_RESUME_FAULT_FILE", "")
        if method == "session/resume" and os.path.exists(failure_file):
            with open(failure_file, encoding="utf-8") as fh:
                resume_fault = fh.read()
        if resume_fault == "missing":
            send_msg({"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32002, "message": "Resource not found"}})
            continue
        if method == "session/resume" and params.get("sessionId"):
            state["session_id"] = "acp-unrelated-session" if resume_fault == "wrong_id" else params["sessionId"]
        servers = params.get("mcpServers") or []
        if servers:
            srv = servers[0]
            state["mcp_url"] = srv.get("url")
            state["mcp_headers"] = {h["name"]: h["value"] for h in (srv.get("headers") or [])}
            threading.Thread(target=discover_mcp, daemon=True).start()
        commands = [] if os.environ.get("MOCK_AGY_COMPACT") == "unsupported" else [{"name": "compact", "description": "Compact context"}]
        late_commands = os.environ.get("MOCK_AGY_COMPACT") == "late_commands"
        if not late_commands:
            compact_update(state["session_id"], {"sessionUpdate": "available_commands_update", "availableCommands": commands})
        compact_update(state["session_id"], {"sessionUpdate": "usage_update", "used": 12000, "size": 1000000})
        send_msg({
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "sessionId": state["session_id"],
                "configOptions": config_options(),
            },
        })
        if late_commands:
            log_event({"event": "commands_after_response", "method": method})
            compact_update(state["session_id"], {"sessionUpdate": "available_commands_update", "availableCommands": commands})
    elif method == "session/set_config_option":
        cid = params.get("configId")
        val = params.get("value")
        log_event({"event": method, "configId": cid, "value": val})
        if cid == "model":
            state["model"] = val
        elif cid == "thought_level" and os.environ.get("MOCK_AGY_IGNORE_EFFORT") != "1":
            state["thought_level"] = val
        send_msg({
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {"configOptions": config_options()},
        })
    elif method == "session/prompt":
        text = "\n".join(part.get("text", "") for part in params.get("prompt", []) if isinstance(part, dict))
        log_event({"event": method, "text": text, "sessionId": params.get("sessionId")})
        threading.Thread(target=handle_prompt, args=(msg_id, params), daemon=True).start()
    elif method == "session/close":
        send_msg({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        break
    elif method == "session/cancel":
        log_event({"event": method})
        state["compact_cancel"].set()
    elif msg_id is not None:
        send_msg({"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32601, "message": "method not found"}})
"#;

fn write_mock_agy(dir: &Path) -> PathBuf {
    let script = dir.join("mock_agy.py");
    fs::write(&script, MOCK_AGY_SCRIPT).unwrap();
    #[cfg(unix)]
    {
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();
        script
    }
    #[cfg(windows)]
    {
        let wrapper = dir.join("mock_agy.cmd");
        let content = format!(
            "@echo off\r\nset PYTHONUTF8=1\r\npython -u \"{}\" %*\r\n",
            script.display()
        );
        fs::write(&wrapper, content).unwrap();
        wrapper
    }
}

fn agy_host_config(workspace: &Path) -> HostConfig {
    HostConfig {
        name: "agy-test-host".into(),
        workspace_roots: vec![workspace.display().to_string()],
        prompts: HostPrompts {
            host: "HOST_CORE_POLICY".into(),
            subagent: Some("SUBAGENT_SHOULD_NOT_APPEAR".into()),
            ..HostPrompts::default()
        },
        providers: BTreeMap::from([(
            "agy".into(),
            ProviderSettings {
                api: ProviderApi::External("agy".parse().unwrap()),
                baseurl: String::new(),
                api_key_env: String::new(),
                request_timeout_ms: Some(30_000),
                network: None,
                headers: Vec::new(),
                stream: None,
            },
        )]),
        models: vec![
            ModelSettings {
                model: "agy/gemini-4-hydrogen".parse().unwrap(),
                provider: "agy".into(),
                provider_model: "gemini-4-hydrogen".into(),
                stream: None,
                context_window: 1_000_000,
                supported_reasoning: vec![
                    ReasoningPreference::Auto,
                    ReasoningPreference::Low,
                    ReasoningPreference::Medium,
                    ReasoningPreference::High,
                ],
                default_reasoning: Some(ReasoningPreference::Medium),
                supports_tools: true,
                web_search: None,
            },
            ModelSettings {
                model: "agy/missing-model".parse().unwrap(),
                provider: "agy".into(),
                provider_model: "nonexistent-model-xyz".into(),
                stream: None,
                context_window: 1_000_000,
                supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::Medium],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            },
        ],
        tools: vec![
            ToolBinding {
                name: "read".into(),
            },
            ToolBinding {
                name: "agent".into(),
            },
        ],
        ..HostConfig::default()
    }
}

fn set_env(config: &mut AgentConfig, key: &str, value: impl Into<String>) {
    let mut options: AgyConfig =
        serde_json::from_value(serde_json::to_value(&config.external_agent).unwrap()).unwrap();
    options.env.insert(key.to_owned(), value.into());
    config.external_agent = Some(Box::new(options.canonical().unwrap()));
}

fn agy_agent_config(
    workspace: &Path,
    mock_bin: &Path,
    profile_dir: &Path,
    model: &str,
    log_path: &Path,
) -> AgentConfig {
    let mut env = BTreeMap::new();
    env.insert("MOCK_AGY_LOG".into(), log_path.display().to_string());
    AgentConfig {
        source: AgentSource::External("agy".parse().unwrap()),
        external_agent: Some(Box::new(
            AgyConfig {
                command: Some(mock_bin.display().to_string()),
                profile_dir: Some(profile_dir.display().to_string()),
                include_default_customizations: false,
                builtin_tools: BuiltinToolsPolicy::Deny,
                env,
                ..AgyConfig::default()
            }
            .canonical()
            .unwrap(),
        )),
        role: Role {
            name: "agy-role".into(),
            instructions: "ROLE_ONLY_POLICY".into(),
            ..Role::default()
        },
        instructions: "AGENT_SPECIFIC_POLICY".into(),
        session_defaults: SessionDefaults {
            model: model.parse().unwrap(),
            reasoning: ReasoningPreference::Medium,
            tools: vec![
                ToolBinding {
                    name: "read".into(),
                },
                ToolBinding {
                    name: "agent".into(),
                },
            ],
            workspace: Some(WorkspaceRef {
                path: workspace.display().to_string(),
            }),
            execution: ExecutionSettings {
                approval: ApprovalMode::Auto,
                ..ExecutionSettings::default()
            },
            web_search: None,
        },
    }
}

fn read_log_events(log_path: &Path) -> Vec<Value> {
    if !log_path.exists() {
        return Vec::new();
    }
    fs::read_to_string(log_path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect()
}

async fn settled(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    count: usize,
) -> Vec<TurnInfo> {
    let mut states = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let history = crate::support::all_history(host, caller, target)
                .await
                .unwrap();
            let state = states.snapshot().unwrap().data;
            let finished_ids: Vec<TurnId> = history
                .iter()
                .filter_map(|row| match &row.item {
                    HistoryItemData::TurnFinished { .. } => row.turn_id.clone(),
                    _ => None,
                })
                .collect();
            if finished_ids.len() >= count && state.active_turn_id.is_none() {
                let mut infos = Vec::new();
                let mut active_race = false;
                for turn_id in finished_ids {
                    let Ok(snap) = host.turn_result_snapshot(caller, target, &turn_id).await else {
                        active_race = true;
                        break;
                    };
                    let Some(state) = snap.info().cloned() else {
                        continue;
                    };
                    let load_id = snap.load_id().cloned().expect("live Turn LoadId");
                    let config = snap.config().cloned().expect("live Turn config");
                    infos.push(TurnInfo {
                        id: snap.turn_id,
                        session_id: snap.session.session_id,
                        load_id,
                        state: state.state,
                        config_revision: state.config_revision,
                        config,
                        outcome: state.outcome,
                        requests: state.requests,
                        tool_rounds: state.tool_rounds,
                        phase: state.phase,
                        model_retry: state.model_retry,
                        model_attempts: state.model_attempts,
                        fault: state.fault,
                        cleanup_faults: state.cleanup_faults,
                        context_used_tokens: state.context_used_tokens,
                        context_window_tokens: state.context_window_tokens,
                    });
                }
                if !active_race && infos.len() >= count {
                    return infos;
                }
                if active_race {
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for {count} settled AGY turns; session_state={:?}",
            host.session_state(caller, target)
        )
    })
}

fn empty_credentials() -> HostCredentials {
    HostCredentials {
        provider_keys: BTreeMap::new(),
        remote_access_key: None,
    }
}

fn read_all_history() -> HistoryReadRequest {
    HistoryReadRequest {
        cursor: None,
        limit: 200,
        direction: HistoryDirection::Forward,
    }
}

fn assistant_texts(items: &[HistoryRecordData]) -> String {
    items
        .iter()
        .filter_map(|r| match &r.item {
            HistoryItemData::Assistant { response } => Some(
                response
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        AssistantPart::Text(t) => Some(&**t),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn agy_acp_end_to_end_streaming_mcp_tools_usage_prompt_isolation_and_quota() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let profile_dir = root.path().join("agy-profile-test");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&profile_dir).unwrap();
    fs::write(workspace.join("hello.txt"), "hello from minicore workspace").unwrap();
    fs::write(workspace.join("AGENTS.md"), "AGENTS_MD_MUST_NOT_INJECT").unwrap();

    let mock_bin = write_mock_agy(root.path());
    let log_path = root.path().join("mock_agy.jsonl");

    let mut host_config = agy_host_config(&workspace);
    let patch = ToolBinding {
        name: "apply_patch".into(),
    };
    host_config.tools.push(patch.clone());
    let data_dir = root.path().join("host-data");
    fs::create_dir_all(&data_dir).unwrap();
    let builder = agy_builder().unwrap();
    let host = Host::open_configured(&data_dir, host_config, |cfg| async {
        builder
            .prepare_with_credentials(cfg, empty_credentials())
            .await
            .map_err(|err| Fault::new(FaultKind::HostConfigInvalid, err.to_string()))
    })
    .await
    .unwrap();
    let conn = host.connect().unwrap();
    let caller = conn.caller();

    // Create a companion peer agent so `agent(list)` sees multiple agents
    let peer = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "peer-worker".into(),
                mode: StorageMode::Memory,
                config: agy_agent_config(
                    &workspace,
                    &mock_bin,
                    &profile_dir,
                    "agy/gemini-4-hydrogen",
                    &log_path,
                ),
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let peer_id = peer.agent_id.expect("peer agent created");

    // Native agents must be rejected immediately when selecting an external agent model.
    let native_with_agy = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "native-reject-agy".into(),
                mode: StorageMode::Memory,
                config: AgentConfig {
                    source: AgentSource::Native,
                    session_defaults: SessionDefaults {
                        model: "agy/gemini-4-hydrogen".parse().unwrap(),
                        ..SessionDefaults::default()
                    },
                    ..AgentConfig::default()
                },
                default_session: None,
                initial_message: None,
            },
        )
        .await;
    assert_eq!(
        native_with_agy.unwrap_err().kind(),
        Some(FaultKind::SessionConfigInvalid)
    );

    // Create the AGY external agent with a Persistent session so `SessionJournal`
    // validation runs on every wave, tool result, and mid-turn steering handoff.
    let mut config = agy_agent_config(
        &workspace,
        &mock_bin,
        &profile_dir,
        "agy/gemini-4-hydrogen",
        &log_path,
    );
    config.session_defaults.tools.push(patch);
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "agy-agent".into(),
                mode: StorageMode::Persistent,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };

    let mut sub = host
        .events_subscribe(
            &caller,
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    agent_id: target.agent_id.clone(),
                    session_id: target.session_id.clone(),
                },
                categories: [
                    EventCategory::State,
                    EventCategory::Output,
                    EventCategory::Completion,
                ]
                .into_iter()
                .collect(),
            },
        )
        .unwrap();

    // Turn 1: Streaming thought + MCP `read` + MCP `agent(list)` + usage attribution
    let msg1 = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "READ_AND_LIST".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(msg1, target.clone()))
        .unwrap();
    let turns1 = settled(&host, &caller, &target, 1).await;
    assert_eq!(
        turns1[0].outcome,
        Some(TurnOutcome::Completed),
        "turn 1 failed: {:?}",
        turns1[0].fault
    );

    // Drain observation events and verify streaming thought, text, single ToolStarted/ToolFinished
    let mut saw_reasoning_delta = false;
    let mut saw_text_delta = false;
    let mut started_tools = Vec::new();
    let mut finished_tools = Vec::new();
    while let Ok(Ok(Some(env))) = tokio::time::timeout(Duration::from_millis(50), sub.recv()).await
    {
        if let ObservationNotification::Event(envelope) = env
            && let ObservationEvent::Activity(act) = envelope.event
        {
            match act {
                ActivityEvent::ModelOutput { data, .. } => {
                    if data.channel == "reasoning" && !data.text.is_empty() {
                        saw_reasoning_delta = true;
                    }
                    if data.channel == "text" && !data.text.is_empty() {
                        saw_text_delta = true;
                    }
                }
                ActivityEvent::ToolStarted { source, data } => {
                    started_tools.push((source.tool_call_id.as_str().to_owned(), data.name));
                }
                ActivityEvent::ToolFinished { source, data } => {
                    finished_tools
                        .push((source.tool_call_id.as_str().to_owned(), data.result.outcome));
                }
                _ => {}
            }
        }
    }
    assert!(saw_reasoning_delta, "must stream reasoning delta");
    assert!(saw_text_delta, "must stream text delta");
    assert_eq!(
        started_tools,
        vec![
            ("hc_0".into(), "read".into()),
            ("hc_1".into(), "agent".into()),
        ],
        "MCP tools must be unwrapped onto single native tool cards"
    );
    assert_eq!(finished_tools.len(), 2);
    for ((started, _), (finished, outcome)) in started_tools.iter().zip(&finished_tools) {
        assert_eq!(started, finished);
        assert_eq!(
            *outcome,
            minicore_host_runtime::tools::ToolResultOutcome::Success
        );
    }

    // Verify prompt isolation, bridge plugin args, unauthorized MCP rejection, and agent tool context
    let events = read_log_events(&log_path);
    let init_ev = events.iter().find(|e| e["event"] == "initialize").unwrap();
    let argv: Vec<String> = serde_json::from_value(init_ev["argv"].clone()).unwrap();
    assert!(argv.contains(&"--include-default-customizations=false".to_owned()));
    assert!(argv.windows(2).any(|w| w == ["--agent", "minicore-bridge"]));

    let new_ev = events.iter().find(|e| e["event"] == "session/new").unwrap();
    let prompt_append = new_ev["systemPromptAppend"].as_str().unwrap();
    assert!(prompt_append.contains("<host_instructions>\nHOST_CORE_POLICY\n</host_instructions>"));
    assert!(prompt_append.contains("<role_instructions>\nROLE_ONLY_POLICY\n</role_instructions>"));
    assert!(
        prompt_append
            .contains("<agent_instructions>\nAGENT_SPECIFIC_POLICY\n</agent_instructions>")
    );
    assert!(
        prompt_append.contains("<session_context>")
            && prompt_append.contains("available_agents")
            && prompt_append.contains(peer_id.as_str()),
        "systemPrompt.append must carry live <session_context> with available_agents, got: {prompt_append}"
    );
    assert!(!prompt_append.contains("<workspace_context>"));
    assert!(!prompt_append.contains("Workspace directory"));
    assert!(!prompt_append.contains("AGENTS_MD_MUST_NOT_INJECT"));
    assert!(!prompt_append.contains("SUBAGENT_SHOULD_NOT_APPEAR"));

    let unauth_ev = events
        .iter()
        .find(|e| e["event"] == "mcp_unauth_status")
        .unwrap();
    assert_eq!(unauth_ev["status"], 401);

    let listed_ev = events
        .iter()
        .find(|e| e["event"] == "mcp_tools_listed")
        .unwrap();
    assert_eq!(listed_ev["init_ok"], true);
    assert!(
        listed_ev["names"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == "apply_patch")
    );
    let always_load_flags = listed_ev["always_load_flags"].as_array().unwrap();
    assert!(!always_load_flags.is_empty());
    assert!(
        always_load_flags.iter().all(|flag| flag == true),
        "all MiniCore MCP tools must advertise antigravity/alwaysLoad=true, got: {always_load_flags:?}"
    );
    let agent_desc = listed_ev["agent_desc"].as_str().unwrap();
    assert!(
        !agent_desc.contains("<session_context>") && !agent_desc.contains(peer_id.as_str()),
        "when systemPrompt.append is supported, MCP agent description must not duplicate runtime session context"
    );
    let agent_schema = &listed_ev["agent_schema"];
    assert_eq!(agent_schema["type"], "object");
    assert!(agent_schema.get("oneOf").is_none());
    assert_eq!(agent_schema["additionalProperties"], false);
    assert!(agent_schema["properties"]["action"]["enum"].is_array());
    assert_eq!(agent_schema["properties"]["target"]["type"], "string");
    let agent_schema_len = serde_json::to_string(agent_schema).unwrap().len();
    assert!(
        agent_schema_len < 8_192,
        "flattened MCP agent inputSchema should stay compact (<8 KB), got {agent_schema_len} bytes"
    );

    // Verify history + normalized token usage + `agy · agy-profile-test` attribution
    let history = host
        .history_read(&caller, &target, &read_all_history())
        .await
        .unwrap();
    let final_text = assistant_texts(&history.data.items);
    assert!(final_text.contains("hello from minicore workspace"));
    assert!(
        final_text.contains(target.agent_id.as_str())
            && final_text.contains("\"available_agents\"")
            && final_text.contains("\"available_models\""),
        "expected MCP agent(inspect, team) output with available_agents & available_models in final reply, got: {final_text}"
    );

    let final_usage = history
        .data
        .items
        .iter()
        .rev()
        .find_map(|item| match &item.item {
            HistoryItemData::Assistant { response } => Some(&response.usage),
            _ => None,
        })
        .expect("final assistant response should record ACP usage");
    assert_eq!(final_usage.input_tokens(), Some(200));
    assert_eq!(final_usage.output_tokens(), Some(60)); // 90 - 30 thoughtTokens (no double counting!)
    assert_eq!(final_usage.reasoning_tokens(), Some(30));
    assert_eq!(final_usage.cache_read_tokens(), Some(40));

    let usage = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    // Two projected tool waves, but only one metered ACP turn.
    assert_eq!(usage.requests_total, 1);
    assert_eq!(usage.rates.peak_rpm, Some(1));
    assert_eq!(usage.tokens.total, Some(330));
    assert_eq!(usage.tokens.total_coverage, None);
    assert_eq!(usage.messages.tool, 2);
    let model_row = &usage.by_model[0];
    assert_eq!(model_row.input, 200);
    assert_eq!(model_row.output, 60);
    assert_eq!(model_row.reasoning, 30);
    assert_eq!(model_row.cache_read, 40);
    assert!(
        usage
            .by_key
            .iter()
            .any(|k| k.key_profile == "agy · agy-profile-test"),
        "usage must attribute to AGY profile, got {:?}",
        usage.by_key
    );

    // Turn 2: Builtin tool permission denial (`builtin_tools: deny`)
    let msg2 = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "TEST_BUILTIN_DENY".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(msg2, target.clone()))
        .unwrap();
    let turns2 = settled(&host, &caller, &target, 2).await;
    assert_eq!(turns2[1].outcome, Some(TurnOutcome::Completed));
    // A genuine terminal response without usage still counts as a request.
    let usage = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(usage.requests_total, 2);
    assert_eq!(
        usage.tokens.total_coverage,
        Some(UsageTotalCoverage::Partial)
    );
    let events2 = read_log_events(&log_path);
    let perm_ev = events2
        .iter()
        .find(|e| e["event"] == "builtin_permission_response")
        .unwrap();
    assert_eq!(
        perm_ev["response"]["result"]["outcome"]["optionId"],
        "reject_once"
    );

    // Turn 3: Mid-turn steering (`MessageMode::Steer`)
    let msg3 = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "WAIT_FOR_STEER".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(msg3, target.clone()))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let ready = fs::read_to_string(&log_path).ok().is_some_and(|text| {
                text.lines().any(|line| {
                    serde_json::from_str::<Value>(line)
                        .ok()
                        .is_some_and(|e| e["event"] == "waiting_for_steer")
                })
            });
            if ready {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("mock agy must enter waiting_for_steer before steer message is sent");
    let steer_msg = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "CHANGE_DIRECTION_NOW".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(steer_msg, target.clone()))
        .unwrap();
    let turns3 = settled(&host, &caller, &target, 3).await;
    assert_eq!(turns3[2].outcome, Some(TurnOutcome::Completed));
    let hist3 = host
        .history_read(&caller, &target, &read_all_history())
        .await
        .unwrap();
    let all_assistant = assistant_texts(&hist3.data.items);
    assert!(all_assistant.contains("Steered reply: CHANGE_DIRECTION_NOW"));

    // Warm turns 1..3 with unchanged agents must reuse the live ACP worker (zero session/resume).
    let events_before_add = read_log_events(&log_path);
    assert_eq!(
        events_before_add
            .iter()
            .filter(|e| e["event"] == "session/resume")
            .count(),
        0,
        "unchanged turns must reuse the warm ACP session without respawning"
    );

    // Turn 4: Adding a new Host agent keeps the warm AGY session pinned to its
    // existing prompt prefix (zero `session/resume`, preserving Prefix KV Cache).
    let late_peer = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "late-peer-worker".into(),
                mode: StorageMode::Memory,
                config: agy_agent_config(
                    &workspace,
                    &mock_bin,
                    &profile_dir,
                    "agy/gemini-4-hydrogen",
                    &log_path,
                ),
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let late_peer_id = late_peer.agent_id.expect("late peer created");
    let msg4 = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "HELLO_AFTER_AGENT_ADD".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(msg4, target.clone()))
        .unwrap();
    let turns4 = settled(&host, &caller, &target, 4).await;
    assert_eq!(turns4[3].outcome, Some(TurnOutcome::Completed));
    let events_after_add = read_log_events(&log_path);
    assert_eq!(
        events_after_add
            .iter()
            .filter(|e| e["event"] == "session/resume")
            .count(),
        0,
        "warm AGY session must stay pinned across agent creation until compaction"
    );

    // Turn 5: Running `/compact` on the AGY session invalidates its pinned prefix
    // and triggers `session/resume` on the next Turn with refreshed `available_agents`.
    let compact_receipt = host
        .session_compact(
            &caller,
            CompactRequest {
                target: target.clone(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    assert!(!compact_receipt.result.state.finished());
    let activity = compaction::finished(&host, &caller, &target).await;
    assert!(matches!(
        activity.state,
        CompactionState::Finished {
            result: CompactionOutcome::ExternalCompacted { .. }
        }
    ));
    let msg5 = MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::Steer,
        text: "HELLO_AFTER_COMPACT_REFRESH".into(),
        in_reply_to: None,
    };
    host.send(&caller, SendMessage::new(msg5, target.clone()))
        .unwrap();
    let turns5 = settled(&host, &caller, &target, 5).await;
    assert_eq!(turns5[4].outcome, Some(TurnOutcome::Completed));
    let events_after_compact = read_log_events(&log_path);
    let resume_ev = events_after_compact
        .iter()
        .find(|e| e["event"] == "session/resume")
        .expect("compaction on AGY session must refresh systemPrompt.append via session/resume");
    assert_eq!(resume_ev["sessionId"], "acp-sess-1");
    let refreshed_append = resume_ev["systemPromptAppend"].as_str().unwrap();
    assert!(
        !prompt_append.contains(late_peer_id.as_str())
            && refreshed_append.contains(late_peer_id.as_str()),
        "refreshed systemPrompt.append must include newly created agent {late_peer_id}, got: {refreshed_append}"
    );

    let rows = storage::turn(&host, &caller, &target, "PATCH_WORKSPACE", 6).await;
    assert!(matches!(
        &rows.last().unwrap().item,
        HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Completed
    ));
    assert_eq!(
        fs::read_to_string(workspace.join("created.txt")).unwrap(),
        "from AGY\n"
    );

    // On-demand `usage.quota` RPC
    let quota = host
        .usage_quota(
            &caller,
            UsageQuotaRequest {
                force: true,
                profile: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(quota.profiles.len(), 1);
    let profile_row = &quota.profiles[0];
    assert_eq!(profile_row.profile, "agy-profile-test");
    assert_eq!(profile_row.status, QuotaStatus::Ok);
    assert_eq!(profile_row.groups.len(), 1);
    assert_eq!(profile_row.groups[0].buckets.len(), 2);
    assert!((profile_row.groups[0].buckets[0].remaining_pct - 75.0).abs() < 0.01);
    assert_eq!(
        profile_row.groups[0].buckets[0].resets_at.as_deref(),
        Some("2026-12-08T18:00:00Z")
    );
    // Sentinel epoch timestamp must normalize to None
    assert_eq!(profile_row.groups[0].buckets[1].resets_at, None);

    // Strict model enforcement (zero fallback!): nonexistent AGY model must fail explicitly
    let bad_agent = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "agy-bad-model".into(),
                mode: StorageMode::Memory,
                config: agy_agent_config(
                    &workspace,
                    &mock_bin,
                    &profile_dir,
                    "agy/missing-model",
                    &log_path,
                ),
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let bad_target = SessionRef {
        agent_id: bad_agent.agent_id.unwrap(),
        session_id: bad_agent.session_id.unwrap(),
    };
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "Should fail strictly".into(),
                in_reply_to: None,
            },
            bad_target.clone(),
        ),
    )
    .unwrap();
    let bad_turns = settled(&host, &caller, &bad_target, 1).await;
    assert_eq!(bad_turns[0].outcome, Some(TurnOutcome::Failed));
    let fault_msg = bad_turns[0]
        .fault
        .as_ref()
        .map(|f| f.message())
        .unwrap_or("");
    assert!(
        fault_msg.contains("nonexistent-model-xyz"),
        "expected strict model refusal without fallback, got: {fault_msg:?}"
    );
}

#[tokio::test]
#[ignore = "requires local authenticated standard agy profile (HOME=/Users/zzq)"]
async fn live_standard_agy_gemini_4_hydrogen_e2e() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    let token = "MINICORE_AGY_LIVE_TOKEN_948271";
    fs::write(workspace.join("secret_probe.txt"), format!("{token}\n")).unwrap();

    let host_config = HostConfig {
        name: "live-agy-e2e".into(),
        workspace_roots: vec![workspace.display().to_string()],
        prompts: HostPrompts {
            host: "You are an assistant running inside MiniCore. Use the provided minicore MCP tools when asked.".into(),
            ..HostPrompts::default()
        },
        providers: BTreeMap::from([(
            "agy".into(),
            ProviderSettings {
                api: ProviderApi::External("agy".parse().unwrap()),
                baseurl: String::new(),
                api_key_env: String::new(),
                request_timeout_ms: Some(120_000),
                network: None,
                headers: Vec::new(),
                stream: None,
            },
        )]),
        models: vec![
            ModelSettings {
                model: "agy/gemini-4-hydrogen".parse().unwrap(),
                provider: "agy".into(),
                provider_model: "gemini-4-hydrogen".into(),
                stream: None,
                context_window: 1_000_000,
                supported_reasoning: vec![
                    ReasoningPreference::Auto,
                    ReasoningPreference::Low,
                    ReasoningPreference::Medium,
                    ReasoningPreference::High,
                ],
                default_reasoning: Some(ReasoningPreference::Low),
                supports_tools: true,
                web_search: None,
            },
            ModelSettings {
                model: "agy/nonexistent-live-model".parse().unwrap(),
                provider: "agy".into(),
                provider_model: "nonexistent-live-model-999".into(),
                stream: None,
                context_window: 1_000_000,
                supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::Low],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            },
        ],
        tools: vec![
            ToolBinding {
                name: "read".into(),
            },
            ToolBinding {
                name: "bash".into(),
            },
            ToolBinding {
                name: "agent".into(),
            },
        ],
        ..HostConfig::default()
    };

    let builder = agy_builder().unwrap();
    let prepared = builder
        .prepare_with_credentials(host_config.clone(), empty_credentials())
        .await
        .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let conn = host.connect().unwrap();
    let caller = conn.caller();

    // Companion peer agent for live collaboration visibility
    host.create_agent_async(
        &caller,
        AgentCreate {
            operation_id: OperationId::new().unwrap(),
            name: "companion-peer".into(),
            mode: StorageMode::Memory,
            config: AgentConfig {
                source: AgentSource::External("agy".parse().unwrap()),
                session_defaults: SessionDefaults {
                    model: "agy/gemini-4-hydrogen".parse().unwrap(),
                    ..SessionDefaults::default()
                },
                ..AgentConfig::default()
            },
            default_session: None,
            initial_message: None,
        },
    )
    .await
    .unwrap();

    // Standard AGY profile (`profile_dir: None` => uses $HOME/.gemini)
    let agy_cfg = AgentConfig {
        source: AgentSource::External("agy".parse().unwrap()),
        external_agent: Some(Box::new(
            AgyConfig {
                profile_dir: None,
                include_default_customizations: false,
                builtin_tools: BuiltinToolsPolicy::Deny,
                ..AgyConfig::default()
            }
            .canonical()
            .unwrap(),
        )),
        role: Role {
            name: "agy".into(),
            instructions: String::new(),
            ..Role::default()
        },
        instructions: String::new(),
        session_defaults: SessionDefaults {
            model: "agy/gemini-4-hydrogen".parse().unwrap(),
            reasoning: ReasoningPreference::Low,
            tools: vec![
                ToolBinding {
                    name: "read".into(),
                },
                ToolBinding {
                    name: "bash".into(),
                },
                ToolBinding {
                    name: "agent".into(),
                },
            ],
            workspace: Some(WorkspaceRef {
                path: workspace.display().to_string(),
            }),
            execution: ExecutionSettings {
                approval: ApprovalMode::Auto,
                ..ExecutionSettings::default()
            },
            web_search: None,
        },
    };
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "live-agy".into(),
                mode: StorageMode::Memory,
                config: agy_cfg.clone(),
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };

    let mut sub = host
        .events_subscribe(
            &caller,
            SubscribeRequest {
                scope: SubscriptionScope::Session {
                    agent_id: target.agent_id.clone(),
                    session_id: target.session_id.clone(),
                },
                categories: [
                    EventCategory::State,
                    EventCategory::Output,
                    EventCategory::Completion,
                ]
                .into_iter()
                .collect(),
            },
        )
        .unwrap();

    // Turn 1: Read workspace file via MiniCore MCP `read` AND list agents via MCP `agent`
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "Use the minicore `read` tool to read `secret_probe.txt` and use the minicore `agent` tool with action `inspect` (no target) to inspect your current session. Reply concisely with BOTH the exact token from `secret_probe.txt` and your `session_id` returned by `agent(inspect)`.".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();

    // Wait up to 90s for live model turn
    let turns = tokio::time::timeout(
        Duration::from_secs(90),
        crate::support::settled_turn_infos(&host, &caller, &target, 1),
    )
    .await
    .expect("live AGY turn finished");
    assert_eq!(
        turns[0].outcome,
        Some(TurnOutcome::Completed),
        "live turn failed: {:?}",
        turns[0].fault
    );

    let mut tool_names = Vec::new();
    let mut text_chunks = 0usize;
    let mut reasoning_chunks = 0usize;
    while let Ok(Ok(Some(env))) = tokio::time::timeout(Duration::from_millis(50), sub.recv()).await
    {
        if let ObservationNotification::Event(envelope) = env
            && let ObservationEvent::Activity(act) = envelope.event
        {
            match act {
                ActivityEvent::ModelOutput { data, .. } => {
                    if data.channel == "text" {
                        text_chunks += 1;
                    } else if data.channel == "reasoning" {
                        reasoning_chunks += 1;
                    }
                }
                ActivityEvent::ToolStarted { data, .. } => tool_names.push(data.name),
                _ => {}
            }
        }
    }
    println!(
        "[LIVE E2E] Turn 1: text_chunks={text_chunks}, reasoning_chunks={reasoning_chunks}, tools={tool_names:?}"
    );
    assert!(text_chunks > 0, "expected streamed text deltas");
    assert!(
        tool_names.iter().any(|n| n == "read"),
        "expected MiniCore MCP `read` tool call, saw: {tool_names:?}"
    );
    assert!(
        tool_names.iter().any(|n| n == "agent"),
        "expected MiniCore MCP `agent` tool call, saw: {tool_names:?}"
    );

    let hist = host
        .history_read(&caller, &target, &read_all_history())
        .await
        .unwrap();
    let reply = assistant_texts(&hist.data.items);
    println!("[LIVE E2E] Reply: {reply}");
    assert!(reply.contains(token), "reply missing file token: {reply}");
    assert!(
        reply.contains(target.session_id.as_str()),
        "reply missing session_id from agent(inspect): {reply}"
    );

    // Verify usage.query recorded real tokens under `agy · default`
    let usage = host
        .usage_query(&caller, UsageQueryRequest::default())
        .await
        .unwrap();
    println!(
        "[LIVE E2E] Usage: total={:?} in={:?} out={:?} reasoning={:?} cache_read={:?} keys={:?}",
        usage.tokens.total,
        usage.tokens.input,
        usage.tokens.output,
        usage.tokens.reasoning,
        usage.tokens.cache_read,
        usage.by_key
    );
    assert!(
        usage.tokens.total.unwrap_or(0) > 0,
        "expected non-zero live usage"
    );
    assert!(
        usage
            .by_key
            .iter()
            .any(|k| k.key_profile == "agy · default"),
        "expected `agy · default` attribution, got {:?}",
        usage.by_key
    );

    // Verify usage.quota on standard AGY profile
    let quota = host
        .usage_quota(
            &caller,
            UsageQuotaRequest {
                force: true,
                profile: None,
            },
        )
        .await
        .unwrap();
    println!("[LIVE E2E] Quota: {quota:?}");
    assert_eq!(quota.profiles.len(), 1);
    assert_eq!(quota.profiles[0].profile, "default");
    assert_eq!(quota.profiles[0].status, QuotaStatus::Ok);
    assert!(!quota.profiles[0].groups.is_empty());

    // Turn 2: Follow-up on same ACP session (memory continuity)
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "Without calling any tool, repeat the exact token from secret_probe.txt you read in our previous turn.".into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    let turns2 = tokio::time::timeout(
        Duration::from_secs(60),
        crate::support::settled_turn_infos(&host, &caller, &target, 2),
    )
    .await
    .expect("live AGY turn 2 finished");
    assert_eq!(turns2[1].outcome, Some(TurnOutcome::Completed));
    let hist2 = host
        .history_read(&caller, &target, &read_all_history())
        .await
        .unwrap();
    let reply2 = assistant_texts(&hist2.data.items);
    assert!(
        reply2.matches(token).count() >= 2,
        "turn 2 did not recall token"
    );

    // Strict model check against real AGY: nonexistent model fails cleanly without fallback
    let mut bad_cfg = agy_cfg;
    bad_cfg.session_defaults.model = "agy/nonexistent-live-model".parse().unwrap();
    let bad = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "live-agy-bad".into(),
                mode: StorageMode::Memory,
                config: bad_cfg,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let bad_target = SessionRef {
        agent_id: bad.agent_id.unwrap(),
        session_id: bad.session_id.unwrap(),
    };
    host.send(
        &caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::Steer,
                text: "Hello".into(),
                in_reply_to: None,
            },
            bad_target.clone(),
        ),
    )
    .unwrap();
    let bad_turns = tokio::time::timeout(
        Duration::from_secs(60),
        crate::support::settled_turn_infos(&host, &caller, &bad_target, 1),
    )
    .await
    .expect("bad model turn finished");
    println!("[LIVE E2E] Bad model fault: {:?}", bad_turns[0].fault);
    assert_eq!(bad_turns[0].outcome, Some(TurnOutcome::Failed));
}
