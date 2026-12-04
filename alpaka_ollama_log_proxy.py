#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
title: Alpaka Ollama Log Proxy
author: Wolfgang Weber (WolfgangW77 on github)
version: 5.4
license: MIT
description: Ollama proxy with its own request queue: listens on 127.0.0.1:11435 and hands tracked requests (chat/generate) to Ollama (127.0.0.1:11436) ONE AT A TIME — the order is decided by this proxy. Since v5.3 it also arbitrates the GPU between Ollama and ComfyUI via a slot mechanism (acquire/heartbeat/release with lease) and offers admin clean-up endpoints (kill-tasks, unload). Exposes queue, phases and finish reasons via GET /proxy/status and logs every exchange.

Written with AI assistance (Claude by Anthropic); reviewed and maintained by the author.

CHANGELOG
---------
v1    Pure logging proxy: 1:1 pass-through, one log file per exchange
      under proxy-logs\\.
v2    Per-model state tracking (active/loading) + GET /proxy/status +
      LOG_REQUESTS switch.
v2.1  (dropped) Binding to 0.0.0.0 for host.docker.internal; not
      needed, since Docker Desktop traffic arrives as loopback.
v3    Phase detection in the NDJSON stream (thinking/responding); /v1
      paths have no detection and count as "responding" from the first
      byte.
v3.1  Event ring buffer (state transitions with timestamps, exposed in
      the status as "events") + truncation detection: done_reason !=
      "stop" or stream end without done -> console warning, NOTE block
      in the log file, "last_truncated" in the status; a client abort
      does not count as truncation.
v4    Own queue: tracked POSTs are enqueued and a dispatcher hands out
      exactly one request at a time. Strategy: affinity to the model
      served last (arrival order), fairness cap of FAIRNESS_MAX_STREAK
      identical models in a row or FAIRNESS_MAX_WAIT s of waiting ->
      sticky "guaranteed" flag. The smuggled tag x_owui_tag (top level)
      is removed and attached to the queue entry. Socket peek before
      dispatch: clients that already left are skipped. The status
      exposes "queue" with exact positions (predicted by strategy).
      Cosmetics: TRUNCATED before request end, first phase always
      recorded.
v4.1  PhaseSniffer.finish(): evaluate the remaining buffer at stream
      end — non-streaming responses are ONE JSON object without a
      trailing newline and were wrongly reported as "stream without
      done".
v4.2  Smuggled tag also accepted (and removed) inside "options" — more
      robust against Open WebUI's body preparation.
v4.3  Continuation priority: if messages[] ends with role "tool", the
      request is the follow-up round of a running tool call and gets
      absolute priority (before affinity and guarantees) — a job with
      tool rounds is no longer dethroned mid-flight. Queue entries
      carry "continuation" in the status; enqueueing is logged with
      "(continuation)".
v4.4  /api/ps cache: a background thread refreshes the list of loaded
      models every PS_CACHE_INTERVAL seconds; the status endpoint reads
      ONLY the cache and never queries the upstream synchronously —
      constant response time regardless of what Ollama is chewing on,
      and far fewer /api/ps calls (previously one per ticker poll of
      every active chat). Only the dispatch moment still queries fresh
      (loading detection depends on it; a stale value could miss a
      model switch) and updates the cache while doing so. Trigger: the
      status line froze during a loading phase; measurements showed
      the endpoint consistently fast from the host (the ~2 s measured
      at first were a localhost/IPv6 resolution artifact of
      PowerShell), but the decoupling is the cleaner architecture
      regardless.
v4.5  Status exposes "inflight": qid, model, tag and dispatch time of
      the entry currently being served (or null). The smuggled tag was
      only visible in the queue and got lost externally at dispatch;
      the status filter (from v0.8.0) can now tell unambiguously
      whether its own request is waiting, running or gone
      (abort/finish) and end its ticker by itself. No other behaviour
      changed.
v4.6  Finish reason per call: the status exposes "recent_finished"
      (ring buffer of the last RECENT_FINISHED_SIZE calls, newest
      first) with qid, tag, model, reason and time. reason is "done",
      "tool_calls" (the response contained message.tool_calls — Open
      WebUI runs the tool and issues a follow-up round), "aborted"
      (client abort during processing OR before dispatch) or "error"
      (upstream unreachable, HTTP status >= 400, queue timeout);
      "truncated" is a separate flag. Trigger: after the first call of
      a tool run the status filter only saw "tag gone" and could not
      distinguish abort, tool pause and end. Event list: dispatch and
      request end now carry the # number, request end also the reason
      in plain words; a client abort during processing therefore shows
      up there too, not only as a NOTE in the log file. /v1 paths: no
      sniffer, hence never "tool_calls" (only done/aborted/error).
v4.7  Two things. (1) Service log: on start-up Alpaka writes version,
      ports and log directory to alpaka.log next to the script, on
      shutdown the reason (Ctrl+C, start-up failure such as a busy
      port, unexpected error). Append-only, one line per event.
      (2) Task marker: the status filter (from v0.11.0) marks Open
      WebUI helper tasks (title, tag, follow-up generation ...) with
      "x_owui_task": <task type> — doubled like the tag (top level +
      options). The proxy removes the marker before forwarding, carries
      it as "task" in the queue and inflight entries of the status and
      names it in the event list ("enqueued (task: title_generation)").
      This lets the filter say "up next — OWUI is still generating the
      chat title" instead of "another request is still running". No
      reordering: tasks remain equal citizens in the queue (deliberate
      decision).
v4.8  Task heuristic in the proxy: Open WebUI does not run the inlet
      filters for helper tasks (finding: title request in the event
      list without tag and without marker), so the marker from v4.7
      never arrives. The proxy now recognises tasks itself from the
      prompt: if the first user message (or "prompt" for /api/generate)
      starts with "### Task:", the task sentence after it is classified
      (title_generation, tags_generation, follow_up_generation,
      query_generation, emoji_generation, autocomplete_generation,
      image_prompt_generation, otherwise "task"). The x_owui_task
      marker stays supported and takes precedence. Effect strictly
      limited to the "task" label in status and event list — never on
      forwarding, order or content; Continue.dev & co. are unaffected
      (their prompts do not start with "### Task:"). Rewriting OWUI's
      task templates loses the fine classification; "### Task:" as the
      generic detection remains.
v4.9  Upstream port 11436: Ollama now listens locally only, on
      127.0.0.1:11436 (OLLAMA_HOST; the app switch "Expose Ollama to
      the network" turned off — the switch had been overriding the
      variable). The old port 11434 is dead; any client still pointing
      at Ollama directly fails immediately. All traffic goes through
      the proxy (11435). No code change apart from the constant.
v5.0  Published as "Alpaka Ollama Log Proxy": file renamed, all
      comments, changelog entries, event texts, console and log output
      translated to English, AI-assistance notice added. No functional
      change.
v5.1  Two scheduling refinements, found in a real two-chat run.
      (1) Stale-entry purge: the dispatcher's wait loop (every 5 s)
      peeks at the sockets of WAITING entries and drops entries whose
      client is already gone — event "skipped (client left while
      waiting)", reason "aborted". Previously an aborted-while-waiting
      request kept its queue position (wrong position display) and
      still fed the affinity/fairness decisions until dispatch.
      (2) Task-proof promotions: helper tasks (task label set) no
      longer receive the wait-time guarantee and are no longer picked
      by the fairness cap as "the other model" (the cap takes the
      oldest non-task entry of another model; if only tasks remain it
      does not kick in). Their base order is untouched — they just
      never force a model switch against affinity any more. Observed
      trigger: a four-word title generation for model B was promoted
      by the cap and caused two model reloads around a model-A
      request. The order prediction simulates both changes.
v5.2  New state "dispatched": between dispatch and the first streamed
      byte a tracked request previously reported "responding" (unless
      loading), which the status filter could not tell apart from
      actual generation. track_start now sets "dispatched" (or
      "loading"), and the first chunk/parsed line switches to the real
      phase as before. The filter (v0.13.1+) shows "Anfrage
      zugestellt, warte auf das erste Token ..." for it; older filters
      treat the unknown state like "responding" — nothing breaks.
      Event list: the first phase transition is now always visible
      (dispatched -> thinking/responding).
v5.3  GPU slot mechanism (shared queue with the ComfyUI pipe) plus
      admin clean-up, per the slot specification. (1) Slots: POST
      /proxy/acquire is a blocking long-poll that queues as the
      pseudo-model "comfyui" (label and tag carried along; normal
      affinity/fairness/guarantee rules, no task special-casing) and
      answers with a slot_id once the GPU is free. A granted slot
      occupies the inflight position until POST /proxy/release or
      lease expiry (LEASE_TTL seconds without POST /proxy/heartbeat;
      watchdog thread). If COMFY_URL is configured, an expired lease
      also fires POST /interrupt at ComfyUI so an orphaned image job
      cannot run against the resuming queue. Tracked Ollama requests
      carrying the smuggled marker x_owui_slot with the valid slot_id
      (the pipe's translation step) bypass the queue and are forwarded
      immediately; the marker is removed like tag/task, a stale marker
      is ignored and the request queues normally. (2) Queue timeout
      gone: QUEUE_MAX_WAIT and the 503 removed without replacement —
      waiting is unbounded, liveness of waiters is the open connection
      (socket peek since v5.1); compute caps live client-side.
      (3) Admin endpoints: POST /proxy/kill-tasks closes the upstream
      connections of running tracked requests (finish reason "killed";
      stream:false requests may only notice once they finish computing
      — documented limitation), POST /proxy/unload sends keep_alive 0
      to all loaded models or to one picked by name fragment
      (unknown/ambiguous -> error). Status: queue and inflight entries
      carry kind "image" and the label for slots; recent_finished
      knows the new reasons "killed" and "lease_expired".

Stop with Ctrl+C. Python standard library only.
_forward() remains the hook for further extensions.
"""

import http.client
import json
import socket
import threading
import time
import uuid
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

LISTEN_HOST, LISTEN_PORT = "127.0.0.1", 11435
UPSTREAM_HOST, UPSTREAM_PORT = "127.0.0.1", 11436  # v4.9: Ollama local only, port 11436
PROXY_VERSION = "5.4"
LOG_DIR = Path(__file__).resolve().parent / "proxy-logs"
SERVICE_LOG = Path(__file__).resolve().parent / "alpaka.log"   # v4.7

LOG_REQUESTS = True
NATIVE_PATHS = ("/api/chat", "/api/generate")
OPENAI_PATHS = ("/v1/chat/completions", "/v1/completions")
TRACKED_PATHS = NATIVE_PATHS + OPENAI_PATHS
EVENT_BUFFER_SIZE = 80
RECENT_FINISHED_SIZE = 20       # v4.6: ring buffer of finish reasons

TAG_FIELD = "x_owui_tag"        # smuggled tag from the status filter
TASK_FIELD = "x_owui_task"      # v4.7: task marker from the status filter
TASK_PROMPT_PREFIX = "### Task:"  # v4.8: marker of OWUI task prompts
TASK_KEYWORDS = (               # v4.8: (keyword in task sentence, label)
    ("title", "title_generation"),
    ("tag", "tags_generation"),
    ("follow-up", "follow_up_generation"),
    ("follow up", "follow_up_generation"),
    ("search quer", "query_generation"),
    ("emoji", "emoji_generation"),
    ("autocomplet", "autocomplete_generation"),
    ("image", "image_prompt_generation"),
)
FAIRNESS_MAX_STREAK = 5         # identical models in a row, then switch
FAIRNESS_MAX_WAIT = 120         # seconds of waiting -> guaranteed
PS_CACHE_INTERVAL = 2.0         # seconds between /api/ps refreshes

# v5.3: GPU slot mechanism (shared queue with the ComfyUI pipe)
SLOT_MODEL = "comfyui"          # pseudo-model name of slot entries
SLOT_FIELD = "x_owui_slot"      # smuggled marker: request belongs to the slot holder
LEASE_TTL = 30                  # seconds without heartbeat -> slot expires
SLOT_WATCH_INTERVAL = 2.0       # watchdog cycle for lease expiry
COMFY_URL = ""                  # e.g. "http://127.0.0.1:8189"; if set, an expired
                                # lease also fires POST /interrupt at ComfyUI

# v5.4: clean handover — free the OTHER side's VRAM right before it is
# needed, never between jobs of the same kind. Main switch with a
# "custom" mode in which the two sub-switches below decide. These are
# only the FIRST-START defaults: the runtime state is switchable via
# GET/POST /proxy/handover (or the pipe's --handover flags) and
# persists in alpaka_settings.json next to the script.
CLEAN_HANDOVER = "off"          # "off" | "on" (both directions) | "custom"
CLEAN_HANDOVER_FREE_COMFY = True    # custom: ComfyUI /free before a chat
                                    # request that follows image work
                                    # (needs COMFY_URL)
CLEAN_HANDOVER_UNLOAD_OLLAMA = True # custom: unload Ollama models before
                                    # an image slot is granted

_counter_lock = threading.Lock()
_counter = 0

# Running requests: model name -> {"active", "state", "since"}
_state_lock = threading.Lock()
_models: dict = {}
_events: deque = deque(maxlen=EVENT_BUFFER_SIZE)
_last_truncated: dict = {}
_recent_finished: deque = deque(maxlen=RECENT_FINISHED_SIZE)  # v4.6

REASON_LABEL = {                # v4.6: plain-text labels for the event list
    "done": "done",
    "tool_calls": "tool call",
    "aborted": "client abort",
    "error": "error",
    "killed": "killed by admin",        # v5.3
    "lease_expired": "lease expired",   # v5.3
}

# Running upstream connections (v5.3: reachable by /proxy/kill-tasks)
_kill_lock = threading.Lock()
_running_upstreams: dict = {}   # qid -> {"conn", "model", "tag", "killed"}

# /api/ps cache (v4.4)
_ps_lock = threading.Lock()
_ps_cache = {"models": None, "updated": 0.0}

# Queue (everything under _q_cond)
_q_cond = threading.Condition()
_queue: list = []               # entries in arrival order
_inflight = None                # entry currently being served
_last_model = None              # model served last
_streak = 0                     # how many identical models in a row
_slot = None                    # v5.3: the granted GPU slot (or None)
_comfy_dirty = False            # v5.4: image work happened since last /free

# v5.4: runtime state of the clean handover (initialised from the
# constants, overridden by alpaka_settings.json, changed via
# POST /proxy/handover)
_handover_lock = threading.Lock()
_handover = {"mode": "off", "free_comfy": True, "unload_ollama": True}
SETTINGS_FILE = Path(__file__).resolve().with_name("alpaka_settings.json")


def next_id() -> int:
    global _counter
    with _counter_lock:
        _counter += 1
        return _counter


def log_event(model: str, text: str):
    stamp = datetime.now().strftime("%H:%M:%S")
    with _state_lock:
        _events.append(f"{stamp} [{model}] {text}")


def pretty(body: bytes) -> str:
    if not body:
        return "(empty)"
    try:
        return json.dumps(json.loads(body), indent=2, ensure_ascii=False)
    except Exception:
        return body.decode("utf-8", errors="replace")


def upstream_loaded_models():
    """Synchronous /api/ps query. Used directly only by the cache thread
    and at the dispatch moment — never by the status endpoint."""
    try:
        conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT, timeout=5)
        conn.request("GET", "/api/ps")
        resp = conn.getresponse()
        data = json.loads(resp.read())
        conn.close()
        names = set()
        for m in data.get("models", []):
            for key in ("name", "model"):
                if m.get(key):
                    names.add(m[key])
        return names
    except Exception:
        return None


def refresh_ps_cache():
    """Query fresh and update the cache; returns the result."""
    names = upstream_loaded_models()
    with _ps_lock:
        _ps_cache["models"] = names
        _ps_cache["updated"] = time.time()
    return names


def cached_loaded_models():
    with _ps_lock:
        return _ps_cache["models"]


def ps_cache_loop():
    """Background thread (v4.4): keeps the /api/ps cache fresh."""
    while True:
        refresh_ps_cache()
        time.sleep(PS_CACHE_INTERVAL)


def client_gone(sock) -> bool:
    """Non-destructive peek: has the client closed the connection?"""
    try:
        sock.setblocking(False)
        try:
            data = sock.recv(1, socket.MSG_PEEK)
            return data == b""
        except BlockingIOError:
            return False
        except OSError:
            return True
    finally:
        try:
            sock.setblocking(True)
        except OSError:
            pass


def record_finished(qid, tag, model: str, reason: str, truncated: bool = False):
    """v4.6: record the finish reason of a call for the status."""
    with _state_lock:
        _recent_finished.appendleft({
            "qid": qid, "tag": tag, "model": model, "reason": reason,
            "truncated": truncated, "at": time.time(),
            "time": datetime.now().strftime("%H:%M:%S"),
        })


def track_start(model: str, loading: bool, qid=None):
    with _state_lock:
        entry = _models.setdefault(
            model, {"active": 0, "state": "dispatched", "since": 0}
        )
        entry["active"] += 1
        active = entry["active"]
        if active == 1:
            entry["since"] = time.time()
            entry["state"] = "dispatched"   # v5.2: no token yet
        if loading:
            entry["state"] = "loading"
    log_event(model, f"#{qid} dispatched to Ollama (active now {active}"
                     f"{', loading' if loading else ''})")


def track_phase(model: str, phase: str, force: bool = False):
    changed = False
    with _state_lock:
        if model in _models and (_models[model]["state"] != phase or force):
            _models[model]["state"] = phase
            changed = True
    if changed:
        log_event(model, f"phase -> {phase}")


def track_truncated(model: str, reason: str):
    with _state_lock:
        _last_truncated.clear()
        _last_truncated.update(
            {"model": model, "reason": reason,
             "time": datetime.now().strftime("%H:%M:%S")}
        )
    log_event(model, f"TRUNCATED ({reason})")


def track_end(model: str, qid=None, reason: str = "done"):
    with _state_lock:
        entry = _models.get(model)
        if not entry:
            return
        entry["active"] = max(0, entry["active"] - 1)
        remaining = entry["active"]
        if remaining == 0:
            del _models[model]
    log_event(model, f"#{qid} request end ({REASON_LABEL.get(reason, reason)}, "
                     f"active now {remaining})")


# ---------------- Queue ----------------

def service_log(text: str):
    """v4.7: service log (start-ups/shutdowns), append-only."""
    try:
        with SERVICE_LOG.open("a", encoding="utf-8") as fh:
            fh.write(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {text}\n")
    except Exception:
        pass


def _first_user_text(body_obj: dict) -> str:
    """v4.8: text of the first user message (or "prompt")."""
    msgs = body_obj.get("messages")
    if isinstance(msgs, list):
        for m in msgs:
            if isinstance(m, dict) and m.get("role") == "user":
                c = m.get("content")
                if isinstance(c, list):  # multimodal: collect the text parts
                    c = " ".join(
                        str(p.get("text", "")) for p in c if isinstance(p, dict)
                    )
                return str(c or "")
        return ""
    prompt = body_obj.get("prompt")
    return str(prompt) if isinstance(prompt, str) else ""


def classify_task(body_obj: dict):
    """v4.8: recognise an OWUI helper task from the prompt. None = no task."""
    text = _first_user_text(body_obj).lstrip()
    if not text.startswith(TASK_PROMPT_PREFIX):
        return None
    head = text[len(TASK_PROMPT_PREFIX):]
    cut = head.find("###")            # up to the next heading
    sentence = (head[:cut] if cut >= 0 else head[:300]).lower()
    for word, label in TASK_KEYWORDS:
        if word in sentence:
            return label
    return "task"


def make_entry(qid, model, tag, connection, continuation=False, task=None,
               slot=False, label=None):
    return {
        "qid": qid, "model": model, "tag": tag, "task": task,
        "arrived": time.time(),
        "event": threading.Event(), "cancelled": False,
        "guaranteed": False, "continuation": continuation,
        "connection": connection,
        "slot": slot, "label": label,   # v5.3: GPU slot entries
    }


def _purge_gone_locked():
    """v5.1: drop waiting entries whose client already left (peek).
    Runs under _q_cond."""
    for e in list(_queue):
        if client_gone(e["connection"]):
            _queue.remove(e)
            e["cancelled"] = True
            e["event"].set()
            log_event(e["model"],
                      f"#{e['qid']} skipped (client left while waiting)")
            record_finished(e["qid"], e["tag"], e["model"], "aborted")


def _apply_wait_guarantees(now):
    """120 s rule: long waiters get the sticky flag (v5.1: helper
    tasks are exempt — they never force a model switch)."""
    for e in _queue:
        if e.get("task"):
            continue
        if not e["guaranteed"] and now - e["arrived"] >= FAIRNESS_MAX_WAIT:
            e["guaranteed"] = True
            log_event(e["model"],
                      f"#{e['qid']} waited {int(now - e['arrived'])} s "
                      f"-> guaranteed next slot")


def _select_locked():
    """Pick the next entry by strategy (under _q_cond).

    Ranking since v4.3: 1. continuations (tool follow-up rounds)
    absolutely, 2. guaranteed, 3. affinity with fairness cap,
    4. arrival."""
    if not _queue:
        return None
    now = time.time()
    _apply_wait_guarantees(now)

    cont = [e for e in _queue if e.get("continuation")]
    if cont:
        return min(cont, key=lambda e: e["arrived"])

    guaranteed = [e for e in _queue if e["guaranteed"]]
    if guaranteed:
        return min(guaranteed, key=lambda e: e["arrived"])

    same = [e for e in _queue if e["model"] == _last_model]
    other = [e for e in _queue if e["model"] != _last_model]
    # v5.1: the cap only ever promotes non-task entries
    other_nontask = [e for e in other if not e.get("task")]
    if same and other_nontask and _streak >= FAIRNESS_MAX_STREAK:
        chosen = min(other_nontask, key=lambda e: e["arrived"])
        chosen["guaranteed"] = True   # cap kicks in -> mark it
        log_event(chosen["model"],
                  f"#{chosen['qid']} fairness cap ({FAIRNESS_MAX_STREAK} "
                  f"identical in a row) -> guaranteed next slot")
        return chosen
    if same:
        return min(same, key=lambda e: e["arrived"])
    return min(_queue, key=lambda e: e["arrived"])


def _predict_order_locked():
    """Simulate the expected order for the status display
    (same ranking as _select_locked)."""
    sim_queue = [dict(e) for e in _queue]
    sim_last, sim_streak = _last_model, _streak
    order = []
    while sim_queue:
        cont = [e for e in sim_queue if e.get("continuation")]
        guaranteed = [e for e in sim_queue if e["guaranteed"]]
        if cont:
            pick = min(cont, key=lambda e: e["arrived"])
        elif guaranteed:
            pick = min(guaranteed, key=lambda e: e["arrived"])
        else:
            same = [e for e in sim_queue if e["model"] == sim_last]
            other = [e for e in sim_queue if e["model"] != sim_last]
            other_nontask = [e for e in other if not e.get("task")]
            if same and other_nontask and sim_streak >= FAIRNESS_MAX_STREAK:
                pick = min(other_nontask, key=lambda e: e["arrived"])
            elif same:
                pick = min(same, key=lambda e: e["arrived"])
            else:
                pick = min(sim_queue, key=lambda e: e["arrived"])
        sim_streak = sim_streak + 1 if pick["model"] == sim_last else 1
        sim_last = pick["model"]
        order.append(pick)
        sim_queue.remove(pick)
    return order


def dispatcher_loop():
    global _inflight, _last_model, _streak
    while True:
        with _q_cond:
            while _inflight is not None or not _queue:
                _q_cond.wait(timeout=5)
                if _queue:
                    _purge_gone_locked()   # v5.1: drop stale waiters
                if _inflight is None and _queue:
                    break
                if _queue:
                    _apply_wait_guarantees(time.time())
            entry = _select_locked()
            if entry is None:
                continue
            _queue.remove(entry)
            if client_gone(entry["connection"]):
                entry["cancelled"] = True
                entry["event"].set()
                log_event(entry["model"],
                          f"#{entry['qid']} skipped (client left "
                          f"before dispatch)")
                record_finished(entry["qid"], entry["tag"], entry["model"],
                                "aborted")
                continue
            _streak = _streak + 1 if entry["model"] == _last_model else 1
            _last_model = entry["model"]
            entry["dispatched"] = time.time()
            _inflight = entry
        entry["event"].set()


def release_inflight():
    global _inflight
    with _q_cond:
        _inflight = None
        _q_cond.notify_all()


# ---------------- GPU slot (v5.3) ----------------

def comfy_interrupt():
    """Best-effort POST /interrupt at ComfyUI after a lease expiry, so an
    orphaned image job does not compute against the resuming queue.
    Only active if COMFY_URL is configured."""
    if not COMFY_URL:
        return
    try:
        u = urlsplit(COMFY_URL)
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=5)
        conn.request("POST", "/interrupt", body=b"",
                     headers={"Content-Length": "0"})
        resp = conn.getresponse()
        resp.read()
        conn.close()
        log_event(SLOT_MODEL,
                  f"lease expiry -> POST /interrupt at ComfyUI "
                  f"(HTTP {resp.status})")
    except Exception as exc:
        log_event(SLOT_MODEL,
                  f"lease expiry -> ComfyUI interrupt failed ({exc})")


def load_handover_settings() -> bool:
    """v5.4: initialise the runtime handover state from the constants,
    then let alpaka_settings.json override them, so runtime changes
    survive restarts. Returns True if the file supplied the state."""
    mode = str(CLEAN_HANDOVER).strip().lower()
    if mode not in ("off", "on", "custom"):
        mode = "off"
    with _handover_lock:
        _handover["mode"] = mode
        _handover["free_comfy"] = bool(CLEAN_HANDOVER_FREE_COMFY)
        _handover["unload_ollama"] = bool(CLEAN_HANDOVER_UNLOAD_OLLAMA)
    try:
        if not SETTINGS_FILE.exists():
            return False
        data = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
        h = data.get("handover") or {}
        with _handover_lock:
            if str(h.get("mode", "")).strip().lower() in ("off", "on", "custom"):
                _handover["mode"] = str(h["mode"]).strip().lower()
            for key in ("free_comfy", "unload_ollama"):
                if isinstance(h.get(key), bool):
                    _handover[key] = h[key]
        return True
    except Exception as exc:
        print(f"WARNING: could not read {SETTINGS_FILE.name}: {exc}")
        return False


def save_handover_settings():
    """Persist the runtime state; returns an error string or None."""
    try:
        with _handover_lock:
            snap = dict(_handover)
        SETTINGS_FILE.write_text(
            json.dumps({"handover": snap}, indent=2) + "\n", encoding="utf-8"
        )
        return None
    except Exception as exc:
        return str(exc)


def handover_state() -> dict:
    """Current state plus the effective per-direction switches."""
    with _handover_lock:
        snap = dict(_handover)
    if snap["mode"] == "on":
        eff = {"free_comfy": True, "unload_ollama": True}
    elif snap["mode"] == "custom":
        eff = {"free_comfy": snap["free_comfy"],
               "unload_ollama": snap["unload_ollama"]}
    else:
        eff = {"free_comfy": False, "unload_ollama": False}
    snap["effective"] = eff
    if eff["free_comfy"] and not COMFY_URL:
        snap["note"] = ("free_comfy is on but COMFY_URL is empty -> "
                        "that direction stays inactive")
    return snap


def _handover_flags():
    """v5.4: effective (free_comfy_before_chat, unload_ollama_before_slot)."""
    eff = handover_state()["effective"]
    return eff["free_comfy"], eff["unload_ollama"]


def comfy_free_request() -> int:
    """v5.4: POST ComfyUI's native /free (unload models + clear caches).
    Returns the HTTP status; raises on transport errors."""
    u = urlsplit(COMFY_URL)
    conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=30)
    payload = json.dumps({"unload_models": True,
                          "free_memory": True}).encode("utf-8")
    conn.request("POST", "/free", body=payload,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    resp.read()
    conn.close()
    return resp.status


def clean_handover_before_chat(model):
    """v5.4: if image work happened since the last /free, hand the GPU to
    the chat side clean. One attempt per image session, success or not —
    a dead ComfyUI must not add latency to every following chat."""
    global _comfy_dirty
    free_comfy, _ = _handover_flags()
    if not free_comfy or not COMFY_URL:
        return
    with _q_cond:
        if not _comfy_dirty:
            return
        _comfy_dirty = False
    try:
        status = comfy_free_request()
        log_event(model, f"clean handover: ComfyUI /free before dispatch "
                         f"(HTTP {status})")
    except Exception as exc:
        log_event(model, f"clean handover: ComfyUI /free failed ({exc})")


def clean_handover_before_slot():
    """v5.4: unload all loaded Ollama models before an image slot is
    granted — the image job gets a clean card instead of a driver
    eviction. Nothing is inflight here (the dispatcher serialises), so
    the unload requests return quickly."""
    _, unload = _handover_flags()
    if not unload:
        return
    loaded = refresh_ps_cache()
    if not loaded:
        return
    for name in sorted(loaded):
        try:
            payload = json.dumps({"model": name,
                                  "keep_alive": 0}).encode("utf-8")
            conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT,
                                              timeout=60)
            conn.request("POST", "/api/generate", body=payload,
                         headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            resp.read()
            conn.close()
            log_event(name, "clean handover: unloaded before image slot"
                      if resp.status < 400 else
                      f"clean handover: unload failed (HTTP {resp.status})")
        except Exception as exc:
            log_event(name, f"clean handover: unload failed ({exc})")
    refresh_ps_cache()


def slot_watchdog_loop():
    """Background thread: expires the granted slot after LEASE_TTL seconds
    without a heartbeat and frees the inflight position."""
    global _slot, _inflight, _comfy_dirty
    while True:
        time.sleep(SLOT_WATCH_INTERVAL)
        with _q_cond:
            if _slot is None or \
                    time.time() - _slot["last_heartbeat"] <= LEASE_TTL:
                continue
            expired = _slot
            _slot = None
            _comfy_dirty = True          # v5.4: image work happened
            if _inflight is not None and _inflight.get("slot"):
                _inflight = None
            _q_cond.notify_all()
        log_event(SLOT_MODEL,
                  f"#{expired['qid']} slot {expired['slot_id']} lease "
                  f"expired ({LEASE_TTL} s without heartbeat) -> released")
        record_finished(expired["qid"], expired["tag"], SLOT_MODEL,
                        "lease_expired")
        comfy_interrupt()


# ---------------- Kill registry (v5.3) ----------------

def _register_upstream(qid, conn, model, tag):
    with _kill_lock:
        _running_upstreams[qid] = {"conn": conn, "resp": None,
                                   "model": model, "tag": tag,
                                   "killed": False}


def _attach_response(qid, resp):
    """After getresponse() http.client may detach conn.sock (responses
    without content length close the connection); the live socket then
    hangs off the response object. Keep it reachable for kill-tasks."""
    with _kill_lock:
        info = _running_upstreams.get(qid)
        if info is not None:
            info["resp"] = resp


def _unregister_upstream(qid):
    """Remove and return the registry entry (carries the killed flag)."""
    with _kill_lock:
        return _running_upstreams.pop(qid, None)


def _was_killed(qid) -> bool:
    with _kill_lock:
        info = _running_upstreams.get(qid)
        return bool(info and info["killed"])


def status_snapshot() -> dict:
    loaded = cached_loaded_models()   # v4.4: cache only, never synchronous
    with _state_lock:
        models = {
            name: {
                "active": e["active"],
                "state": e["state"],
                "busy_seconds": round(time.time() - e["since"], 1),
            }
            for name, e in _models.items()
        }
        events = list(_events)
        truncated = dict(_last_truncated) if _last_truncated else None
        recent_finished = [dict(f) for f in _recent_finished]
    with _q_cond:
        now = time.time()
        queue = [
            {
                "position": i + 1,
                "model": e["model"],
                "tag": e["tag"],
                "task": e.get("task"),
                "kind": "image" if e.get("slot") else None,   # v5.3
                "label": e.get("label"),                      # v5.3
                "waited_seconds": round(now - e["arrived"], 1),
                "guaranteed": e["guaranteed"],
                "continuation": e.get("continuation", False),
            }
            for i, e in enumerate(_predict_order_locked())
        ]
        inflight = None
        if _inflight is not None:
            inflight = {
                "qid": _inflight["qid"],
                "model": _inflight["model"],
                "tag": _inflight["tag"],
                "task": _inflight.get("task"),
                "kind": "image" if _inflight.get("slot") else None,  # v5.3
                "label": _inflight.get("label"),                     # v5.3
                "since_seconds": round(
                    now - _inflight.get("dispatched", _inflight["arrived"]), 1
                ),
            }
    return {
        "timestamp": time.time(),
        "models": models,
        "total_active": sum(m["active"] for m in models.values()),
        "loaded_models": sorted(loaded) if loaded is not None else None,
        "inflight": inflight,
        "queue": queue,
        "recent_finished": recent_finished,
        "last_truncated": truncated,
        "events": events,
    }


class PhaseSniffer:
    """Reads the forwarded NDJSON stream line by line: phases
    (thinking/responding) and completion (done/done_reason)."""

    def __init__(self, model: str):
        self.model = model
        self.buffer = b""
        self.last = None
        self.done_seen = False
        self.done_reason = None
        self.tool_calls_seen = False   # v4.6

    def feed(self, chunk: bytes):
        self.buffer += chunk
        while b"\n" in self.buffer:
            line, self.buffer = self.buffer.split(b"\n", 1)
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if obj.get("done") is True:
                self.done_seen = True
                self.done_reason = obj.get("done_reason")
                continue
            msg = obj.get("message") or {}
            if msg.get("tool_calls"):
                self.tool_calls_seen = True
            phase = None
            if msg.get("thinking") or obj.get("thinking"):
                phase = "thinking"
            elif (
                msg.get("content")
                or msg.get("tool_calls")
                or obj.get("response")
            ):
                phase = "responding"
            if phase and phase != self.last:
                force = self.last is None
                self.last = phase
                track_phase(self.model, phase, force=force)

    def finish(self):
        """Evaluate the remaining buffer at stream end (non-streaming
        responses arrive as ONE JSON object without a trailing newline)."""
        rest = self.buffer.strip()
        self.buffer = b""
        if not rest:
            return
        try:
            obj = json.loads(rest)
        except Exception:
            return
        if obj.get("done") is True:
            self.done_seen = True
            self.done_reason = obj.get("done_reason")
        if (obj.get("message") or {}).get("tool_calls"):
            self.tool_calls_seen = True


class OllamaProxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send_json(self, obj: dict, status: int = 200):
        payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)
        self.close_connection = True

    # ---------------- Slot endpoints (v5.3) ----------------

    def _handle_acquire(self, obj: dict):
        """Blocking long-poll: queues as pseudo-model SLOT_MODEL and
        answers with a slot_id once the GPU is free. The open connection
        is the waiter's liveness signal (socket peek)."""
        global _slot
        req_id = next_id()
        label = str(obj.get("label") or "").strip()[:80] or None
        tag = obj.get("tag")
        entry = make_entry(req_id, SLOT_MODEL, tag, self.connection,
                           slot=True, label=label)
        with _q_cond:
            _queue.append(entry)
            _q_cond.notify_all()
        log_event(SLOT_MODEL, f"#{req_id} slot requested"
                              f"{' (label ' + label + ')' if label else ''}"
                              f"{' (tag ' + str(tag) + ')' if tag else ''}")
        entry["event"].wait()      # unbounded (v5.3) — liveness via peek
        if entry["cancelled"]:
            return                 # client left while waiting; already logged
        clean_handover_before_slot()                     # v5.4
        slot_id = uuid.uuid4().hex[:12]
        now = time.time()
        with _q_cond:
            _slot = {"slot_id": slot_id, "qid": req_id, "tag": tag,
                     "label": label, "granted": now, "last_heartbeat": now}
        log_event(SLOT_MODEL, f"#{req_id} slot {slot_id} granted"
                              f"{' (label ' + label + ')' if label else ''}")
        try:
            self._send_json({"slot_id": slot_id, "lease_ttl": LEASE_TTL})
        except (BrokenPipeError, ConnectionError, OSError):
            # Holder vanished between grant and delivery -> roll back.
            with _q_cond:
                if _slot is not None and _slot["slot_id"] == slot_id:
                    _slot = None
                    release_needed = _inflight is entry
                else:
                    release_needed = False
            if release_needed:
                release_inflight()
            log_event(SLOT_MODEL, f"#{req_id} slot {slot_id} holder left "
                                  f"before delivery -> rolled back")
            record_finished(req_id, tag, SLOT_MODEL, "aborted")

    def _handle_heartbeat(self, obj: dict):
        sid = str(obj.get("slot_id") or "")
        with _q_cond:
            ok = _slot is not None and _slot["slot_id"] == sid
            if ok:
                _slot["last_heartbeat"] = time.time()
        if ok:
            self._send_json({"ok": True})
        else:
            self._send_json({"ok": False, "reason": "unknown"})

    def _handle_release(self, obj: dict):
        global _slot, _comfy_dirty
        sid = str(obj.get("slot_id") or "")
        released = None
        with _q_cond:
            if _slot is not None and _slot["slot_id"] == sid:
                released = _slot
                _slot = None
                _comfy_dirty = True      # v5.4: image work happened
                release_needed = (_inflight is not None
                                  and _inflight.get("slot"))
        if released is None:
            self._send_json({"ok": True, "note": "unknown"})
            return
        if release_needed:
            release_inflight()
        log_event(SLOT_MODEL,
                  f"#{released['qid']} slot {sid} released (held "
                  f"{round(time.time() - released['granted'], 1)} s)")
        record_finished(released["qid"], released["tag"], SLOT_MODEL, "done")
        self._send_json({"ok": True})

    def _handle_handover(self, obj: dict):
        """v5.4: read/adjust the clean-handover switches at runtime.
        Setting a sub-switch flips the mode to 'custom' automatically;
        changes are persisted in alpaka_settings.json."""
        mode = obj.get("mode")
        if mode is not None:
            mode = str(mode).strip().lower()
            if mode not in ("off", "on", "custom"):
                self._send_json({"ok": False,
                                 "error": "mode must be off, on or custom"},
                                400)
                return
        changes = []
        with _handover_lock:
            if mode is not None:
                _handover["mode"] = mode
                changes.append(f"mode={mode}")
            switched = False
            for key in ("free_comfy", "unload_ollama"):
                if key in obj:
                    _handover[key] = bool(obj[key])
                    changes.append(
                        f"{key}={'on' if _handover[key] else 'off'}")
                    switched = True
            if switched and mode is None and _handover["mode"] != "custom":
                _handover["mode"] = "custom"
                changes.append("mode=custom (auto)")
        state = handover_state()
        if changes:
            err = save_handover_settings()
            if err:
                state["save_error"] = err
            log_event("handover",
                      "clean handover set: " + ", ".join(changes))
        self._send_json(state)

    # ---------------- Admin endpoints (v5.3) ----------------

    def _handle_kill_tasks(self):
        """Close the upstream connections of all running tracked requests.
        Ollama cancels a streaming generation on disconnect; stream:false
        requests may only notice once they finish computing. A granted
        image slot is not touched."""
        targets = []
        with _kill_lock:
            for qid, info in _running_upstreams.items():
                info["killed"] = True
                targets.append((qid, info["model"], info["tag"],
                                info["conn"], info["resp"]))
        killed = []
        for qid, model, tag, conn, resp in targets:
            sock = None
            if resp is not None:
                sock = getattr(getattr(resp, "fp", None), "raw", None)
                sock = getattr(sock, "_sock", None)
            if sock is None:
                sock = conn.sock
            try:
                if sock is not None:
                    sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except Exception:
                pass
            log_event(model, f"#{qid} killed by admin "
                             f"(upstream connection closed)")
            killed.append({"qid": qid, "model": model, "tag": tag})
        self._send_json({"ok": True, "killed": killed})

    def _handle_unload(self, obj: dict):
        """keep_alive 0 for all loaded models, or for one picked by name
        fragment. Does NOT abort running work — the unload request queues
        behind it inside Ollama (clean-up order: kill-tasks first)."""
        frag = obj.get("model")
        loaded = refresh_ps_cache()
        if loaded is None:
            self._send_json({"ok": False,
                             "error": "Ollama unreachable (/api/ps failed)"},
                            502)
            return
        names = sorted(loaded)
        if frag:
            frag_l = str(frag).lower()
            matches = [n for n in names if frag_l in n.lower()]
            if not matches:
                self._send_json({"ok": False,
                                 "error": f"no loaded model matches "
                                          f"'{frag}'",
                                 "loaded": names}, 404)
                return
            if len(matches) > 1:
                self._send_json({"ok": False, "error": "ambiguous",
                                 "matches": matches}, 400)
                return
            targets = matches
        else:
            targets = names
        results = []
        for name in targets:
            try:
                payload = json.dumps({"model": name,
                                      "keep_alive": 0}).encode("utf-8")
                conn = http.client.HTTPConnection(UPSTREAM_HOST,
                                                  UPSTREAM_PORT, timeout=60)
                conn.request("POST", "/api/generate", body=payload,
                             headers={"Content-Type": "application/json"})
                resp = conn.getresponse()
                resp.read()
                conn.close()
                ok = resp.status < 400
                results.append({"model": name, "ok": ok,
                                "status": resp.status})
                log_event(name, "unloaded by admin (keep_alive 0)" if ok
                          else f"unload failed (HTTP {resp.status})")
            except Exception as exc:
                results.append({"model": name, "ok": False,
                                "error": str(exc)})
                log_event(name, f"unload failed ({exc})")
        refresh_ps_cache()
        self._send_json({
            "ok": all(r["ok"] for r in results) if results else True,
            "unloaded": [r["model"] for r in results if r["ok"]],
            "results": results,
            "note": None if targets else "no models loaded",
        })

    def _forward(self):
        if self.command == "GET" and self.path.rstrip("/") == "/proxy/status":
            self._send_json(status_snapshot())
            return
        if self.command == "GET" and self.path.rstrip("/") == "/proxy/handover":
            self._send_json(handover_state())               # v5.4
            return
        if self.command == "POST":                       # v5.3: slot + admin
            route = self.path.rstrip("/")
            if route in ("/proxy/acquire", "/proxy/heartbeat",
                         "/proxy/release", "/proxy/kill-tasks",
                         "/proxy/unload", "/proxy/handover"):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                try:
                    obj = json.loads(raw) if raw.strip() else {}
                except Exception:
                    obj = {}
                if not isinstance(obj, dict):
                    obj = {}
                if route == "/proxy/acquire":
                    self._handle_acquire(obj)
                elif route == "/proxy/heartbeat":
                    self._handle_heartbeat(obj)
                elif route == "/proxy/release":
                    self._handle_release(obj)
                elif route == "/proxy/kill-tasks":
                    self._handle_kill_tasks()
                elif route == "/proxy/handover":
                    self._handle_handover(obj)              # v5.4
                else:
                    self._handle_unload(obj)
                return

        req_id = next_id()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        path_clean = self.path.rstrip("/")
        model = None
        tag = None
        task = None
        slot_marker = None            # v5.3: pass-through for the slot holder
        bypass = False
        continuation = False
        tracked = self.command == "POST" and path_clean in TRACKED_PATHS
        if tracked:
            try:
                body_obj = json.loads(body)
                model = body_obj.get("model")
                msgs = body_obj.get("messages")
                if isinstance(msgs, list) and msgs:
                    continuation = (msgs[-1] or {}).get("role") == "tool"
                changed = False
                if TAG_FIELD in body_obj:
                    tag = body_obj.pop(TAG_FIELD)
                    changed = True
                if TASK_FIELD in body_obj:
                    task = body_obj.pop(TASK_FIELD)
                    changed = True
                if SLOT_FIELD in body_obj:                      # v5.3
                    slot_marker = body_obj.pop(SLOT_FIELD)
                    changed = True
                opts = body_obj.get("options")
                if isinstance(opts, dict) and TAG_FIELD in opts:
                    tag = tag or opts.pop(TAG_FIELD, None)
                    opts.pop(TAG_FIELD, None)
                    changed = True
                if isinstance(opts, dict) and TASK_FIELD in opts:
                    task = task or opts.pop(TASK_FIELD, None)
                    opts.pop(TASK_FIELD, None)
                    changed = True
                if isinstance(opts, dict) and SLOT_FIELD in opts:  # v5.3
                    slot_marker = slot_marker or opts.pop(SLOT_FIELD, None)
                    opts.pop(SLOT_FIELD, None)
                    changed = True
                task = str(task)[:40] if task else None
                if task is None:
                    task = classify_task(body_obj)   # v4.8: heuristic
                if changed:
                    body = json.dumps(body_obj).encode("utf-8")
            except Exception:
                model = None
        if not model:
            tracked = False
        if tracked and slot_marker is not None:
            # v5.3: a request of the current slot holder (translation step)
            # bypasses the queue; a stale marker queues normally.
            with _q_cond:
                bypass = (_slot is not None
                          and _slot["slot_id"] == str(slot_marker))
            if bypass:
                log_event(model, f"#{req_id} slot pass-through "
                                 f"(slot {slot_marker})")
            else:
                log_event(model, f"#{req_id} stale slot marker ignored "
                                 f"-> queued normally")

        # ---- Enqueue and wait for dispatch (bypass: slot holder) ----
        if tracked and not bypass:
            entry = make_entry(req_id, model, tag, self.connection,
                               continuation, task)
            with _q_cond:
                _queue.append(entry)
                _q_cond.notify_all()
            log_event(model, f"#{req_id} enqueued"
                             f"{' (continuation)' if continuation else ''}"
                             f"{' (tag ' + str(tag) + ')' if tag else ''}"
                             f"{' (task: ' + task + ')' if task else ''}")
            entry["event"].wait()   # v5.3: unbounded — liveness via peek
            if entry["cancelled"]:
                return  # client is gone; nothing left to do
            clean_handover_before_chat(model)            # v5.4

        sniffer = None
        loading = False
        if tracked:
            # Dispatch: query fresh (updates the cache as a side effect) —
            # loading detection depends on it, staleness would be risky.
            loaded = refresh_ps_cache()
            if loaded is not None:
                loading = model not in loaded
            track_start(model, loading, req_id)
            if path_clean in NATIVE_PATHS:
                sniffer = PhaseSniffer(model)

        log_file = None
        if LOG_REQUESTS:
            stamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
            safe_path = self.path.strip("/").replace("/", "_") or "root"
            log_file = LOG_DIR / f"{stamp}_{req_id:04d}_{self.command}_{safe_path}.log"

        fwd_headers = {
            k: v for k, v in self.headers.items()
            if k.lower() not in ("host", "connection", "accept-encoding", "content-length")
        }

        note = ""
        client_abort = False
        received = []
        resp = None
        trunc_reason = None
        reason = "done"          # v4.6: finish reason
        try:
            conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT, timeout=600)
            if tracked:
                _register_upstream(req_id, conn, model, tag)   # v5.3
            try:
                conn.request(self.command, self.path, body=body, headers=fwd_headers)
                resp = conn.getresponse()
                if tracked:
                    _attach_response(req_id, resp)             # v5.3
            except Exception as exc:
                if tracked and _was_killed(req_id):            # v5.3
                    reason = "killed"
                    self.send_error(502, "Killed by proxy admin")
                    err_text = f"Killed by admin while waiting for Ollama: {exc}"
                else:
                    reason = "error"
                    self.send_error(502, "Upstream unreachable")
                    err_text = f"Ollama unreachable: {exc}"
                if tracked:
                    _unregister_upstream(req_id)
                if log_file:
                    log_file.write_text(
                        f"=== REQUEST {self.command} {self.path} ===\n{pretty(body)}\n\n"
                        f"=== ERROR ===\n{err_text}\n",
                        encoding="utf-8",
                    )
                print(f"[{req_id:04d}] {self.command} {self.path} -> ERROR: {exc}")
                return

            if resp.status >= 400:
                reason = "error"
            self.send_response(resp.status)
            self.send_header("Content-Type",
                             resp.getheader("Content-Type") or "application/json")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True

            first = True
            try:
                while True:
                    try:
                        chunk = resp.read1(65536)
                    except Exception:
                        break   # v5.3: upstream closed underneath us (kill)
                    if not chunk:
                        break
                    if first and tracked:
                        if sniffer is None:
                            track_phase(model, "responding", force=True)
                        first = False
                    if sniffer is not None:
                        sniffer.feed(chunk)
                    received.append(chunk)
                    try:
                        self.wfile.write(chunk)
                        self.wfile.flush()
                    except (BrokenPipeError, ConnectionError):
                        client_abort = True
                        reason = "aborted"
                        note = ("\n=== NOTE ===\n"
                                "Client closed the connection.\n")
                        break
            finally:
                conn.close()
                killed_info = _unregister_upstream(req_id) if tracked else None

            if killed_info and killed_info.get("killed") and not client_abort:
                reason = "killed"                              # v5.3
                note += ("\n=== NOTE ===\n"
                         "Killed by proxy admin (kill-tasks).\n")

            if sniffer is not None:
                sniffer.finish()
                if reason == "done" and sniffer.tool_calls_seen:
                    reason = "tool_calls"

            # Truncation check BEFORE the request is checked out (event order)
            if sniffer is not None and not client_abort \
                    and reason != "killed" and received:
                if sniffer.done_seen:
                    if sniffer.done_reason and sniffer.done_reason != "stop":
                        trunc_reason = f"done_reason: {sniffer.done_reason}"
                else:
                    trunc_reason = "stream ended without done"
            if trunc_reason:
                track_truncated(model, trunc_reason)
                note += (f"\n=== NOTE ===\nResponse truncated "
                         f"({trunc_reason}).\n")
        finally:
            if tracked:
                track_end(model, req_id, reason)
                record_finished(req_id, tag, model, reason,
                                truncated=bool(trunc_reason))
                if not bypass:               # v5.3: the slot owns inflight
                    release_inflight()

        if log_file:
            raw = b"".join(received).decode("utf-8", errors="replace")
            log_file.write_text(
                f"=== REQUEST {self.command} {self.path} ===\n{pretty(body)}\n\n"
                f"=== RESPONSE Status {resp.status} ===\n{raw}\n{note}",
                encoding="utf-8",
            )
        warn = f"  ⚠ TRUNCATED ({trunc_reason})" if trunc_reason else ""
        print(f"[{req_id:04d}] {self.command} {self.path}"
              f"{' [' + model + ']' if model else ''} -> {resp.status}, "
              f"{sum(len(c) for c in received)} bytes{warn}")

    do_GET = _forward
    do_POST = _forward
    do_HEAD = _forward
    do_DELETE = _forward


def main():
    if LOG_REQUESTS:
        LOG_DIR.mkdir(exist_ok=True)
    threading.Thread(target=dispatcher_loop, daemon=True).start()
    threading.Thread(target=ps_cache_loop, daemon=True).start()
    threading.Thread(target=slot_watchdog_loop, daemon=True).start()  # v5.3
    try:
        server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), OllamaProxy)
    except OSError as exc:
        service_log(f"START FAILED Proxy v{PROXY_VERSION}: "
                    f"{LISTEN_HOST}:{LISTEN_PORT} cannot be bound ({exc})")
        print(f"Start failed: {LISTEN_HOST}:{LISTEN_PORT} cannot be bound ({exc})")
        raise SystemExit(1)
    service_log(f"START Proxy v{PROXY_VERSION} "
                f"http://{LISTEN_HOST}:{LISTEN_PORT} -> "
                f"http://{UPSTREAM_HOST}:{UPSTREAM_PORT}, logging "
                f"{'on (' + str(LOG_DIR) + ')' if LOG_REQUESTS else 'off'}")
    print(f"Alpaka Ollama Log Proxy v{PROXY_VERSION} (queue + continuation "
          f"priority + ps cache + finish reasons + task detection + GPU "
          f"slots) running: http://{LISTEN_HOST}:{LISTEN_PORT} -> "
          f"http://{UPSTREAM_HOST}:{UPSTREAM_PORT}")
    print(f"Status: http://{LISTEN_HOST}:{LISTEN_PORT}/proxy/status "
          f"(reads the cache only, refreshed every {PS_CACHE_INTERVAL} s)")
    print(f"Strategy: continuations first, then guarantees, then "
          f"affinity (cap {FAIRNESS_MAX_STREAK} identical / "
          f"{FAIRNESS_MAX_WAIT} s)")
    print(f"GPU slots: /proxy/acquire | heartbeat | release, lease "
          f"{LEASE_TTL} s, on expiry "
          f"{'POST /interrupt at ' + COMFY_URL if COMFY_URL else 'release only (COMFY_URL not set)'}")
    print(f"Admin: /proxy/kill-tasks (abort running tracked requests), "
          f"/proxy/unload (keep_alive 0)")
    loaded = load_handover_settings()
    if str(CLEAN_HANDOVER).strip().lower() not in ("off", "on", "custom"):
        print(f"WARNING: CLEAN_HANDOVER = {CLEAN_HANDOVER!r} is not "
              f"off/on/custom -> default off")
    st = handover_state()
    eff = st["effective"]
    detail = (f"ComfyUI /free before chats: "
              f"{'on' if eff['free_comfy'] else 'off'}, "
              f"Ollama unload before slots: "
              f"{'on' if eff['unload_ollama'] else 'off'}")
    src = SETTINGS_FILE.name if loaded else "file-head defaults"
    print(f"Clean handover: {st['mode']} ({detail}) — from {src}, "
          f"switchable via /proxy/handover")
    if st.get("note"):
        print("WARNING: " + st["note"])
    print(f"Logging: {'on (' + str(LOG_DIR) + ')' if LOG_REQUESTS else 'off'}")
    print(f"Service log: {SERVICE_LOG}")
    print("Stop with Ctrl+C.")
    stop_reason = "unexpected (main loop exited)"
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        stop_reason = "Ctrl+C"
        print("\nStopped.")
    except Exception as exc:
        stop_reason = f"error: {exc!r}"
        raise
    finally:
        server.server_close()
        service_log(f"STOP  Proxy v{PROXY_VERSION} ({stop_reason})")


if __name__ == "__main__":
    main()