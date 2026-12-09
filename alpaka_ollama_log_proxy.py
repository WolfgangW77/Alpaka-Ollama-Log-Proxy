#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
title: Alpaka Ollama Log Proxy
author: Wolfgang Weber (WolfgangW77 on github)
version: 5.6
license: MIT
description: Ollama proxy with its own request queue: listens on 127.0.0.1:11435 and hands tracked requests (chat/generate) to Ollama (127.0.0.1:11436) ONE AT A TIME — the order is decided by this proxy. Since v5.3 it also arbitrates the GPU between Ollama and ComfyUI via a slot mechanism (acquire/heartbeat/release with lease) and offers admin clean-up endpoints (kill-tasks, unload); since v5.5 it knows several ComfyUI instances (one image slot per instance, images in parallel, chats still exclusive). Exposes queue, phases and finish reasons via GET /proxy/status and logs every exchange. Local settings (ports, ComfyUI instances, ...) come from a .env file next to the script (v5.5).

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
v5.4  Clean handover: free the OTHER side's VRAM right before it is
      needed, never between jobs of the same kind — ComfyUI /free
      before a chat request that follows image work, Ollama unload
      before an image slot is granted. Main switch CLEAN_HANDOVER
      ("off" / "on" / "custom" with two per-direction sub-switches),
      switchable at runtime via GET/POST /proxy/handover and persisted
      in alpaka_settings.json.
v5.5  Several ComfyUI instances (one per GPU), image jobs in parallel.
      (1) COMFY_INSTANCES lists the instances in order of preference
      (name, url as seen from the proxy, client_url as seen from the
      client, e.g. the pipe inside a container); it is filled from the
      local settings file, see (9). COMFY_URL stays valid as the
      single-instance fallback. (2) One image slot per instance
      instead of exactly one. The GPU is either in chat mode
      (ONE Ollama request, as before) or in image mode (up to one slot
      per instance) — never both, because the chat models may span all
      cards. The ordering strategy is unchanged and decides who is
      next: an image request that is next starts at once if an
      instance is free, also next to a running image job; a chat
      request that is next waits until all image slots are released
      and is HELD, i.e. no later image request overtakes it by
      affinity (helper tasks are not held — they never force a
      switch, as since v5.1). (3) Assignment: the first free instance
      in list order; the answer of /proxy/acquire additionally carries
      "instance" and "comfy_url" (the client_url). Clients opt in with
      "multi": true in the acquire body; without it (older pipes) a
      request always gets the first instance and nothing changes.
      (4) Reachability on demand only, no polling: an instance is
      probed (GET /system_stats) at the moment it is about to be
      assigned, re-probed in the dispatcher's 5 s cycle while an image
      request waits, and on request via GET /proxy/comfy. If no
      instance answers, the acquire is refused at once with HTTP 503
      instead of waiting. (5) Clean handover per instance: before a
      chat request, /free goes to EVERY instance that has worked since
      its last /free (in parallel); Ollama is unloaded only when an
      image phase begins, not again for the second parallel slot.
      (6) A lease expiry interrupts only the instance of that slot.
      (7) Slot pass-through requests (the pipes' translation step) are
      serialised among each other — still exactly one generation at a
      time at Ollama. (8) Status: "comfy" lists the instances (name,
      online as last known with its age, busy, held by), "slots" lists
      all running image slots; "inflight" stays (the chat request, or
      the oldest image slot) so older filters and pipes keep working.
      (9) Local settings file: everything machine-specific can live in
      a file named ".env" next to the script (KEY=VALUE lines,
      template: .env.example) instead of being edited into this file,
      so the script stays identical to the repository; .env is in
      .gitignore. Read once at start-up; precedence: environment
      variable > .env > the constants at the top of this file. Every
      key is the constant's name with the prefix ALPAKA_
      (ALPAKA_LISTEN_PORT, ALPAKA_UPSTREAM_PORT, ALPAKA_LOG_REQUESTS,
      ALPAKA_CLEAN_HANDOVER, ...); the ComfyUI instances are numbered
      in order of preference (ALPAKA_COMFY_1_NAME / _URL /
      _CLIENT_URL, ALPAKA_COMFY_2_...). Invalid or unknown entries are
      reported at start-up (console and alpaka.log) and ignored, the
      default stays in force. The built-in COMFY_INSTANCES list is
      empty: no ComfyUI instance unless one is configured. .gitignore
      additionally covers alpaka_settings.json (runtime state).
v5.6  Progress of an image series in the status (display only). A
      series of the ComfyUI pipe holds its slot(s) until its last
      image, so "2 running image jobs" told a waiting request nothing
      about how long that takes. The slot holder may now say how many
      jobs its series has and how many are finished: optional integer
      fields "jobs_total" and "jobs_done" in the body of POST
      /proxy/acquire and POST /proxy/heartbeat (a heartbeat with them
      updates the numbers, one without leaves them as they are). The
      status passes them on: "slots" entries carry "jobs_total" and
      "jobs_done", waiting image entries in "queue" carry
      "jobs_total" (null where the client did not say). Slots of one
      series share their "tag"; grouping them and wording the text is
      up to the clients (Ollama-Status filter v0.15.0, pipe v0.20.0).
      Invalid values are ignored. Scheduling is untouched; clients
      that do not send the fields behave exactly as before.

Stop with Ctrl+C. Python standard library only.
_forward() remains the hook for further extensions.
"""

import http.client
import json
import math
import os
import re
import socket
import threading
import time
import uuid
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

# The constants below are the built-in DEFAULTS. v5.5: do not edit them
# for your own machine — put local values into the file ".env" next to
# this script (see LOCAL_SETTINGS further down and .env.example).
LISTEN_HOST, LISTEN_PORT = "127.0.0.1", 11435
UPSTREAM_HOST, UPSTREAM_PORT = "127.0.0.1", 11436  # v4.9: Ollama local only, port 11436
PROXY_VERSION = "5.6"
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

# v5.5: ComfyUI instances in order of preference — the first free one
# gets the next image job, so put the fastest card first.
#   name        short label for status, events and clients
#   url         address as seen from THIS proxy (probe, /free, /interrupt)
#   client_url  address as seen from the client that renders (the pipe
#               inside the Open WebUI container); returned by
#               /proxy/acquire. Defaults to url.
# Empty by default — list your instances in .env
# (ALPAKA_COMFY_1_NAME / _URL / _CLIENT_URL, ALPAKA_COMFY_2_...). As a
# constant an entry would look like this:
#   {"name": "GPU 0", "url": "http://127.0.0.1:8188",
#    "client_url": "http://host.docker.internal:8188"},
# An empty list falls back to the single COMFY_URL below.
COMFY_INSTANCES = []
COMFY_URL = ""                  # legacy, single instance: used only while
                                # COMFY_INSTANCES is empty, e.g.
                                # "http://127.0.0.1:8189"
COMFY_CHECK_TIMEOUT = 3.0       # seconds for one reachability probe
COMFY_RECHECK = 5.0             # an "offline" verdict is trusted this long
                                # while an image request is waiting

# v5.4: clean handover — free the OTHER side's VRAM right before it is
# needed, never between jobs of the same kind. Main switch with a
# "custom" mode in which the two sub-switches below decide. These are
# only the FIRST-START defaults: the runtime state is switchable via
# GET/POST /proxy/handover (or the pipe's --handover flags) and
# persists in alpaka_settings.json next to the script.
CLEAN_HANDOVER = "off"          # "off" | "on" (both directions) | "custom"
CLEAN_HANDOVER_FREE_COMFY = True    # custom: ComfyUI /free before a chat
                                    # request that follows image work
                                    # (needs a configured instance)
CLEAN_HANDOVER_UNLOAD_OLLAMA = True # custom: unload Ollama models before
                                    # an image slot is granted

# v5.5: local settings. Everything machine-specific belongs into a file
# named ".env" next to this script instead of into the constants above:
# the script then stays identical to the repository, and .env is in
# .gitignore (template: .env.example). One KEY=VALUE per line, a line
# starting with "#" is a comment, quotes around a value are optional.
# Read once at start-up. Precedence: environment variable > .env >
# constant. Every key is the constant's name with the prefix ALPAKA_,
# e.g. ALPAKA_LISTEN_PORT=11435. ComfyUI instances are numbered in
# order of preference:
#   ALPAKA_COMFY_1_NAME, ALPAKA_COMFY_1_URL, ALPAKA_COMFY_1_CLIENT_URL,
#   ALPAKA_COMFY_2_NAME, ...
ENV_FILE = Path(__file__).resolve().with_name(".env")
ENV_PREFIX = "ALPAKA_"
LOCAL_SETTINGS = {              # constant -> kind of value
    "LISTEN_HOST": "text",
    "LISTEN_PORT": "port",
    "UPSTREAM_HOST": "text",
    "UPSTREAM_PORT": "port",
    "LOG_REQUESTS": "bool",
    "LOG_DIR": "path",          # relative paths count from this folder
    "SERVICE_LOG": "path",
    "FAIRNESS_MAX_STREAK": "count",
    "FAIRNESS_MAX_WAIT": "count",
    "LEASE_TTL": "count",
    "COMFY_URL": "url",
    "COMFY_CHECK_TIMEOUT": "seconds",
    "COMFY_RECHECK": "seconds",
    "CLEAN_HANDOVER": "mode",
    "CLEAN_HANDOVER_FREE_COMFY": "bool",
    "CLEAN_HANDOVER_UNLOAD_OLLAMA": "bool",
}
_COMFY_KEY = re.compile(r"^COMFY_(\d+)_(NAME|URL|CLIENT_URL)$")


def _read_env_file(path: Path):
    """v5.5: parse KEY=VALUE lines. Returns (values, warnings); values
    is None if there is no usable file. Accepts a BOM and UTF-16, which
    Windows PowerShell 5 writes with ">" and Out-File."""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None, []
    except Exception as exc:
        return None, [f"{path.name} could not be read ({exc})"]
    try:
        if raw[:2] in (b"\xff\xfe", b"\xfe\xff"):
            text = raw.decode("utf-16")
        else:
            text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        return None, [f"{path.name} is neither UTF-8 nor UTF-16 ({exc})"]
    values, warnings = {}, []
    for no, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not key or " " in key:
            warnings.append(f"{path.name} line {no} ignored "
                            f"(expected KEY=VALUE)")
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value
    return values, warnings


def _convert_setting(kind: str, value: str):
    """v5.5: text from .env or the environment -> value of the
    constant. Raises ValueError with a short hint."""
    v = value.strip()
    if kind == "text":
        if not v:
            raise ValueError("must not be empty")
        return v
    if kind == "url":               # may be empty (= not set)
        if v and not v.lower().startswith("http://"):
            raise ValueError("expected http://host:port")
        return v.rstrip("/")
    if kind in ("port", "count"):
        try:
            n = int(v)
        except ValueError:
            raise ValueError("expected a whole number") from None
        if kind == "port" and not 1 <= n <= 65535:
            raise ValueError("expected a port between 1 and 65535")
        if n < 1:
            raise ValueError("must be at least 1")
        return n
    if kind == "seconds":
        try:
            f = float(v.replace(",", "."))
        except ValueError:
            raise ValueError("expected a number of seconds") from None
        if not math.isfinite(f) or f <= 0:
            raise ValueError("must be greater than 0")
        return f
    if kind == "bool":
        if v.lower() in ("1", "true", "yes", "on"):
            return True
        if v.lower() in ("0", "false", "no", "off"):
            return False
        raise ValueError("expected true or false")
    if kind == "mode":
        if v.lower() not in ("off", "on", "custom"):
            raise ValueError("expected off, on or custom")
        return v.lower()
    if kind == "path":
        if not v:
            raise ValueError("must not be empty")
        path = Path(v).expanduser()
        return path if path.is_absolute() else ENV_FILE.parent / path
    raise ValueError(f"unknown kind {kind!r}")


def apply_local_settings() -> dict:
    """v5.5: overwrite the constants above from .env and from the
    environment (the environment wins). Runs once, right here at
    import, before anything uses the constants. Returns a report for
    the start-up output; never raises."""
    global COMFY_INSTANCES
    report = {"file": "missing", "applied": [], "instances": None,
              "warnings": []}
    merged = {}                     # key without prefix -> (text, source)
    file_values, warnings = _read_env_file(ENV_FILE)
    report["warnings"] += warnings
    if file_values is not None:
        report["file"] = "loaded"
    elif warnings:
        report["file"] = "unreadable"
    for key, value in (file_values or {}).items():
        if not key.upper().startswith(ENV_PREFIX):
            report["warnings"].append(
                f"{ENV_FILE.name}: {key} ignored (settings start with "
                f"{ENV_PREFIX})")
            continue
        merged[key.upper()[len(ENV_PREFIX):]] = (value, ENV_FILE.name)
    for key, value in os.environ.items():
        if key.upper().startswith(ENV_PREFIX):
            merged[key.upper()[len(ENV_PREFIX):]] = (value, "environment")

    numbered = {}                   # number -> {"name"|"url"|"client_url"}
    for name in sorted(merged):
        value, source = merged[name]
        match = _COMFY_KEY.match(name)
        if match:
            numbered.setdefault(int(match.group(1)), {})[
                match.group(2).lower()] = value.strip()
            continue
        kind = LOCAL_SETTINGS.get(name)
        if kind is None:
            report["warnings"].append(
                f"{ENV_PREFIX}{name} ({source}) is not a known setting "
                f"-> ignored")
            continue
        try:
            globals()[name] = _convert_setting(kind, value)
        except ValueError as exc:
            report["warnings"].append(
                f"{ENV_PREFIX}{name}={value!r} ({source}): {exc} -> "
                f"the default {str(globals()[name])!r} stays")
            continue
        report["applied"].append(ENV_PREFIX + name)

    records = []
    for number in sorted(numbered):
        raw = numbered[number]
        key = f"{ENV_PREFIX}COMFY_{number}"
        url = raw.get("url", "").rstrip("/")
        if not url:
            report["warnings"].append(
                f"{key}_URL is missing -> instance {number} ignored")
            continue
        if not url.lower().startswith("http://"):
            report["warnings"].append(
                f"{key}_URL={url!r}: expected http://host:port -> "
                f"instance {number} ignored")
            continue
        record = {"url": url}
        if raw.get("name"):
            record["name"] = raw["name"]
        client = raw.get("client_url", "").rstrip("/")
        if client and not client.lower().startswith(("http://", "https://")):
            report["warnings"].append(
                f"{key}_CLIENT_URL={client!r}: expected "
                f"http://host:port -> the instance's own URL is used")
            client = ""
        if client:
            record["client_url"] = client
        records.append(record)
    if records:
        COMFY_INSTANCES = records
        report["instances"] = len(records)
    return report


def local_settings_summary() -> str:
    """v5.5: one line for the start-up output and the service log."""
    rep = _local_settings
    parts = list(rep["applied"])
    if rep["instances"]:
        parts.append(f"{rep['instances']} ComfyUI instance"
                     f"{'s' if rep['instances'] != 1 else ''}")
    if rep["file"] == "loaded":
        origin = f"{ENV_FILE.name} found"
    elif rep["file"] == "unreadable":
        origin = f"{ENV_FILE.name} NOT readable"
    else:
        origin = f"no {ENV_FILE.name} next to the script"
    if not parts:
        return f"{origin} -> built-in defaults"
    return f"{origin}, applied: {', '.join(parts)}"


_local_settings = apply_local_settings()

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
_inflight = None                # chat entry currently being served
_last_model = None              # model served last
_streak = 0                     # how many identical models in a row
_slots: dict = {}               # v5.5: slot_id -> image slot (granting/granted)
_comfy: list = []               # v5.5: instance records, see init_comfy_instances()

# v5.5: serialises (a) the Ollama unload at the start of an image phase
# against the grants of further slots and (b) the slot pass-through
# requests among each other
_phase_lock = threading.Lock()
_bypass_lock = threading.Lock()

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


def _jobs_number(value):
    """v5.6: a job count from a client (jobs_total / jobs_done) or None
    if it is missing or not a sensible whole number."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 <= value <= 100000 else None


def make_entry(qid, model, tag, connection, continuation=False, task=None,
               slot=False, label=None, multi=False, jobs_total=None,
               jobs_done=None):
    return {
        "qid": qid, "model": model, "tag": tag, "task": task,
        "arrived": time.time(),
        "event": threading.Event(), "cancelled": False,
        "guaranteed": False, "continuation": continuation,
        "connection": connection,
        "slot": slot, "label": label,   # v5.3: GPU slot entries
        "multi": multi,                 # v5.5: client handles several instances
        "hold": False,                  # v5.5: chat request that is next while
                                        # image slots drain (internal, like
                                        # guaranteed but never displayed)
        "rejected": None,               # v5.5: refusal reason of a slot request
        "slot_rec": None,               # v5.5: the slot record once dispatched
        "jobs_total": jobs_total,       # v5.6: size and progress of the
        "jobs_done": jobs_done,         # holder's series (display only)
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

    # v5.5: a held chat request ranks like a guaranteed one
    guaranteed = [e for e in _queue if e["guaranteed"] or e.get("hold")]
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
        guaranteed = [e for e in sim_queue
                      if e["guaranteed"] or e.get("hold")]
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


def _candidate_locked(entry, now):
    """v5.5: which instance could serve this slot request right now?
    Returns (index, verdict): "grant" (take it, no probe), "verify"
    (probe it first), "wait" (all usable instances are busy) or
    "none" (no instance answered -> refuse). Runs under _q_cond.

    Older clients (no "multi") always get the first instance and are
    never probed — exactly the v5.4 behaviour. The same holds when no
    instance is configured at all (one anonymous slot)."""
    first = _comfy[0]
    if first.get("virtual") or not entry.get("multi"):
        return (0, "grant") if first["slot"] is None else (None, "wait")
    any_busy = False
    for idx, inst in enumerate(_comfy):
        if inst["slot"] is not None:
            any_busy = True
            continue
        if inst["online"] is False \
                and inst["checked"] >= entry["arrived"] \
                and now - inst["checked"] < COMFY_RECHECK:
            continue            # probed for this request, still fresh
        return idx, "verify"
    return None, ("wait" if any_busy else "none")


def _next_action_locked():
    """v5.5: what can the dispatcher do right now? Returns None (wait)
    or (kind, entry, index) with kind "chat", "grant", "verify" or
    "reject". The ordering strategy is untouched: _select_locked()
    names the entry that is next, this function only decides whether
    it may start. Runs under _q_cond."""
    if not _queue:
        return None
    entry = _select_locked()
    if entry is None or _inflight is not None:
        return None             # a chat request is running: all wait
    if not entry.get("slot"):
        if _slots:
            # Image work is still running; the chat request is next and
            # waits for it. Hold it, so that no later image request
            # overtakes it by affinity (helper tasks are never held —
            # they do not force a switch, v5.1).
            if not entry.get("task") and not entry["hold"]:
                entry["hold"] = True
                log_event(entry["model"],
                          f"#{entry['qid']} next in line -> no further "
                          f"image slot until it is served")
            return None
        return ("chat", entry, None)
    idx, verdict = _candidate_locked(entry, time.time())
    if verdict == "wait":
        return None
    if verdict == "none":
        return ("reject", entry, None)
    return (verdict, entry, idx)


def _grant_locked(entry, idx):
    """v5.5: hand the slot of instance idx to this queue entry. The slot
    record starts in the state "granting" (granted is None) — the
    acquire handler finishes it. Runs under _q_cond."""
    global _last_model, _streak
    inst = _comfy[idx]
    slot = {
        "slot_id": uuid.uuid4().hex[:12], "qid": entry["qid"],
        "tag": entry["tag"], "label": entry.get("label"),
        "instance": idx, "dispatched": time.time(),
        "granted": None, "last_heartbeat": time.time(),
        "first": not _slots,     # this slot opens an image phase
        "jobs_total": entry.get("jobs_total"),   # v5.6
        "jobs_done": entry.get("jobs_done"),     # v5.6
    }
    _slots[slot["slot_id"]] = slot
    inst["slot"] = slot
    _queue.remove(entry)
    _streak = _streak + 1 if entry["model"] == _last_model else 1
    _last_model = entry["model"]
    entry["dispatched"] = slot["dispatched"]
    entry["slot_rec"] = slot


def _drop_slot_locked(slot, dirty=True):
    """v5.5: remove a slot and free its instance. Runs under _q_cond."""
    _slots.pop(slot["slot_id"], None)
    inst = _comfy[slot["instance"]]
    if inst["slot"] is slot:
        inst["slot"] = None
    if dirty:
        inst["dirty"] = True     # image work happened since the last /free
    _q_cond.notify_all()


def _set_online_locked(inst, ok, now):
    """Store a probe result; logs state changes. Runs under _q_cond."""
    changed = inst["online"] is not ok
    inst["online"] = ok
    inst["checked"] = now
    if changed:
        log_event(SLOT_MODEL,
                  f"instance {inst['name']} "
                  f"{'reachable' if ok else 'NOT reachable'} ({inst['url']})")


def dispatcher_loop():
    global _inflight, _last_model, _streak
    while True:
        verify = None
        wake = None
        with _q_cond:
            while True:
                if _queue:
                    _purge_gone_locked()   # v5.1: drop stale waiters
                action = _next_action_locked()
                if action is not None:
                    break
                _q_cond.wait(timeout=5)
            kind, entry, idx = action
            if kind == "verify":
                verify = (entry, idx)
            elif kind == "reject":
                _queue.remove(entry)
                entry["rejected"] = "no ComfyUI instance reachable"
                wake = entry
            elif client_gone(entry["connection"]):
                _queue.remove(entry)
                entry["cancelled"] = True
                wake = entry
                log_event(entry["model"],
                          f"#{entry['qid']} skipped (client left "
                          f"before dispatch)")
                record_finished(entry["qid"], entry["tag"], entry["model"],
                                "aborted")
            elif kind == "grant":
                _grant_locked(entry, idx)
                wake = entry
            else:                           # "chat"
                _queue.remove(entry)
                _streak = _streak + 1 if entry["model"] == _last_model else 1
                _last_model = entry["model"]
                entry["dispatched"] = time.time()
                _inflight = entry
                wake = entry
        if wake is not None:
            wake["event"].set()
            continue
        # v5.5: probe the instance outside the lock, then decide again —
        # the entry is only granted if it is still the one that is next
        # and the instance is still free.
        entry, idx = verify
        inst = _comfy[idx]
        ok = comfy_probe(inst)
        with _q_cond:
            _set_online_locked(inst, ok, time.time())
            if not ok or entry not in _queue or inst["slot"] is not None:
                continue
            if _inflight is not None or _select_locked() is not entry:
                continue
            if client_gone(entry["connection"]):
                continue                    # the purge handles it
            _grant_locked(entry, idx)
        entry["event"].set()


def release_inflight():
    global _inflight
    with _q_cond:
        _inflight = None
        _q_cond.notify_all()


# ---------------- GPU slot (v5.3) ----------------

def init_comfy_instances():
    """v5.5: build the instance records from COMFY_INSTANCES (or the
    legacy COMFY_URL). Without any configured instance one anonymous
    "virtual" record keeps the single v5.3 slot working. Returns a list
    of warnings for the start-up output."""
    warnings = []
    records = []
    for i, raw in enumerate(COMFY_INSTANCES or []):
        if not isinstance(raw, dict) or not str(raw.get("url") or "").strip():
            warnings.append(f"COMFY_INSTANCES[{i}] ignored (needs a dict "
                            f"with at least \"url\")")
            continue
        url = str(raw["url"]).strip().rstrip("/")
        records.append({
            "name": str(raw.get("name") or f"comfy{i + 1}").strip(),
            "url": url,
            "client_url": str(raw.get("client_url") or url).strip().rstrip("/"),
        })
    if not records and COMFY_URL:
        url = str(COMFY_URL).strip().rstrip("/")
        records.append({"name": "comfyui", "url": url, "client_url": None})
    if not records:
        records.append({"name": None, "url": "", "client_url": None,
                        "virtual": True})
    for r in records:
        r.update({"online": None, "checked": 0.0, "dirty": False,
                  "slot": None})
    with _q_cond:
        _comfy[:] = records
    return warnings


def real_instances():
    """The configured instances (without the anonymous placeholder)."""
    return [inst for inst in _comfy if not inst.get("virtual")]


def _comfy_request(inst, method, path, payload=None, timeout=5):
    """One short request to an instance; returns the HTTP status and
    raises on transport errors."""
    u = urlsplit(inst["url"])
    conn = http.client.HTTPConnection(u.hostname, u.port or 80,
                                      timeout=timeout)
    try:
        if payload is None:
            body, headers = (b"", {"Content-Length": "0"}) \
                if method == "POST" else (None, {})
        else:
            body = json.dumps(payload).encode("utf-8")
            headers = {"Content-Type": "application/json"}
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        resp.read()
        return resp.status
    finally:
        conn.close()


def comfy_probe(inst) -> bool:
    """v5.5: is the instance there? One GET /system_stats; any answer
    below HTTP 500 counts. Never called under a lock."""
    try:
        return _comfy_request(inst, "GET", "/system_stats",
                              timeout=COMFY_CHECK_TIMEOUT) < 500
    except Exception:
        return False


def comfy_probe_all():
    """v5.5: probe every configured instance now (in parallel) and store
    the results — the on-demand check behind GET /proxy/comfy."""
    targets = real_instances()
    results = {}

    def one(inst):
        results[id(inst)] = comfy_probe(inst)

    threads = [threading.Thread(target=one, args=(inst,), daemon=True)
               for inst in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    now = time.time()
    with _q_cond:
        for inst in targets:
            _set_online_locked(inst, results.get(id(inst), False), now)
        _q_cond.notify_all()     # a waiting image request may fit now


def comfy_snapshot_locked(now):
    """Instance list for the status (runs under _q_cond)."""
    out = []
    for inst in real_instances():
        slot = inst["slot"]
        out.append({
            "name": inst["name"],
            "url": inst["client_url"] or inst["url"],
            "online": inst["online"],           # None = never probed
            "checked_seconds_ago": (round(now - inst["checked"], 1)
                                    if inst["checked"] else None),
            "busy": slot is not None,
            "label": slot["label"] if slot else None,
            "tag": slot["tag"] if slot else None,
        })
    return out


def comfy_interrupt(inst):
    """Best-effort POST /interrupt at the instance of an expired lease,
    so an orphaned image job does not compute against the resuming
    queue. v5.5: only that one instance."""
    if inst is None or inst.get("virtual"):
        return
    try:
        status = _comfy_request(inst, "POST", "/interrupt")
        log_event(SLOT_MODEL,
                  f"lease expiry -> POST /interrupt at {inst['name']} "
                  f"(HTTP {status})")
    except Exception as exc:
        log_event(SLOT_MODEL,
                  f"lease expiry -> interrupt at {inst['name']} "
                  f"failed ({exc})")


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
    if eff["free_comfy"] and not real_instances():
        snap["note"] = ("free_comfy is on but no ComfyUI instance is "
                        "configured -> that direction stays inactive")
    return snap


def _handover_flags():
    """v5.4: effective (free_comfy_before_chat, unload_ollama_before_slot)."""
    eff = handover_state()["effective"]
    return eff["free_comfy"], eff["unload_ollama"]


def comfy_free_request(inst) -> int:
    """v5.4: POST ComfyUI's native /free (unload models + clear caches).
    Returns the HTTP status; raises on transport errors."""
    return _comfy_request(inst, "POST", "/free",
                          {"unload_models": True, "free_memory": True},
                          timeout=30)


def clean_handover_before_chat(model):
    """v5.4: if image work happened since the last /free, hand the GPU to
    the chat side clean. One attempt per image session, success or not —
    a dead ComfyUI must not add latency to every following chat.
    v5.5: per instance — every instance that has worked since its last
    /free gets one, all of them in parallel (the chat models may need
    every card)."""
    free_comfy, _ = _handover_flags()
    if not free_comfy:
        return
    with _q_cond:
        targets = [inst for inst in real_instances() if inst["dirty"]]
        for inst in targets:
            inst["dirty"] = False

    def one(inst):
        try:
            status = comfy_free_request(inst)
            log_event(model, f"clean handover: ComfyUI /free at "
                             f"{inst['name']} before dispatch (HTTP {status})")
        except Exception as exc:
            log_event(model, f"clean handover: ComfyUI /free at "
                             f"{inst['name']} failed ({exc})")

    threads = [threading.Thread(target=one, args=(inst,), daemon=True)
               for inst in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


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
    """Background thread: expires granted slots after LEASE_TTL seconds
    without a heartbeat and frees their instance. Slots that are still
    being granted (Ollama unload running) are left alone."""
    while True:
        time.sleep(SLOT_WATCH_INTERVAL)
        expired = []
        with _q_cond:
            now = time.time()
            for slot in list(_slots.values()):
                if slot["granted"] is None \
                        or now - slot["last_heartbeat"] <= LEASE_TTL:
                    continue
                _drop_slot_locked(slot)
                expired.append((slot, _comfy[slot["instance"]]))
        for slot, inst in expired:
            where = f" at {inst['name']}" if inst.get("name") else ""
            log_event(SLOT_MODEL,
                      f"#{slot['qid']} slot {slot['slot_id']}{where} lease "
                      f"expired ({LEASE_TTL} s without heartbeat) -> released")
            record_finished(slot["qid"], slot["tag"], SLOT_MODEL,
                            "lease_expired")
            comfy_interrupt(inst)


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
                "jobs_total": e.get("jobs_total"),            # v5.6
                "waited_seconds": round(now - e["arrived"], 1),
                "guaranteed": e["guaranteed"],
                "continuation": e.get("continuation", False),
            }
            for i, e in enumerate(_predict_order_locked())
        ]
        # v5.5: all running image slots, oldest first
        slots = [
            {
                "qid": sl["qid"],
                "tag": sl["tag"],
                "label": sl["label"],
                "instance": _comfy[sl["instance"]]["name"],
                "state": "granting" if sl["granted"] is None else "running",
                "since_seconds": round(now - sl["dispatched"], 1),
                "jobs_total": sl.get("jobs_total"),           # v5.6
                "jobs_done": sl.get("jobs_done"),             # v5.6
            }
            for sl in sorted(_slots.values(), key=lambda x: x["dispatched"])
        ]
        comfy = comfy_snapshot_locked(now)
        inflight = None
        if _inflight is not None:
            inflight = {
                "qid": _inflight["qid"],
                "model": _inflight["model"],
                "tag": _inflight["tag"],
                "task": _inflight.get("task"),
                "kind": None,
                "label": None,
                "since_seconds": round(
                    now - _inflight.get("dispatched", _inflight["arrived"]), 1
                ),
            }
        elif slots:
            # v5.5: compatibility — clients that only know "inflight"
            # (older filters and pipes) see the oldest image slot here
            oldest = slots[0]
            inflight = {
                "qid": oldest["qid"],
                "model": SLOT_MODEL,
                "tag": oldest["tag"],
                "task": None,
                "kind": "image",                                     # v5.3
                "label": oldest["label"],                            # v5.3
                "since_seconds": oldest["since_seconds"],
            }
    return {
        "timestamp": time.time(),
        "models": models,
        "total_active": sum(m["active"] for m in models.values()),
        "loaded_models": sorted(loaded) if loaded is not None else None,
        "inflight": inflight,
        "slots": slots,                 # v5.5
        "comfy": comfy,                 # v5.5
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
        answers with a slot_id once an instance is free. The open
        connection is the waiter's liveness signal (socket peek).
        v5.5: "multi": true in the body marks a client that renders on
        the instance named in the answer ("instance", "comfy_url").
        v5.6: optional "jobs_total" / "jobs_done" (size and progress of
        the holder's series) are passed on in the status."""
        req_id = next_id()
        label = str(obj.get("label") or "").strip()[:80] or None
        tag = obj.get("tag")
        multi = obj.get("multi") is True
        entry = make_entry(req_id, SLOT_MODEL, tag, self.connection,
                           slot=True, label=label, multi=multi,
                           jobs_total=_jobs_number(obj.get("jobs_total")),
                           jobs_done=_jobs_number(obj.get("jobs_done")))
        with _q_cond:
            _queue.append(entry)
            _q_cond.notify_all()
        log_event(SLOT_MODEL, f"#{req_id} slot requested"
                              f"{' (label ' + label + ')' if label else ''}"
                              f"{' (tag ' + str(tag) + ')' if tag else ''}"
                              f"{' (multi)' if multi else ''}")
        entry["event"].wait()      # unbounded (v5.3) — liveness via peek
        if entry["cancelled"]:
            return                 # client left while waiting; already logged
        if entry["rejected"]:      # v5.5: no instance answered
            log_event(SLOT_MODEL, f"#{req_id} slot refused "
                                  f"({entry['rejected']})")
            record_finished(req_id, tag, SLOT_MODEL, "error")
            with _q_cond:
                instances = comfy_snapshot_locked(time.time())
            try:
                self._send_json({"error": entry["rejected"],
                                 "instances": instances}, 503)
            except (BrokenPipeError, ConnectionError, OSError):
                pass
            return
        slot = entry["slot_rec"]
        inst = _comfy[slot["instance"]]
        slot_id = slot["slot_id"]
        where = f" at {inst['name']}" if inst.get("name") else ""
        # v5.4: unload Ollama before the image job — v5.5: only for the
        # slot that opens an image phase. Later slots wait here until
        # that unload is through, then pass.
        try:
            with _phase_lock:
                if slot["first"]:
                    clean_handover_before_slot()
        except Exception as exc:
            # Safety net: a slot must never stay in "granting" for good.
            with _q_cond:
                if slot_id in _slots:
                    _drop_slot_locked(slot, dirty=False)
            log_event(SLOT_MODEL, f"#{req_id} slot {slot_id} grant failed "
                                  f"({exc!r}) -> rolled back")
            record_finished(req_id, tag, SLOT_MODEL, "error")
            try:
                self._send_json({"error": f"grant failed: {exc!r}"}, 500)
            except (BrokenPipeError, ConnectionError, OSError):
                pass
            return
        now = time.time()
        with _q_cond:
            slot["granted"] = now
            slot["last_heartbeat"] = now
        log_event(SLOT_MODEL, f"#{req_id} slot {slot_id}{where} granted"
                              f"{' (label ' + label + ')' if label else ''}")
        answer = {"slot_id": slot_id, "lease_ttl": LEASE_TTL}
        if not inst.get("virtual"):
            answer["instance"] = inst["name"]
            if inst["client_url"]:
                answer["comfy_url"] = inst["client_url"]
        try:
            if client_gone(self.connection):   # v5.5: left during the unload
                raise ConnectionError("client left before delivery")
            self._send_json(answer)
        except (BrokenPipeError, ConnectionError, OSError):
            # Holder vanished between grant and delivery -> roll back.
            with _q_cond:
                if slot_id in _slots:
                    _drop_slot_locked(slot, dirty=False)
            log_event(SLOT_MODEL, f"#{req_id} slot {slot_id} holder left "
                                  f"before delivery -> rolled back")
            record_finished(req_id, tag, SLOT_MODEL, "aborted")

    def _handle_heartbeat(self, obj: dict):
        sid = str(obj.get("slot_id") or "")
        with _q_cond:
            slot = _slots.get(sid)
            ok = slot is not None
            if ok:
                slot["last_heartbeat"] = time.time()
                # v5.6: progress of the holder's series, if it says so
                for key in ("jobs_total", "jobs_done"):
                    number = _jobs_number(obj.get(key))
                    if number is not None:
                        slot[key] = number
        if ok:
            self._send_json({"ok": True})
        else:
            self._send_json({"ok": False, "reason": "unknown"})

    def _handle_release(self, obj: dict):
        sid = str(obj.get("slot_id") or "")
        with _q_cond:
            released = _slots.get(sid)
            if released is not None:
                _drop_slot_locked(released)
        if released is None:
            self._send_json({"ok": True, "note": "unknown"})
            return
        inst = _comfy[released["instance"]]
        where = f" at {inst['name']}" if inst.get("name") else ""
        held = round(time.time() - (released["granted"]
                                    or released["dispatched"]), 1)
        log_event(SLOT_MODEL,
                  f"#{released['qid']} slot {sid}{where} released "
                  f"(held {held} s)")
        record_finished(released["qid"], released["tag"], SLOT_MODEL, "done")
        self._send_json({"ok": True})

    def _handle_comfy(self):
        """v5.5: the on-demand check — probe every instance now and
        answer with the fresh list."""
        comfy_probe_all()
        with _q_cond:
            instances = comfy_snapshot_locked(time.time())
        self._send_json({"instances": instances})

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
        if self.command == "GET" and self.path.rstrip("/") == "/proxy/comfy":
            self._handle_comfy()                            # v5.5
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
                bypass = str(slot_marker) in _slots   # v5.5: any live slot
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

        # v5.5: with several slot holders, their pass-through requests
        # take turns — still exactly one generation at a time at Ollama.
        bypass_locked = False
        if bypass:
            _bypass_lock.acquire()
            bypass_locked = True
            if client_gone(self.connection):
                _bypass_lock.release()
                log_event(model, f"#{req_id} skipped (client left before "
                                 f"the pass-through started)")
                record_finished(req_id, tag, model, "aborted")
                return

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
                if not bypass:               # v5.3: slot holders bypass
                    release_inflight()
            if bypass_locked:                # v5.5
                _bypass_lock.release()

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
        LOG_DIR.mkdir(parents=True, exist_ok=True)
    comfy_warnings = init_comfy_instances()                           # v5.5
    threading.Thread(target=dispatcher_loop, daemon=True).start()
    threading.Thread(target=ps_cache_loop, daemon=True).start()
    threading.Thread(target=slot_watchdog_loop, daemon=True).start()  # v5.3
    for w in _local_settings["warnings"]:
        service_log("WARNING settings: " + w)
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
                f"{'on (' + str(LOG_DIR) + ')' if LOG_REQUESTS else 'off'}, "
                f"settings: {local_settings_summary()}")
    print(f"Alpaka Ollama Log Proxy v{PROXY_VERSION} (queue + continuation "
          f"priority + ps cache + finish reasons + task detection + GPU "
          f"slots + ComfyUI instances) running: "
          f"http://{LISTEN_HOST}:{LISTEN_PORT} -> "
          f"http://{UPSTREAM_HOST}:{UPSTREAM_PORT}")
    print(f"Local settings: {local_settings_summary()}")
    for w in _local_settings["warnings"]:
        print("WARNING: " + w)
    print(f"Status: http://{LISTEN_HOST}:{LISTEN_PORT}/proxy/status "
          f"(reads the cache only, refreshed every {PS_CACHE_INTERVAL} s)")
    print(f"Strategy: continuations first, then guarantees, then "
          f"affinity (cap {FAIRNESS_MAX_STREAK} identical / "
          f"{FAIRNESS_MAX_WAIT} s)")
    instances = real_instances()
    print(f"GPU slots: /proxy/acquire | heartbeat | release, lease "
          f"{LEASE_TTL} s, on expiry "
          f"{'POST /interrupt at the instance of the slot' if instances else 'release only (no ComfyUI instance configured)'}")
    for w in comfy_warnings:
        print("WARNING: " + w)
    if instances:
        print(f"ComfyUI instances ({len(instances)}, in order of "
              f"preference, one image slot each — checked on demand, "
              f"GET /proxy/comfy probes now):")
        for i, inst in enumerate(instances, start=1):
            client = (f" (clients: {inst['client_url']})"
                      if inst["client_url"]
                      and inst["client_url"] != inst["url"] else "")
            print(f"  {i}. {inst['name']}: {inst['url']}{client}")
    else:
        print("ComfyUI instances: none configured -> one anonymous image "
              "slot, no /free, no /interrupt")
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
    src = SETTINGS_FILE.name if loaded else "start-up defaults"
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