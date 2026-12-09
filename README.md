# Alpaka Ollama Log Proxy

<img src="assets/alpaka.png" alt="Alpaka icon" width="96" align="right">

**Alpaka** is a small, dependency-free HTTP proxy that sits in front of [Ollama](https://ollama.com) and turns a first-come-first-served GPU into a fair, observable one — plus an [Open WebUI](https://openwebui.com) filter that shows every user exactly what is happening with their request. It can also share the GPUs with ComfyUI: image jobs stand in the same queue as the chat requests, one *image slot* per ComfyUI instance.

```
Open WebUI ──(filter inlet: tag x_owui_tag)──▶ Alpaka :11435 ──▶ Ollama :11436
    ▲                                              │
    └──── filter ticker: GET /proxy/status ◀───────┘
Continue.dev / Claude Code / other clients ─────▶ Alpaka :11435 ──▶ Ollama :11436
Image client (ComfyUI pipe) ──(image slot)──────▶ Alpaka :11435
    └──── renders on the ComfyUI instance the slot names (one per GPU)
```

## Why

Ollama serves requests as they come in. With several people (and several tools) sharing one machine, this means model thrashing, long silent waits and no way to tell *why* nothing happens. Alpaka adds:

- **Strict serialisation** — exactly one generation request reaches Ollama at a time.
- **A scheduling strategy** — tool-call follow-up rounds first, then long waiters, then affinity to the currently loaded model (with a fairness cap), then arrival order.
- **A status endpoint** — queue positions, the request being served, phases (loading / dispatched / thinking / responding), finish reasons, and a rolling event list.
- **Per-request logging** — one file per exchange with the full request and the raw response stream.
- **GPU sharing with ComfyUI** — an image client asks for an *image slot* and waits in the same queue. Chat and image work never run at the same time, several ComfyUI instances (one per GPU) render in parallel, and with the *clean handover* each side finds the VRAM emptied by the other. See [Sharing the GPU with ComfyUI](#sharing-the-gpu-with-comfyui).
- **Open WebUI status line** — the companion filter shows the user "1 running and 2 waiting requests ahead of yours (1 of them a helper task)", "model is loading", "request dispatched, waiting for the first token", "the model is thinking", "tool is running", "up next — Open WebUI is still generating the chat title", and a final "done after 42 s". It also detects aborts and the stop button reliably.

Towards Ollama the proxy only *observes*: requests are forwarded unchanged (apart from removing its private marker fields), responses are streamed through byte for byte, and nothing about ordering or content depends on heuristics. It acts on its own in two places only, both part of the GPU sharing: the clean handover (off by default) and the interrupt after an image slot has expired.

## Components

| File | What it is |
|---|---|
| `alpaka_ollama_log_proxy.py` | The proxy. Python 3, standard library only. |
| `ollama-status.py` | Open WebUI filter function ("Ollama Status"). Needs `aiohttp` (already present in Open WebUI). |
| `.env.example` | Template for the local settings file `.env` (ports, ComfyUI instances, logging …), see [Local settings](#local-settings-env). |
| `alpaka.ico` | Project icon (multi-size Windows icon), e.g. for shortcuts or a launcher. |
| `assets/alpaka.png` | Icon master (1024 px PNG); source of the `.ico`, used in this README. |
| `tests/` | Simulation tests: `run_tests.py` runs the real proxy against a fake Ollama and two fake ComfyUI instances (`fakes.py`), see [Development](#development). |

Both source files carry their complete changelog in the file header.

The image slots are used by a separate project, the ComfyUI workflows pipe for Open WebUI (`comfyui_workflows.py`). Any other client can use them through the same endpoints.

> **Note on language:** code, comments, logs and the event list are English. The status messages the filter shows inside the Open WebUI chat are deliberately **German** — they are the only user-facing strings and were written for a German-speaking household. Translating them is a matter of editing the `MSG_*` constants and `TASK_LABELS`/`_queue_text()` in the filter.

## Requirements

- Python 3.10 or newer on the machine that runs Ollama (tested on Windows; nothing in the code is Windows-specific).
- Ollama (any recent version).
- Open WebUI (for the status filter; the proxy alone works with any Ollama client).
- Optional: one or more ComfyUI instances and a client that asks for image slots (for the GPU sharing).

## Installation

### 1. Move Ollama to a local-only port

The proxy expects Ollama on `127.0.0.1:11436`. This does two things at once: it frees the default port 11434 (so any client that still talks to Ollama directly fails immediately and reveals itself) and it makes Ollama unreachable from the network.

Set the environment variable, for the user that runs Ollama:

```
OLLAMA_HOST=127.0.0.1:11436
```
Then quit and restart Ollama, or... (please read on)

**Important for the Ollama desktop app:** open the Ollama settings (tray icon → Settings) and make sure **"Expose Ollama to the network" is switched off**. While that switch is on, the app binds Ollama to all interfaces on port 11434 and silently ignores `OLLAMA_HOST` — even after a reboot. Then quit and restart Ollama.

Verify (PowerShell):

```powershell
Get-NetTCPConnection -State Listen | Where-Object {$_.LocalPort -in 11434,11435,11436} | Format-Table LocalAddress, LocalPort
```

You want to see `127.0.0.1 : 11436` (Ollama) and, after the next step, `127.0.0.1 : 11435` (Alpaka) — and no 11434.

Side note: the `ollama` command-line tool reads the same variable and will talk to 11436 directly, i.e. past the queue. That is fine for `ollama ps` / `ollama pull`; if you want `ollama run` to queue too, set `OLLAMA_HOST=127.0.0.1:11435` in that shell only.

### 2. Start the proxy

```
python alpaka_ollama_log_proxy.py
```

It listens on `127.0.0.1:11435`, forwards to `127.0.0.1:11436`, writes one log file per request into `proxy-logs/` next to the script, and keeps a service log `alpaka.log` (start-ups, shutdowns, start failures). Stop with Ctrl+C. Everything that differs on your machine goes into a `.env` file next to the script, see [Local settings](#local-settings-env).

### 3. Point Open WebUI at the proxy and install the filter

- In Open WebUI, set the Ollama base URL to `http://host.docker.internal:11435` (Docker Desktop) or the equivalent host address for your setup.
- Admin → Functions → create a new function, paste the content of `ollama-status.py`, save, enable it globally (or per model).
- Check the filter's valves: `proxy_url` must reach the proxy *from inside the container* (default `http://host.docker.internal:11435`).

### 4. Point other clients at the proxy

Continue.dev, Claude Code (`ollama launch claude`), scripts — anything that spoke to `http://localhost:11434` now speaks to `http://localhost:11435`. No other change needed; the proxy passes `/api/tags`, `/api/ps`, `/api/pull`, embeddings and everything else straight through.

### 5. Optional: let ComfyUI share the queue

List your ComfyUI instances in `.env` (`ALPAKA_COMFY_1_NAME`, `ALPAKA_COMFY_1_URL`, …, see the next section), restart the proxy and point the image client at it (in the ComfyUI pipe: the valves `use_alpaka_proxy` and `proxy_url`). What happens then is described under [Sharing the GPU with ComfyUI](#sharing-the-gpu-with-comfyui).

## Local settings (`.env`)

The constants at the top of `alpaka_ollama_log_proxy.py` are the built-in defaults. Do not edit them for your own machine: put local values into a file named `.env` next to the script. `.env` is listed in `.gitignore`, so the script stays identical to the repository and your setup never ends up in a commit.

Copy `.env.example` to `.env`, remove the `#` in front of the lines you need and adjust the values:

```
ALPAKA_COMFY_1_NAME=GPU 0
ALPAKA_COMFY_1_URL=http://127.0.0.1:8188
ALPAKA_COMFY_1_CLIENT_URL=http://host.docker.internal:8188
ALPAKA_CLEAN_HANDOVER=on
```

- One `KEY=VALUE` per line. A line starting with `#` is a comment (no comments behind a value). Quotes around a value are optional, backslashes are taken literally.
- The file is read once at start-up: restart the proxy after a change. The first lines of the start-up output (and the `START` line in `alpaka.log`) name what was applied.
- Precedence: environment variable > `.env` > built-in default.
- Invalid or unknown lines are reported at start-up (console and `alpaka.log`) and ignored; the default stays in force.
- UTF-8 (with or without BOM) and UTF-16 are both read, so a file written by Windows PowerShell works too.

| Key | Default | Meaning |
|---|---|---|
| `ALPAKA_LISTEN_HOST`, `ALPAKA_LISTEN_PORT` | `127.0.0.1`, `11435` | Where the proxy listens |
| `ALPAKA_UPSTREAM_HOST`, `ALPAKA_UPSTREAM_PORT` | `127.0.0.1`, `11436` | Where Ollama listens |
| `ALPAKA_COMFY_<n>_NAME`, `ALPAKA_COMFY_<n>_URL`, `ALPAKA_COMFY_<n>_CLIENT_URL` | none | ComfyUI instances for the GPU slots, numbered in order of preference (`<n>` = 1, 2, …; the first free one gets the next image job). `URL` is the address as seen from the proxy, `CLIENT_URL` the address as seen from the client that renders, e.g. a pipe inside the Open WebUI container (default: `URL`). Without any instance the proxy offers one anonymous image slot. |
| `ALPAKA_COMFY_URL` | empty | Legacy: a single unnamed instance, used only if no numbered instance is set |
| `ALPAKA_COMFY_CHECK_TIMEOUT`, `ALPAKA_COMFY_RECHECK` | `3`, `5` | Seconds for one reachability probe, and how long an "offline" verdict is trusted while an image request waits |
| `ALPAKA_CLEAN_HANDOVER` | `off` | First-start default of the clean handover: `off`, `on` or `custom`. The mode is switchable at runtime (`GET`/`POST /proxy/handover`) and then persists in `alpaka_settings.json`, which takes precedence |
| `ALPAKA_CLEAN_HANDOVER_FREE_COMFY`, `ALPAKA_CLEAN_HANDOVER_UNLOAD_OLLAMA` | `true`, `true` | The two directions in `custom` mode |
| `ALPAKA_LOG_REQUESTS` | `true` | Per-request logs on or off |
| `ALPAKA_LOG_DIR`, `ALPAKA_SERVICE_LOG` | `proxy-logs`, `alpaka.log` | Where the logs go; relative paths count from the script's folder |
| `ALPAKA_FAIRNESS_MAX_STREAK`, `ALPAKA_FAIRNESS_MAX_WAIT` | `5`, `120` | Fairness cap (identical models in a row) and wait-time guarantee (seconds), see [Scheduling strategy](#scheduling-strategy) |
| `ALPAKA_LEASE_TTL` | `30` | Seconds without heartbeat until an image slot expires |

## Endpoints of the proxy

Everything under `/proxy/` is answered by Alpaka itself; every other path goes to Ollama.

| Endpoint | What it does |
|---|---|
| `GET /proxy/status` | Queue, running work, ComfyUI instances, events: [The status endpoint](#the-status-endpoint) |
| `POST /proxy/acquire`, `POST /proxy/heartbeat`, `POST /proxy/release` | Ask for an image slot, keep it, give it back: [The image slot](#the-image-slot) |
| `GET /proxy/comfy` | Probe all ComfyUI instances now: [Several ComfyUI instances](#several-comfyui-instances) |
| `GET /proxy/handover`, `POST /proxy/handover` | Show or set the clean handover: [Clean handover](#clean-handover) |
| `POST /proxy/kill-tasks`, `POST /proxy/unload` | Clean-up: [Admin endpoints](#admin-endpoints) |
| `/api/chat`, `/api/generate`, `/v1/chat/completions`, `/v1/completions` | Passed on to Ollama through the queue, one at a time |
| any other path | Passed on to Ollama at once |

None of the `/proxy/` endpoints asks for a password. The proxy listens on `127.0.0.1` by default; if you set `ALPAKA_LISTEN_HOST` to a network address, everybody who reaches the port can use them.

## The status endpoint

`GET http://127.0.0.1:11435/proxy/status` returns JSON:

| Field | Meaning |
|---|---|
| `timestamp`, `total_active` | Time of the snapshot (Unix seconds) and the number of requests running at Ollama right now |
| `models` | Per busy model: `active`, `state` (`loading` / `dispatched` / `thinking` / `responding`), `busy_seconds` |
| `loaded_models` | Models currently loaded in Ollama (from a 2 s cache of `/api/ps`) |
| `inflight` | The request currently being served: `qid`, `model`, `tag`, `task`, `kind`, `label`, `since_seconds` (while image slots run: the oldest of them, see `slots`) |
| `slots` | Running image slots, oldest first (v5.5): `qid`, `tag`, `label`, `instance`, `state` (`granting` / `running`), `since_seconds`, and since v5.6 `jobs_total` / `jobs_done` – size and progress of the holder's series, if the client reports them (`null` otherwise). Slots of one series share their `tag` |
| `comfy` | The configured ComfyUI instances (v5.5): `name`, `url`, `online` as last known, `checked_seconds_ago`, `busy`, `label`, `tag` |
| `queue` | Waiting requests in predicted order: `position`, `model`, `tag`, `task`, `kind` (`image` for slot requests), `label`, `jobs_total` (v5.6, image entries), `waited_seconds`, `guaranteed`, `continuation` |
| `recent_finished` | Last 20 finished calls, newest first: `qid`, `tag`, `model`, `reason` (`done` / `tool_calls` / `aborted` / `error` / `killed` / `lease_expired`), `truncated`, `time` |
| `last_truncated` | Most recent truncated response, if any |
| `events` | Rolling event list (80 lines), e.g. `#118 enqueued (tag b82a…)`, `#118 dispatched to Ollama (active now 1, loading)`, `phase -> thinking`, `#118 request end (tool call, active now 0)` |

Handy one-liner (PowerShell):

```powershell
(Invoke-RestMethod http://127.0.0.1:11435/proxy/status).events
```

## Scheduling strategy

When the previous request finishes, the dispatcher picks the next one in this order:

1. **Continuations** — requests whose last message has role `tool` (a follow-up round of a running tool call). Absolute priority, so a multi-step tool run is never interrupted.
2. **Guaranteed** — entries that have waited 120 s, or that were promoted by the fairness cap.
3. **Affinity** — entries for the model that was served last, to avoid reloading. After 5 identical models in a row while others wait, the oldest *non-task* entry of another model is promoted to *guaranteed*.
4. **Arrival order.**

Waiting entries whose client has already disconnected (e.g. the user pressed stop while queued) are purged every few seconds; they never occupy a position or influence the fairness decisions.

Open WebUI helper tasks (title, tags, follow-up questions …) are detected from their prompt and labelled in the status. Their base order is deliberately *not* changed, but they are exempt from both promotions (wait-time guarantee and fairness cap) — a four-word title generation never forces a model switch; it simply runs whenever its model is loaded anyway, or when its turn comes naturally.

## Sharing the GPU with ComfyUI

Chat models and image models want the same VRAM. Alpaka therefore lets an image client stand in the same queue as the chat requests. The GPUs are either in *chat mode* (exactly one Ollama request, as always) or in *image mode* (up to one image job per ComfyUI instance), never both, because a chat model may spread over all cards.

The client is whatever submits jobs to ComfyUI, for example the ComfyUI workflows pipe for Open WebUI. Alpaka does not pass the job on: it hands out the permission to render (an *image slot*), and the client talks to ComfyUI itself. ComfyUI work that does not ask for a slot, such as a job started in the ComfyUI window, is invisible to the proxy.

### The image slot

| Step | Request | Answer |
|---|---|---|
| Ask | `POST /proxy/acquire` with `{"label": "…", "tag": "…", "multi": true}` | Blocks until it is the request's turn and an instance is free, then `{"slot_id": "…", "lease_ttl": 30, "instance": "GPU 0", "comfy_url": "http://…"}` |
| Keep | `POST /proxy/heartbeat` with `{"slot_id": "…"}`, well within `lease_ttl` seconds | `{"ok": true}`, or `{"ok": false, "reason": "unknown"}` if the slot no longer exists |
| Give back | `POST /proxy/release` with `{"slot_id": "…"}` | `{"ok": true}` (for an unknown slot too, then with `"note": "unknown"`) |

All fields of the acquire body are optional:

| Field | Meaning |
|---|---|
| `label` | Shown in the status and in the events (up to 80 characters) |
| `tag` | Ties the slot to a chat, like the tag of the status filter. Slots with the same tag count as one series |
| `multi` | `true`: the client renders on the instance named in the answer. Without it the request always gets the first instance, see [Several ComfyUI instances](#several-comfyui-instances) |
| `jobs_total`, `jobs_done` | Size and progress of the holder's series (v5.6), also accepted by the heartbeat. Display only: the status passes them on, so that whoever waits can be told how many images are still to come |

- **Waiting is unbounded.** The open connection is the sign of life: a client that closes it leaves the queue.
- **Order.** A slot request queues as the pseudo-model `comfyui` and follows the [scheduling strategy](#scheduling-strategy) like any other entry. An image request that is next starts at once if an instance is free, also next to a running image job. A chat request that is next waits until all image slots are given back, and it is *held*: no later image request overtakes it (helper tasks are not held).
- **Lease.** A slot without a heartbeat for `ALPAKA_LEASE_TTL` seconds expires. It is released with the finish reason `lease_expired`, and the proxy sends `POST /interrupt` to the ComfyUI instance of that slot, so that an orphaned job does not render against a queue that has moved on.
- **LLM calls of the slot holder.** A chat or generate request that carries `"x_owui_slot": "<slot_id>"` of a live slot (at the top level or inside `options`) is forwarded at once instead of queueing, because its sender already holds the GPU, for example to translate a prompt before rendering. The marker is removed before the request reaches Ollama. Several holders take turns, so Ollama still sees one generation at a time. A marker of a slot that no longer exists is ignored, and the request queues normally.

### Several ComfyUI instances

With one ComfyUI instance per GPU, image jobs render in parallel. List the instances in `.env`, numbered in order of preference; the first free one gets the next image job, so give the fastest card number 1:

```
ALPAKA_COMFY_1_NAME=GPU 0
ALPAKA_COMFY_1_URL=http://127.0.0.1:8188
ALPAKA_COMFY_1_CLIENT_URL=http://host.docker.internal:8188
ALPAKA_COMFY_2_NAME=GPU 1
ALPAKA_COMFY_2_URL=http://127.0.0.1:8189
ALPAKA_COMFY_2_CLIENT_URL=http://host.docker.internal:8189
```

- **Opt-in.** Only requests with `"multi": true` are spread over the instances. The answer names the instance (`instance`) and its address as seen from the client (`comfy_url`, the `CLIENT_URL` from `.env`). A client that does not send the field always gets instance 1, unchecked, as before v5.5.
- **Reachability is checked on demand, nothing is polled.** An instance is probed (`GET /system_stats`) at the moment it is about to be assigned, again every `ALPAKA_COMFY_RECHECK` seconds while an image request waits, and when somebody asks: `GET /proxy/comfy` probes all instances now and returns `{"instances": […]}` with the fields of `comfy` in the status. An instance that does not answer is skipped, so instances may come and go while the proxy runs.
- **No instance answers:** if none is busy either, the acquire is refused at once with HTTP 503 and `{"error": "no ComfyUI instance reachable", "instances": […]}` instead of waiting.
- **No instance configured:** the proxy offers one anonymous image slot, as before v5.5. Nothing is probed, freed or interrupted then, and the answer carries neither `instance` nor `comfy_url`.

### Clean handover

When the GPU changes sides, the models of the other side are usually still in VRAM. Alpaka can free the *other* side's VRAM right before it is needed, never between two jobs of the same kind:

- **Before a chat request that follows image work:** `POST /free` (unload models, free memory) goes to every ComfyUI instance that has rendered since its last `/free`, to all of them in parallel. There is one attempt per image phase, so an instance that is down does not slow down every chat that follows. This direction needs configured instances.
- **Before the first image slot of an image phase:** all loaded Ollama models are unloaded (`keep_alive: 0`). A second slot next to a running one does not unload again.

The mode is `off` (default), `on` (both directions) or `custom` (the two switches `free_comfy` and `unload_ollama` decide). The `ALPAKA_CLEAN_HANDOVER…` lines in `.env` are only the defaults for the first start. At runtime:

- `GET /proxy/handover` shows the state: `{"mode": "on", "free_comfy": true, "unload_ollama": true, "effective": {"free_comfy": true, "unload_ollama": true}}`.
- `POST /proxy/handover` sets it, with `{"mode": "off"}`, `"on"` or `"custom"`, and/or with `{"free_comfy": false}` / `{"unload_ollama": false}`. Setting a switch without a mode selects `custom`. The state is saved in `alpaka_settings.json` next to the script and takes precedence over `.env` at the next start.

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:11435/proxy/handover -ContentType 'application/json' -Body '{"mode":"on"}'
```

The ComfyUI pipe offers the same switches as chat commands for admins (`--handover`).

### Admin endpoints

- `POST /proxy/kill-tasks` closes the upstream connections of all running tracked requests; they end with the finish reason `killed`. Ollama cancels a streaming generation when its connection closes, a `stream: false` request may only notice once it has finished computing. Image slots are not touched. Answer: `{"ok": true, "killed": [{"qid": …, "model": …, "tag": …}]}`.
- `POST /proxy/unload` sends `keep_alive: 0` for all loaded models, or with `{"model": "<part of the name>"}` for the one model whose name contains that text (no match: HTTP 404 with the loaded models, several matches: HTTP 400 with the candidates). Running work is not aborted: the unload waits behind it inside Ollama, so kill first if the memory is needed now.

## Logs and privacy

`proxy-logs/` contains **every prompt and every response in full** — including other people's chats if the machine is shared. Treat that directory like a database dump: it is in `.gitignore`, keep it out of backups you share, and prune it. The same goes for a log folder you configure yourself with `ALPAKA_LOG_DIR`: only the default location is ignored by Git. Set `ALPAKA_LOG_REQUESTS=false` in `.env` if you do not want request logs at all (the status endpoint and event list keep working).

## Known limitations

- A client abort during the pure model-loading phase (before Ollama has sent a single byte) is only noticed with the first chunk.
- `/v1/*` (OpenAI-compatible) paths are queued and logged, but have no phase detection and no `tool_calls` finish reason.
- The filter polls every 1.5 s; tool pauses shorter than that are not shown.
- Task classification relies on Open WebUI's default task prompt templates (`### Task:` …). Custom templates fall back to a generic "task" label.
- The port move keeps Ollama off the network; it does not stop a *local* process from talking to 11436 directly.
- Ollama's Anthropic-compatible `/v1/messages` path is passed through untracked and untested.
- While image slots are held, chat requests wait. A client that keeps its slots for a whole series (the ComfyUI pipe does) makes a chat request wait until the series is finished; the status carries the progress of the series (`jobs_total` / `jobs_done`), so the wait text can say how many images are still to come.
- The proxy only knows about ComfyUI work that asked for a slot. `online` in the status is the last known state of an instance, not a live check.

## Development

Written with AI assistance (Claude by Anthropic). Design decisions,
testing against the live setup and integration are the author's; the
code was reviewed and is maintained by the author.

Simulation tests (Python standard library only):

```
python tests/run_tests.py alpaka_ollama_log_proxy.py
```

They start a fake Ollama (11436), two fake ComfyUI instances (8189, 8190) and the proxy itself (11435) from a temporary copy with its own `.env`. The simulation needs these four ports, so it only runs while nothing else listens on them (stop Alpaka and Ollama, and ComfyUI if it uses 8189 or 8190). It never talks to a real installation.

## License

MIT — see [LICENSE](LICENSE).

The project talks to Ollama and Open WebUI through their public HTTP and
plugin interfaces only and contains no code from either project.