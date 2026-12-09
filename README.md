# Alpaka Ollama Log Proxy

<img src="assets/alpaka.png" alt="Alpaka icon" width="96" align="right">

**Alpaka** is a small, dependency-free HTTP proxy that sits in front of [Ollama](https://ollama.com) and turns a first-come-first-served GPU into a fair, observable one — plus an [Open WebUI](https://openwebui.com) filter that shows every user exactly what is happening with their request.

```
Open WebUI ──(filter inlet: tag x_owui_tag)──▶ Alpaka :11435 ──▶ Ollama :11436
    ▲                                              │
    └──── filter ticker: GET /proxy/status ◀───────┘
Continue.dev / Claude Code / other clients ─────▶ Alpaka :11435 ──▶ Ollama :11436
```

## Why

Ollama serves requests as they come in. With several people (and several tools) sharing one machine, this means model thrashing, long silent waits and no way to tell *why* nothing happens. Alpaka adds:

- **Strict serialisation** — exactly one generation request reaches Ollama at a time.
- **A scheduling strategy** — tool-call follow-up rounds first, then long waiters, then affinity to the currently loaded model (with a fairness cap), then arrival order.
- **A status endpoint** — queue positions, the request being served, phases (loading / dispatched / thinking / responding), finish reasons, and a rolling event list.
- **Per-request logging** — one file per exchange with the full request and the raw response stream.
- **Open WebUI status line** — the companion filter shows the user "1 running and 2 waiting requests ahead of yours (1 of them a helper task)", "model is loading", "request dispatched, waiting for the first token", "the model is thinking", "tool is running", "up next — Open WebUI is still generating the chat title", and a final "done after 42 s". It also detects aborts and the stop button reliably.

Everything the proxy does is *observation*: requests are forwarded unchanged (apart from removing two private marker fields), responses are streamed through byte for byte, and nothing about ordering or content depends on heuristics.

## Components

| File | What it is |
|---|---|
| `alpaka_ollama_log_proxy.py` | The proxy. Python 3, standard library only. |
| `ollama-status.py` | Open WebUI filter function ("Ollama Status"). Needs `aiohttp` (already present in Open WebUI). |
| `.env.example` | Template for the local settings file `.env` (ports, ComfyUI instances, logging …), see [Local settings](#local-settings-env). |
| `alpaka.ico` | Project icon (multi-size Windows icon), e.g. for shortcuts or a launcher. |
| `assets/alpaka.png` | Icon master (1024 px PNG); source of the `.ico`, used in this README. |

Both source files carry their complete changelog in the file header.

> **Note on language:** code, comments, logs and the event list are English. The status messages the filter shows inside the Open WebUI chat are deliberately **German** — they are the only user-facing strings and were written for a German-speaking household. Translating them is a matter of editing the `MSG_*` constants and `TASK_LABELS`/`_queue_text()` in the filter.

## Requirements

- Python 3.10 or newer on the machine that runs Ollama (tested on Windows; nothing in the code is Windows-specific).
- Ollama (any recent version).
- Open WebUI (for the status filter; the proxy alone works with any Ollama client).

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

## The status endpoint

`GET http://127.0.0.1:11435/proxy/status` returns JSON:

| Field | Meaning |
|---|---|
| `models` | Per busy model: `active`, `state` (`loading` / `dispatched` / `thinking` / `responding`), `busy_seconds` |
| `loaded_models` | Models currently loaded in Ollama (from a 2 s cache of `/api/ps`) |
| `inflight` | The request currently being served: `qid`, `model`, `tag`, `task`, `kind`, `label`, `since_seconds` (while image slots run: the oldest of them, see `slots`) |
| `slots` | Running image slots, oldest first (v5.5): `qid`, `tag`, `label`, `instance`, `state` (`granting` / `running`), `since_seconds`, and since v5.6 `jobs_total` / `jobs_done` – size and progress of the holder's series, if the client reports them (`null` otherwise). Slots of one series share their `tag` |
| `comfy` | The configured ComfyUI instances (v5.5): `name`, `url`, `online` as last known, `checked_seconds_ago`, `busy`, `label`, `tag` |
| `queue` | Waiting requests in predicted order: `position`, `model`, `tag`, `task`, `kind` (`image` for slot requests), `label`, `jobs_total` (v5.6, image entries), `waited_seconds`, `guaranteed`, `continuation` |
| `recent_finished` | Last 20 finished calls, newest first: `qid`, `tag`, `model`, `reason` (`done` / `tool_calls` / `aborted` / `error`), `truncated`, `time` |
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

## Logs and privacy

`proxy-logs/` contains **every prompt and every response in full** — including other people's chats if the machine is shared. Treat that directory like a database dump: it is in `.gitignore`, keep it out of backups you share, and prune it. The same goes for a log folder you configure yourself with `ALPAKA_LOG_DIR`: only the default location is ignored by Git. Set `ALPAKA_LOG_REQUESTS=false` in `.env` if you do not want request logs at all (the status endpoint and event list keep working).

## Known limitations

- A client abort during the pure model-loading phase (before Ollama has sent a single byte) is only noticed with the first chunk.
- `/v1/*` (OpenAI-compatible) paths are queued and logged, but have no phase detection and no `tool_calls` finish reason.
- The filter polls every 1.5 s; tool pauses shorter than that are not shown.
- Task classification relies on Open WebUI's default task prompt templates (`### Task:` …). Custom templates fall back to a generic "task" label.
- The port move keeps Ollama off the network; it does not stop a *local* process from talking to 11436 directly.
- Ollama's Anthropic-compatible `/v1/messages` path is passed through untracked and untested.

## Development

Written with AI assistance (Claude by Anthropic). Design decisions,
testing against the live setup and integration are the author's; the
code was reviewed and is maintained by the author.

## License

MIT — see [LICENSE](LICENSE).

The project talks to Ollama and Open WebUI through their public HTTP and
plugin interfaces only and contains no code from either project.