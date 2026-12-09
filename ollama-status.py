"""
title: Ollama Status
author: Wolfgang Weber (WolfgangW77 on github)
version: 0.15.0
license: MIT
description: Queue status display for the Alpaka Ollama Log Proxy (v4.7 or newer): exact queue position, continuation/guarantee hints, loading/thinking/generating phase, tool pauses, stop detection via OWUI's task registry, plain-language notes for waiting helper tasks and image jobs (Alpaka v5.3 GPU slots). Pipe models are excluded automatically. Status messages shown in the chat are in German.
requirements: aiohttp

Written with AI assistance (Claude by Anthropic); reviewed and maintained by the author.
The status messages emitted to the Open WebUI chat are deliberately German; everything else is English.

CHANGELOG
---------
v0.1.0  First version: one ticker per request, messages for
        loading/busy/generating, exclude_models valve.
v0.2.0  Pipe models excluded automatically (pipe/owned_by "function"
        in the __model__ object); exclude_models remains as a manual
        fallback.
v0.3.0  Waiting state "another model is busy", priority loading >
        busy, stream() hook (removed again in v0.4.0).
v0.4.0  Phases from proxy v3 (thinking/responding) instead of own
        chunk interpretation; no stream() hook any more; the outlet
        fallback only stops tickers of the same model.
v0.5.0  Final status "Fertig — nach X s" instead of hiding the line
        (the message history stays clickable/expandable); title/tag
        emission removed (never reaches the UI).
v0.6.0  Queue display for proxy v4: smuggled tag x_owui_tag (doubled:
        top level + options), exact position texts, guarantee suffix;
        busy logic removed (strict serialisation in the proxy).
v0.6.1  Cascade fixed: own tag before model-name fallback, the phase
        of the running request beats foreign queue entries (fixed
        "up next" during the own generation).
v0.7.0  Silent transition moment: the ticker only emits once its own
        tag has been seen in the queue (grace: after 2 polls without
        a sighting the normal cascade applies — protection against
        lost tags). The position-1 text names the foreign request
        still running, including its loading state ("Als Naechstes
        dran — eine andere Anfrage laeuft noch (Modell wird geladen)
        ...").
v0.8.0  Self-terminating ticker (proxy v4.5+ exposes "inflight" with
        the tag): the cascade is now unambiguous — tag in queue ->
        waiting text, tag in inflight -> phase, tag seen once and now
        nowhere -> "Beendet — nach X s" (done) and ticker end. Fixes
        the status that hung after an abort. Model-name fallback only
        for tags never seen (grace unchanged). outlet knows briefly
        remembered self-terminated tickers and still overwrites with
        "Fertig — nach X s" on a normal end. Known gap: an abort
        during the pure loading phase is only seen by the proxy with
        the first chunk.
v0.9.0  Finish reason instead of absence (proxy v4.6+ exposes
        "recent_finished"): with native tool use ONE chat message
        consists of several model calls with the same tag; v0.8.0
        reported "Beendet" after the first call. Now: tag gone ->
        look up the reason of the latest own call: aborted/error ->
        "Beendet — nach X s" and ticker end; tool_calls -> "Werkzeug
        wird ausgefuehrt ..." and keep listening (the follow-up round
        carries the same tag); done -> silent, outlet delivers
        "Fertig". Idle cap IDLE_MAX_SECONDS: if the tag stays gone
        longer than the limit without outlet arriving (e.g. an abort
        during a tool execution the proxy cannot see), the ticker
        reports "Beendet" and ends.
v0.10.0 Stop detection via OWUI's task registry: OWUI keeps the
        running response as a task under the chat_id (main.py:
        create_task(..., id=chat_id)); the ticker calls
        open_webui.tasks.has_active_tasks(redis, chat_id) on every
        poll. Task seen once and then gone -> "Beendet — nach X s"
        immediately. Covers a stop during a tool execution the proxy
        cannot see (previously only after the 300 s idle cap). redis
        comes from __request__.app.state (None without Redis ->
        process-local list, sufficient because the ticker runs in
        the same worker as the request). Import in try/except: if it
        fails, everything runs as in v0.9.0. Valve task_check to
        switch it off. The idle cap remains as fallback.
v0.11.0 Plain language for helper tasks (proxy v4.7+): inlet no
        longer just bails out for OWUI tasks (__metadata__["task"],
        e.g. title generation) but first puts the task marker
        "x_owui_task" with the task type into the body (doubled, like
        the tag; the proxy removes it and carries it as "task" in
        queue/inflight). The position-1 text then says "... — OWUI
        erzeugt gerade noch den Chat-Titel" (or tags/follow-ups/
        generic) instead of "... — eine andere Anfrage laeuft noch".
        The loading hint now comes from inflight+models instead of
        models alone. No ticker for tasks (unchanged), no reordering.
        Note: in practice OWUI does not run inlet filters for helper
        tasks, so the marker never arrives; task detection is done
        by the proxy heuristic since v4.8.
v0.12.0 Published together with the Alpaka Ollama Log Proxy: all
        comments, changelog entries and valve descriptions translated
        to English, license and AI-assistance notice added in the
        header. The status messages shown in the chat stay in German.
        No functional change.
v0.13.0 Honest queue text: the position text now counts the request
        currently being served as well — "Warteschlange: noch 1
        laufende und 2 wartende Anfragen vor deiner ...", "... noch 1
        laufende Anfrage vor deiner ...", "... noch 1 wartende Anfrage
        vor deiner ...". "Deine Anfrage ist als Naechstes dran ..."
        remains only for the case that nothing runs and nothing waits.
        The existing suffixes (helper-task plain text, "(Modell wird
        geladen)", guarantee note) attach unchanged. Display only —
        scheduling untouched.
v0.13.1 Two display refinements. (1) Waiting helper tasks are named:
        the queue text now separates requests from helper tasks —
        "Warteschlange: noch 1 laufende Anfrage sowie 1 wartende
        Hilfsaufgabe vor deiner Anfrage ...". A running helper task
        counts as "1 laufende Hilfsaufgabe" (the plain-text suffix
        still says which one). (2) New phase mapping "dispatched" ->
        "Anfrage zugestellt, warte auf das erste Token ..." for the
        moment between dispatch and the first streamed token; it
        stays dark until the proxy reports that state (planned for
        proxy v5.2 — older proxies simply never send it). Display
        only — scheduling untouched.
v0.13.2 Shorter queue lines. (1) Compact form as soon as more than
        one group is involved: "Warteschlange: 1 laufend, 2 wartend
        (davon 1 Hilfsaufgabe) ..." — the long form stays for the
        simple cases (only requests, or only helper tasks). (2)
        Suffix cap: the helper-task plain text and "(Modell wird
        geladen)" never appear together — while a helper task is
        running, its loading state is the least important bit of the
        line. Display only — scheduling untouched.
v0.14.0 Image jobs and visible loading phases (Alpaka v5.3+).
        (1) GPU slots of the ComfyUI pipe (queue/inflight entries
        with kind "image") are counted as their own group: long form
        for the simple cases ("Warteschlange: noch 1 laufender
        Bildauftrag vor deiner Anfrage ..."), compact form as soon as
        groups mix ("... (davon 1 Bildauftrag)"), consistent with the
        v0.13.2 rule. Older proxies never send kind — nothing
        changes there.
        (2) Suffix priority swapped: while the running model is
        loading, "(Modell wird geladen)" wins over the helper-task
        plain text; once loaded, the plain text takes over. Still
        exactly ONE suffix, the line gets no longer — but loading
        phases are never swallowed again (the v0.13.2 cap hid them
        whenever a helper task was the one running).
        Display only — scheduling untouched.
v0.15.0 Several running image jobs (Alpaka v5.5+). Alpaka can run one
        image job per ComfyUI instance at the same time and lists
        them in the new status field "slots". The queue text counts
        every one of them instead of at most one: "Warteschlange:
        noch 2 laufende Bildaufträge vor deiner Anfrage ...", compact
        form "Warteschlange: 2 laufend, 1 wartend (davon 2
        Bildaufträge) ...". Without "slots" (older proxies) the
        count comes from "inflight" as before — nothing changes
        there.
        Image series: a series of the pipe (v0.20.0) holds a slot on
        every instance until its last image, so "2 laufende
        Bildaufträge" was misleading for whoever waits behind it.
        Slots with the same tag now count as ONE series, and with
        Alpaka v5.6+ (slots[].jobs_total / jobs_done) the text says
        how many images are still to come: "Warteschlange: vor
        deiner Anfrage läuft noch eine Bildserie (noch 4 von 10
        Bildern) ...", mixed "Warteschlange: 1 laufende Bildserie
        (noch 4 Bilder) und 1 wartende Anfrage vor deiner ...". The
        number includes the images rendering right now. A waiting
        slot request of a running series is not counted again; a
        waiting series shows its size ("1 wartende Bildserie (6
        Bilder)"). Without a series every text stays as it was.
        Display only — scheduling untouched.
"""

import asyncio
import time
import uuid
from typing import Optional

import aiohttp
from pydantic import BaseModel, Field

try:  # v0.10.0: OWUI internals, optional
    from open_webui.tasks import has_active_tasks as _owui_has_active_tasks
except Exception:  # pragma: no cover
    _owui_has_active_tasks = None

TAG_FIELD = "x_owui_tag"
TASK_FIELD = "x_owui_task"

# German labels for helper tasks shown in the position-1 text
TASK_LABELS = {
    "title_generation": "erzeugt gerade noch den Chat-Titel",
    "tags_generation": "erzeugt gerade noch Chat-Schlagwörter",
    "follow_up_generation": "erzeugt gerade noch Folgefragen",
    "query_generation": "erzeugt gerade noch eine Suchanfrage",
    "autocomplete_generation": "erzeugt gerade noch eine Vervollständigung",
}

# Status messages shown in the Open WebUI chat (German by design)
MSG_LOADING = "Modell wird geladen, das dauert ein paar Sekunden ..."
MSG_THINKING = "Deine Antwort wird generiert (das Modell denkt nach) ..."
MSG_GENERATING = "Deine Antwort wird generiert ..."
MSG_DISPATCHED = "Anfrage zugestellt, warte auf das erste Token ..."
MSG_TOOL = "Werkzeug wird ausgeführt, danach geht es weiter ..."

TICKER_MAX_SECONDS = 1800
GRACE_POLLS = 2  # polls without a tag sighting before the normal
# cascade applies as fallback
FINISHED_KEEP_SECONDS = 600  # how long outlet may remember
# self-terminated tickers (start time)
IDLE_MAX_SECONDS = 300  # tag gone this long without outlet
# -> ticker reports "Beendet" (abort during a tool pause)


class Filter:
    class Valves(BaseModel):
        proxy_url: str = Field(
            default="http://host.docker.internal:11435",
            description="Base URL of the Alpaka Ollama Log Proxy (v4.7 or newer)",
        )
        poll_seconds: float = Field(
            default=1.5, description="Interval between status polls in seconds"
        )
        exclude_models: str = Field(
            default="",
            description="Manual fallback: comma-separated name fragments; "
            "matching models get no status line. Pipe models are "
            "already excluded automatically.",
        )
        task_check: bool = Field(
            default=True,
            description="Stop detection via OWUI's task registry "
            "(has_active_tasks per chat_id). Off = proxy status and "
            "idle cap only, as in v0.9.0.",
        )

    def __init__(self):
        self.valves = self.Valves()
        # key -> {"task", "model", "tag", "started"}
        self._tickers: dict = {}
        # key -> started (tickers that terminated themselves)
        self._finished: dict = {}

    # ---------- Helpers ----------

    @staticmethod
    def _is_pipe_model(model_obj) -> bool:
        if not isinstance(model_obj, dict):
            return False
        if model_obj.get("pipe"):
            return True
        if str(model_obj.get("owned_by", "")).lower() == "function":
            return True
        info = model_obj.get("info")
        if isinstance(info, dict):
            if info.get("pipe"):
                return True
            meta = info.get("meta")
            if isinstance(meta, dict) and meta.get("pipe"):
                return True
        return False

    def _excluded(self, model_name: str) -> bool:
        for part in (self.valves.exclude_models or "").split(","):
            part = part.strip().lower()
            if part and part in (model_name or "").lower():
                return True
        return False

    async def _proxy_status(self) -> Optional[dict]:
        try:
            timeout = aiohttp.ClientTimeout(total=3)
            url = f"{self.valves.proxy_url.rstrip('/')}/proxy/status"
            async with aiohttp.ClientSession(timeout=timeout) as s:
                async with s.get(url) as r:
                    if r.status != 200:
                        return None
                    return await r.json()
        except Exception:
            return None

    @staticmethod
    def _image_units(st: dict, ahead: list):
        """v0.15.0: the image work in front of a request, in units.

        Running: Alpaka v5.5+ lists ALL running image slots in "slots"
        (one per ComfyUI instance); "inflight" names only the oldest.
        Slots that share a tag belong to one request of the pipe. Such
        a unit is a SERIES if it holds several slots or reports more
        than one job (Alpaka v5.6+: jobs_total / jobs_done), otherwise
        a single image job. Older proxies: at most one job, read from
        inflight.
        Waiting: queue entries with kind "image"; one that belongs to a
        running series (its request for a further slot) is not counted
        again, one with jobs_total > 1 is a waiting series.

        Returns (run_img, run_series, wait_img, wait_series):
        run_series is a list of (left, total), wait_series a list of
        totals - None where the proxy or the pipe does not say."""

        def number(value):
            ok = isinstance(value, int) and not isinstance(value, bool)
            return value if ok and value >= 0 else None

        inflight = st.get("inflight") or {}
        slots = st.get("slots")
        run_img = 0
        run_series: list = []
        running_tags: set = set()
        if isinstance(slots, list):
            groups: dict = {}
            for i, slot in enumerate(slots):
                if not isinstance(slot, dict):
                    continue
                tag = slot.get("tag")
                groups.setdefault(tag if tag else f"#{i}", []).append(slot)
                if tag:
                    running_tags.add(tag)
            for members in groups.values():
                totals = [number(m.get("jobs_total")) for m in members]
                dones = [number(m.get("jobs_done")) for m in members]
                totals = [t for t in totals if t is not None]
                dones = [d for d in dones if d is not None]
                total = max(totals) if totals else None
                done = max(dones) if dones else None
                if len(members) > 1 or (total or 0) > 1:
                    left = total - done if (total is not None and done is not None) else None
                    run_series.append((left, total))
                else:
                    run_img += 1
        elif inflight.get("kind") == "image":
            run_img = 1

        wait_img = 0
        wait_series: list = []
        seen: set = set()
        for q in ahead:
            if q.get("kind") != "image":
                continue
            tag = q.get("tag")
            if tag and (tag in running_tags or tag in seen):
                continue  # a further slot for a unit already counted
            if tag:
                seen.add(tag)
            total = number(q.get("jobs_total"))
            if (total or 0) > 1:
                wait_series.append(total)
            else:
                wait_img += 1
        return run_img, run_series, wait_img, wait_series

    @staticmethod
    def _queue_text(mine: dict, st: dict) -> str:
        pos = int(mine.get("position") or 0)
        guaranteed = bool(mine.get("guaranteed"))
        inflight = st.get("inflight") or {}
        running_models = st.get("models") or {}
        running_is_task = bool(inflight.get("task"))
        # v0.13.1: split the entries ahead of ours into requests,
        # helper tasks (queue[].task, proxy v4.7+) and image jobs
        # (queue[].kind, proxy v5.3+).
        queue = st.get("queue") or []
        ahead = [q for q in queue if int(q.get("position") or 0) < pos]
        # v0.14.0: GPU slots of the ComfyUI pipe carry kind "image".
        # v0.15.0: several of them can run at once, and the slots of
        # one image series count as one unit (see _image_units).
        run_img, run_series, wait_img, wait_series = Filter._image_units(st, ahead)
        img_ahead = sum(1 for q in ahead if q.get("kind") == "image")
        wait_task = sum(1 for q in ahead if q.get("task") and q.get("kind") != "image")
        wait_req = len(ahead) - wait_task - img_ahead
        # A request at Ollama: chat mode and image mode exclude each
        # other, so this is 0 while image slots are running.
        inflight_is_img = inflight.get("kind") == "image"
        run_other = 1 if (not inflight_is_img and (inflight or running_models)) else 0
        if run_img or run_series:
            run_other = 0
        running = run_other + run_img + len(run_series)
        waiting_total = wait_req + wait_task + wait_img + len(wait_series)

        # v0.13.0: count the running ones too.
        if running == 0 and waiting_total == 0:
            text = "Deine Anfrage ist als Nächstes dran"
            if guaranteed:
                text += " (garantierter Platz)"
            return text + " ..."

        def group(run_here: int, wait: int, noun_sg: str, noun_pl: str, masc: bool = False):
            # masc: "der Bildauftrag" needs -er endings in the singular
            parts = []
            if run_here:
                adj = "laufender" if (masc and run_here == 1) else "laufende"
                parts.append(f"{run_here} {adj}")
            if wait:
                adj = "wartender" if (masc and wait == 1) else "wartende"
                parts.append(f"{wait} {adj}")
            if not parts:
                return None
            # the noun follows the number right in front of it
            noun = noun_pl if ((wait or run_here) > 1) else noun_sg
            return " und ".join(parts) + " " + noun

        run_plain = run_other if not running_is_task else 0
        run_task = run_other if running_is_task else 0

        if run_series or wait_series:
            # v0.15.0: an image series is in front of us. One part per
            # kind, running before waiting; the series say how many
            # images are still to come where Alpaka (v5.6+) knows it.
            def bilder(n: int) -> str:
                return f"{n} Bild" if n == 1 else f"{n} Bilder"

            lefts = [left for left, _ in run_series]
            only_one = len(run_series) == 1 and running == 1 and waiting_total == 0
            parts = []
            if len(run_series) == 1:
                left, total = run_series[0]
                detail = ""
                if left is not None and left > 0:
                    detail = (
                        f" (noch {left} von {total} Bildern)"
                        if only_one
                        else f" (noch {bilder(left)})"
                    )
                elif left is None and total:
                    detail = f" ({bilder(total)})"
                parts.append(f"1 laufende Bildserie{detail}")
            elif run_series:
                detail = ""
                if all(left is not None for left in lefts) and sum(lefts) > 0:
                    detail = f" (noch {bilder(sum(lefts))})"
                parts.append(f"{len(run_series)} laufende Bildserien{detail}")
            for g in (
                group(run_img, 0, "Bildauftrag", "Bildaufträge", masc=True),
                group(run_plain, 0, "Anfrage", "Anfragen"),
                group(run_task, 0, "Hilfsaufgabe", "Hilfsaufgaben"),
                group(0, wait_req, "Anfrage", "Anfragen"),
                group(0, wait_task, "Hilfsaufgabe", "Hilfsaufgaben"),
                group(0, wait_img, "Bildauftrag", "Bildaufträge", masc=True),
            ):
                if g:
                    parts.append(g)
            if len(wait_series) == 1:
                detail = f" ({bilder(wait_series[0])})" if wait_series[0] else ""
                parts.append(f"1 wartende Bildserie{detail}")
            elif wait_series:
                detail = ""
                if all(wait_series):
                    detail = f" ({bilder(sum(wait_series))})"
                parts.append(f"{len(wait_series)} wartende Bildserien{detail}")
            if only_one:
                text = (
                    "Warteschlange: vor deiner Anfrage läuft noch eine Bildserie"
                    + parts[0][len("1 laufende Bildserie"):]
                )
            else:
                joined = parts[0] if len(parts) == 1 else (
                    ", ".join(parts[:-1]) + " und " + parts[-1]
                )
                last = parts[-1]
                tail = (
                    "vor deiner"
                    if last.endswith(("Anfrage", "Anfragen"))
                    else "vor deiner Anfrage"
                )
                text = f"Warteschlange: {joined} {tail}"
        else:
            g_req = group(run_plain, wait_req, "Anfrage", "Anfragen")
            g_task = group(run_task, wait_task, "Hilfsaufgabe", "Hilfsaufgaben")
            g_img = group(run_img, wait_img, "Bildauftrag", "Bildaufträge", masc=True)
            groups = [g for g in (g_req, g_task, g_img) if g]
            if len(groups) > 1:
                # v0.13.2: compact form once the groups mix
                task_total = wait_task + run_task
                img_total = wait_img + run_img
                bits = []
                if running:
                    bits.append(f"{running} laufend")
                if waiting_total:
                    bits.append(f"{waiting_total} wartend")
                davon = []
                if task_total:
                    davon.append(
                        f"{task_total} Hilfsaufgabe{'n' if task_total != 1 else ''}"
                    )
                if img_total:
                    davon.append(
                        f"{img_total} Bildauftr" + ("äge" if img_total != 1 else "ag")
                    )
                text = f"Warteschlange: {', '.join(bits)}"
                if davon:
                    text += f" (davon {', '.join(davon)})"
            else:
                tail = "vor deiner" if groups[-1] is g_req else "vor deiner Anfrage"
                text = f"Warteschlange: noch {groups[0]} {tail}"

        # Suffix for the running one — exactly ONE of loading hint and
        # helper-task plain text. v0.14.0: while the model is loading,
        # the loading hint wins; once loaded, the plain text takes over
        # (the v0.13.2 cap swallowed loading phases entirely).
        if running:
            task = inflight.get("task")
            entry = running_models.get(inflight.get("model")) if inflight else None
            if entry is None and running_models:
                entry = next(iter(running_models.values()))
            loading = bool(entry) and entry.get("state") == "loading"
            if loading:
                text += " (Modell wird geladen)"
            elif task:
                label = TASK_LABELS.get(
                    task, f"erledigt gerade noch eine Hilfsaufgabe ({task})"
                )
                text += f" — OWUI {label}"
        if guaranteed:
            text += " — garantierter Platz gesichert"
        return text + " ..."

    @staticmethod
    def _phase_text(entry: Optional[dict]) -> str:
        state = (entry or {}).get("state")
        if state == "loading":
            return MSG_LOADING
        if state == "dispatched":  # v0.13.1: proxy v5.2+
            return MSG_DISPATCHED
        if state == "thinking":
            return MSG_THINKING
        return MSG_GENERATING

    def _phase_or_fallback(self, model: str, st: dict) -> Optional[str]:
        """Remainder of the cascade without an own tag: phase of the
        processing, model-name fallback in the queue, loading state."""
        entry = (st.get("models") or {}).get(model)
        if entry:
            return self._phase_text(entry)

        queue = st.get("queue") or []
        mine = next((q for q in queue if q.get("model") == model), None)
        if mine is not None:
            return self._queue_text(mine, st)

        loaded = st.get("loaded_models")
        if isinstance(loaded, list) and model and model not in loaded:
            return MSG_LOADING
        return MSG_GENERATING

    @staticmethod
    def _last_reason(tag: str, st: dict) -> Optional[str]:
        """Reason of the latest own call (recent_finished is sorted
        newest first)."""
        for f in st.get("recent_finished") or []:
            if tag and f.get("tag") == tag:
                return f.get("reason")
        return None

    def _pick_message(self, model: str, tag: str, seen_tag: bool, polls: int, st: dict):
        """Returns: (text|None, seen_tag_new, present, finished).

        present: the own tag is currently in queue or inflight
        (resets the idle counter).

        v0.9.0: 1) own tag is waiting -> queue text. 2) own tag is
        inflight -> phase of the dispatched model. 3) tag seen before,
        now nowhere -> the reason of the latest own call decides:
        aborted/error -> finished; tool_calls -> tool text, keep
        listening; done or unknown -> silent, keep listening (outlet
        or idle cap will end it). 4) never seen: silent within the
        grace period, afterwards the old cascade as fallback."""
        queue = st.get("queue") or []
        mine = next((q for q in queue if tag and q.get("tag") == tag), None)
        if mine is not None:
            return self._queue_text(mine, st), True, True, False
        inflight = st.get("inflight") or {}
        if tag and inflight.get("tag") == tag:
            entry = (st.get("models") or {}).get(inflight.get("model") or model)
            return self._phase_text(entry), True, True, False
        if seen_tag:
            reason = self._last_reason(tag, st)
            if reason in ("aborted", "error"):
                return None, True, False, True
            if reason == "tool_calls":
                return MSG_TOOL, True, False, False
            return None, True, False, False
        if polls < GRACE_POLLS:
            return None, False, False, False
        return self._phase_or_fallback(model, st), False, False, False

    async def _owui_task_alive(self, redis, chat_id: str) -> Optional[bool]:
        """v0.10.0: does OWUI still run a response task for this chat?
        None = cannot tell (sensor off/missing/error)."""
        if not self.valves.task_check or _owui_has_active_tasks is None:
            return None
        if not chat_id:
            return None
        try:
            return bool(await _owui_has_active_tasks(redis, chat_id))
        except Exception:
            return None

    async def _tick(
        self, key: str, model: str, tag: str, emitter, redis=None, chat_id: str = ""
    ):
        started = time.time()
        last = None
        seen_tag = False
        polls = 0
        gone_since = None  # since when the previously seen tag is missing
        task_seen = False  # OWUI task for this chat seen at least once
        try:
            while time.time() - started < TICKER_MAX_SECONDS:
                st = await self._proxy_status()
                if st is not None:
                    text, seen_tag, present, finished = self._pick_message(
                        model, tag, seen_tag, polls, st
                    )
                    if present:
                        gone_since = None
                    elif seen_tag:
                        gone_since = gone_since or time.time()
                        if time.time() - gone_since > IDLE_MAX_SECONDS:
                            finished = True
                    alive = await self._owui_task_alive(redis, chat_id)
                    if alive is True:
                        task_seen = True
                    elif alive is False and task_seen:
                        finished = True
                    if finished:
                        secs = max(1, int(round(time.time() - started)))
                        self._remember_finished(key, started)
                        await emitter(
                            {
                                "type": "status",
                                "data": {
                                    "description": f"Beendet — nach {secs} s",
                                    "done": True,
                                },
                            }
                        )
                        break
                    if text and text != last:
                        last = text
                        await emitter(
                            {
                                "type": "status",
                                "data": {"description": text, "done": False},
                            }
                        )
                    polls += 1
                await asyncio.sleep(self.valves.poll_seconds)
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        finally:
            self._tickers.pop(key, None)

    def _remember_finished(self, key: str, started: float):
        now = time.time()
        for k, t in list(self._finished.items()):
            if now - t > FINISHED_KEEP_SECONDS:
                self._finished.pop(k, None)
        self._finished[key] = started

    def _stop_ticker(self, key: Optional[str]) -> Optional[dict]:
        entry = self._tickers.pop(key, None) if key else None
        if entry:
            entry["task"].cancel()
        return entry

    def _stop_tickers_of_model(self, model: str) -> Optional[dict]:
        found = None
        for key, entry in list(self._tickers.items()):
            if entry.get("model") == model:
                stopped = self._stop_ticker(key)
                if found is None:
                    found = stopped
        return found

    # ---------- Hooks ----------

    async def inlet(
        self,
        body: dict,
        __event_emitter__=None,
        __metadata__=None,
        __model__=None,
        __request__=None,
    ) -> dict:
        if not __event_emitter__:
            return body
        meta = __metadata__ or {}
        model = body.get("model") or ""
        if self._is_pipe_model(__model__) or self._excluded(model):
            return body
        task = meta.get("task")
        if task:
            # v0.11.0: mark the task (no ticker) so the proxy can
            # expose it as "task" in the status.
            task = str(task)[:40]
            body[TASK_FIELD] = task
            opts = body.get("options")
            if isinstance(opts, dict):
                opts[TASK_FIELD] = task
            elif opts is None:
                body["options"] = {TASK_FIELD: task}
            return body

        # Put the smuggled tag in twice (top level + options); the proxy
        # removes both before forwarding to Ollama.
        tag = uuid.uuid4().hex[:12]
        body[TAG_FIELD] = tag
        opts = body.get("options")
        if isinstance(opts, dict):
            opts[TAG_FIELD] = tag
        elif opts is None:
            body["options"] = {TAG_FIELD: tag}

        chat_id = str(meta.get("chat_id") or "")
        redis = None
        try:
            redis = getattr(__request__.app.state, "redis", None)
        except Exception:
            redis = None

        key = str(meta.get("message_id") or meta.get("chat_id") or id(body))
        self._stop_ticker(key)
        self._tickers[key] = {
            "task": asyncio.create_task(
                self._tick(key, model, tag, __event_emitter__, redis, chat_id)
            ),
            "model": model,
            "tag": tag,
            "started": time.time(),
        }
        return body

    async def outlet(
        self,
        body: dict,
        __event_emitter__=None,
        __metadata__=None,
        __model__=None,
    ) -> dict:
        if self._is_pipe_model(__model__):
            return body
        meta = __metadata__ or {}
        if meta.get("task"):
            return body
        model = body.get("model") or ""
        key = str(meta.get("message_id") or meta.get("chat_id") or "")

        entry = self._stop_ticker(key or None)
        if entry is None and model:
            entry = self._stop_tickers_of_model(model)
        if entry is None and key:
            started = self._finished.pop(key, None)
            if started:
                entry = {"started": started}

        if __event_emitter__:
            if entry and entry.get("started"):
                secs = max(1, int(round(time.time() - entry["started"])))
                text = f"Fertig — nach {secs} s"
            else:
                text = "Fertig"
            try:
                await __event_emitter__(
                    {
                        "type": "status",
                        "data": {"description": text, "done": True},
                    }
                )
            except Exception:
                pass
        return body
