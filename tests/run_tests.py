"""Simulation tests for the Alpaka proxy v5.5/v5.6 (two ComfyUI
instances, local settings file, progress of a series in the status).

Usage: python3 run_tests.py /path/to/alpaka_ollama_log_proxy.py
Starts a fake Ollama (11436), two fake ComfyUI instances (8189, 8190)
and the proxy itself (11435) from a temporary copy. The proxy gets its
settings the way a real installation does: through a .env
file next to the copy.
"""
import os
import http.client
import json
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

from fakes import FakeComfy, FakeOllama

BASE = ("127.0.0.1", 11435)
LEASE = 6
RESULTS = []


def req(method, path, body=None, timeout=60):
    conn = http.client.HTTPConnection(*BASE, timeout=timeout)
    payload = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    conn.request(method, path, body=payload, headers=headers)
    r = conn.getresponse()
    data = r.read()
    conn.close()
    try:
        return r.status, json.loads(data)
    except Exception:
        return r.status, data.decode(errors="replace")


def status():
    return req("GET", "/proxy/status")[1]


def events():
    return status()["events"]


class Acq(threading.Thread):
    """A slot request in its own thread (POST /proxy/acquire blocks until
    the slot is granted). Two requests started right after each other
    reach the proxy in either order, and the one that arrives first gets
    the first free instance and the earlier place in the queue. A test
    that relies on the order therefore waits for the first request -
    granted() once it has its slot, queued() while it has to wait -
    before it starts the next one."""

    def __init__(self, label, multi, tag=None, **extra):
        super().__init__(daemon=True)
        self.body = {"label": label, "tag": tag or label}
        if multi:
            self.body["multi"] = True
        self.body.update(extra)     # v5.6: jobs_total / jobs_done
        self.status = None
        self.data = None
        self.t_done = None
        self.start()

    def run(self):
        try:
            self.status, self.data = req("POST", "/proxy/acquire", self.body, timeout=120)
        except Exception as e:
            self.status, self.data = -1, repr(e)
        self.t_done = time.time()

    def granted(self, wait=3.0):
        self.join(wait)
        return self.status == 200 and isinstance(self.data, dict) and "slot_id" in self.data

    def queued(self, wait=3.0):
        """True once the request shows up in the proxy's queue."""
        label = self.body["label"]
        return wait_until(lambda: any(e.get("label") == label for e in status()["queue"]), wait)

    @property
    def sid(self):
        return self.data["slot_id"]

    @property
    def inst(self):
        return self.data.get("instance")


def release(a):
    return req("POST", "/proxy/release", {"slot_id": a.sid})


class Chat(threading.Thread):
    def __init__(self, model, seconds=0.4, tag=None, slot=None, path="/api/chat", content="hello"):
        super().__init__(daemon=True)
        self.model = model
        self.path = path
        body = {"model": model, "stream": True, "options": {"fake_seconds": seconds}}
        if path == "/api/chat":
            body["messages"] = [{"role": "user", "content": content}]
        else:
            body["prompt"] = content
        if tag:
            body["x_owui_tag"] = tag
        if slot:
            body["x_owui_slot"] = slot
        self.body = body
        self.status = None
        self.t_first = None
        self.t_end = None
        self.text = b""
        self.start()

    def run(self):
        try:
            conn = http.client.HTTPConnection(*BASE, timeout=120)
            conn.request("POST", self.path, body=json.dumps(self.body).encode(),
                         headers={"Content-Type": "application/json"})
            r = conn.getresponse()
            self.status = r.status
            while True:
                chunk = r.read1(65536)
                if not chunk:
                    break
                if self.t_first is None:
                    self.t_first = time.time()
                self.text += chunk
            conn.close()
        except Exception as e:
            self.status = -1
            self.text = repr(e).encode()
        self.t_end = time.time()

    @property
    def started(self):
        return self.t_first is not None

    @property
    def done(self):
        return self.t_end is not None


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("  PASS  " if cond else "  FAIL  ") + name + (f"   [{detail}]" if detail and not cond else ""))


def wait_until(fn, timeout=10.0, step=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if fn():
            return True
        time.sleep(step)
    return fn()


def idle():
    st = status()
    return not st["queue"] and not st["slots"] and st["inflight"] is None


def start_proxy(src: Path, env=None, environ=None, base=BASE,
                patches=None, encoding="utf-8"):
    """Copy the proxy into a fresh folder and start it there.
    env      lines of the .env file next to the copy (None = no file)
    environ  extra environment variables of the process
    base     address the proxy is expected to listen on"""
    tmp = Path(tempfile.mkdtemp(prefix="alpaka_test_"))
    code = src.read_text(encoding="utf-8")
    for old, new in (COMMON if patches is None else patches).items():
        assert code.count(old) == 1, f"patch target not unique: {old!r} ({code.count(old)})"
        code = code.replace(old, new)
    target = tmp / "alpaka_ollama_log_proxy.py"
    target.write_text(code, encoding="utf-8")
    if env is not None:
        (tmp / ".env").write_text("\n".join(env) + "\n", encoding=encoding)
    out = open(tmp / "stdout.txt", "w")
    penv = {k: v for k, v in os.environ.items() if not k.upper().startswith("ALPAKA_")}
    penv.update(environ or {})
    proc = subprocess.Popen([sys.executable, "-u", str(target)], cwd=tmp,
                            stdout=out, stderr=subprocess.STDOUT, env=penv)
    ok = False
    for _ in range(100):
        try:
            socket.create_connection(base, timeout=0.2).close()
            ok = True
            break
        except OSError:
            time.sleep(0.1)
    if not ok:
        raise RuntimeError("proxy did not start: " + (tmp / "stdout.txt").read_text())
    return proc, tmp


def stop_proxy(proc):
    proc.terminate()
    try:
        proc.wait(5)
    except Exception:
        proc.kill()
    time.sleep(0.3)


# The watchdog cycle is not a setting -> patched in the copy
COMMON = {
    "SLOT_WATCH_INTERVAL = 2.0 ": "SLOT_WATCH_INTERVAL = 0.5 ",
}

# .env of the standard test installation
ENV_LEASE = [f"ALPAKA_LEASE_TTL={LEASE}"]
ENV_TWO = ENV_LEASE + [
    "# two instances, fastest first",
    "ALPAKA_COMFY_1_NAME=RTX 5070 Ti",
    "ALPAKA_COMFY_1_URL=http://127.0.0.1:8189",
    "ALPAKA_COMFY_1_CLIENT_URL=http://host.docker.internal:8189",
    "ALPAKA_COMFY_2_NAME=RTX 5060 Ti",
    "ALPAKA_COMFY_2_URL=http://127.0.0.1:8190",
    "ALPAKA_COMFY_2_CLIENT_URL=http://host.docker.internal:8190",
]


# ----------------------------------------------------------------- tests

def t_legacy(ollama, c0, c1):
    print("T1 legacy client (no multi): behaves like v5.4, always instance 1")
    probes0 = c0.count("GET", "/system_stats")
    a1 = Acq("L1", multi=False)
    check("legacy acquire granted", a1.granted())
    check("legacy gets first instance", a1.inst == "RTX 5070 Ti", str(a1.data))
    check("answer carries client url", a1.data.get("comfy_url") == "http://host.docker.internal:8189", str(a1.data))
    check("answer keeps lease_ttl", a1.data.get("lease_ttl") == LEASE)
    check("legacy is not probed", c0.count("GET", "/system_stats") == probes0)
    a2 = Acq("L2", multi=False)
    time.sleep(1.2)
    check("second legacy acquire waits although instance 2 is free", a2.status is None)
    st = status()
    check("status: inflight shows image slot (compat)", (st["inflight"] or {}).get("kind") == "image", str(st["inflight"]))
    check("status: one slot, one waiting image entry",
          len(st["slots"]) == 1 and len(st["queue"]) == 1 and st["queue"][0]["kind"] == "image", str(st["slots"]))
    release(a1)
    check("second legacy granted after release", a2.granted())
    check("second legacy also on first instance", a2.inst == "RTX 5070 Ti")
    release(a2)
    check("idle after T1", wait_until(idle))


def t_multi_parallel(ollama, c0, c1):
    print("T2 multi clients: two image slots in parallel, third waits")
    ollama.loaded.add("chatmodel")
    n_unload = len(ollama.unloads)
    m1 = Acq("M1", multi=True)
    check("m1 granted", m1.granted())
    check("m1 on preferred instance", m1.inst == "RTX 5070 Ti", str(m1.data))
    check("Ollama unloaded when the image phase begins", "chatmodel" not in ollama.loaded and len(ollama.unloads) == n_unload + 1)
    ollama.loaded.add("translator")           # as if m1's translation loaded it
    n_unload = len(ollama.unloads)
    m2 = Acq("M2", multi=True)
    check("m2 granted in parallel", m2.granted())
    check("m2 on second instance", m2.inst == "RTX 5060 Ti" and m2.data.get("comfy_url") == "http://host.docker.internal:8190", str(m2.data))
    check("no second Ollama unload for the parallel slot", len(ollama.unloads) == n_unload and "translator" in ollama.loaded)
    m3 = Acq("M3", multi=True)
    time.sleep(1.0)
    check("m3 waits (both instances busy)", m3.status is None)
    st = status()
    check("status: two slots running", len(st["slots"]) == 2 and all(s["state"] == "running" for s in st["slots"]), str(st["slots"]))
    check("status: comfy list shows both busy", [c["busy"] for c in st["comfy"]] == [True, True], str(st["comfy"]))
    check("status: comfy online true after probe", [c["online"] for c in st["comfy"]] == [True, True], str(st["comfy"]))
    check("status: inflight compat = oldest slot", st["inflight"]["label"] == "M1" and st["inflight"]["kind"] == "image", str(st["inflight"]))
    release(m1)
    check("m3 granted after m1 release", m3.granted())
    check("m3 on the freed first instance", m3.inst == "RTX 5070 Ti")
    check("m3 (not first of phase) does not unload", len(ollama.unloads) == n_unload)
    release(m2)
    release(m3)
    check("idle after T2", wait_until(idle))
    ollama.loaded.clear()


def t_chat_hold(ollama, c0, c1):
    print("T3 chat is exclusive and held: no further image slot once a chat is next")
    m1 = Acq("H1", multi=True)
    m1.granted()                               # H1 first: it gets instance 1
    m2 = Acq("H2", multi=True)
    check("two slots granted", m1.granted() and m2.granted())
    free0, free1 = c0.count("POST", "/free"), c1.count("POST", "/free")
    x = Chat("llama", seconds=0.6, tag="chatX")
    time.sleep(0.8)
    check("chat waits while image slots run", not x.started)
    check("event: chat held", any("next in line -> no further image slot" in e for e in events()))
    m4 = Acq("H4", multi=True)
    time.sleep(0.5)
    release(m1)                                # instance 1 free again
    time.sleep(1.5)
    check("later image request is NOT admitted while the chat is next", m4.status is None)
    check("chat still waits for the last slot", not x.started)
    st = status()
    q = st["queue"]
    check("status: chat predicted before the image request",
          len(q) == 2 and q[0]["model"] == "llama" and q[1]["kind"] == "image", str(q))
    release(m2)
    check("chat runs after all slots are released", wait_until(lambda: x.done, 6) and x.status == 200)
    check("/free went to BOTH instances before the chat",
          c0.count("POST", "/free") == free0 + 1 and c1.count("POST", "/free") == free1 + 1,
          f"{c0.count('POST', '/free') - free0}/{c1.count('POST', '/free') - free1}")
    last_free = max(c[2] for c in (c0.calls + c1.calls) if c[0] == "POST" and c[1] == "/free")
    check("/free happened before the chat's first token", last_free <= x.t_first)
    check("image request granted after the chat", m4.granted(5) and m4.t_done >= x.t_end - 0.05)
    check("Ollama unloaded again for the new image phase", "llama" not in ollama.loaded)
    release(m4)
    check("idle after T3", wait_until(idle))
    # no /free without image work in between
    f0 = c0.count("POST", "/free")
    y = Chat("llama", seconds=0.2)
    wait_until(lambda: y.done, 5)
    z = Chat("llama", seconds=0.2)
    wait_until(lambda: z.done, 5)
    check("/free once per image session (first chat only)", c0.count("POST", "/free") == f0 + 1,
          str(c0.count("POST", "/free") - f0))
    ollama.loaded.clear()


def t_task_not_held(ollama, c0, c1):
    print("T4 helper task waiting behind image work is not held")
    m1 = Acq("K1", multi=True)
    check("m1 granted", m1.granted())
    t = Chat("llama", seconds=0.2, content="### Task:\nGenerate a concise title for this chat.")
    time.sleep(0.8)
    check("task waits", not t.started)
    m2 = Acq("K2", multi=True)
    check("image request overtakes the helper task (affinity, no hold)", m2.granted())
    check("task still waiting", not t.started)
    release(m1)
    release(m2)
    check("task runs when image work is done", wait_until(lambda: t.done, 6) and t.status == 200)
    check("idle after T4", wait_until(idle))
    ollama.loaded.clear()


def t_offline(ollama, c0, c1):
    print("T5 instances offline: skip, refuse, on-demand check")
    c0.stop()
    t0 = time.time()
    m1 = Acq("O1", multi=True)
    check("multi request skips the offline instance", m1.granted(8) and m1.inst == "RTX 5060 Ti", str(m1.data))
    check("skipping was quick", time.time() - t0 < 5, f"{time.time() - t0:.1f}s")
    check("event: instance not reachable", any("instance RTX 5070 Ti NOT reachable" in e for e in events()))
    st = status()
    check("status: online false/true with age", st["comfy"][0]["online"] is False and st["comfy"][1]["online"] is True
          and st["comfy"][0]["checked_seconds_ago"] is not None, str(st["comfy"]))
    release(m1)
    c1.stop()
    t0 = time.time()
    m2 = Acq("O2", multi=True)
    m2.join(8)
    check("no instance reachable -> HTTP 503 at once", m2.status == 503 and time.time() - t0 < 5, f"{m2.status} {m2.data}")
    check("503 names the reason and the instances", isinstance(m2.data, dict) and "no ComfyUI instance reachable" in m2.data.get("error", "")
          and len(m2.data.get("instances", [])) == 2, str(m2.data))
    check("refusal recorded as error", any(f["model"] == "comfyui" and f["reason"] == "error" for f in status()["recent_finished"]))
    lg = Acq("O3", multi=False)
    check("legacy request is still granted unprobed (v5.4 behaviour)", lg.granted() and lg.inst == "RTX 5070 Ti")
    release(lg)
    code, data = req("GET", "/proxy/comfy")
    check("GET /proxy/comfy: both offline", code == 200 and [i["online"] for i in data["instances"]] == [False, False], str(data))
    c0.start()
    code, data = req("GET", "/proxy/comfy")
    check("GET /proxy/comfy: fresh result after restart", [i["online"] for i in data["instances"]] == [True, False], str(data))
    check("event: instance reachable again", any("instance RTX 5070 Ti reachable" in e for e in events()))
    check("idle after T5", wait_until(idle))


def t_comes_back(ollama, c0, c1):
    print("T6 instance comes back while an image request waits (c1 is offline at start)")
    m1 = Acq("B1", multi=True)
    check("m1 on instance 1", m1.granted() and m1.inst == "RTX 5070 Ti", str(m1.data))
    m2 = Acq("B2", multi=True)
    time.sleep(1.5)
    check("m2 waits (one busy, one offline)", m2.status is None)
    c1.start()
    t0 = time.time()
    check("m2 granted once the instance is back", m2.granted(12) and m2.inst == "RTX 5060 Ti", str(m2.data))
    print(f"        picked up after {time.time() - t0:.1f} s")
    release(m1)
    release(m2)
    check("idle after T6", wait_until(idle))


def t_passthrough(ollama, c0, c1):
    print("T7 slot pass-through (translation) is serialised; stale marker queues")
    m1 = Acq("P1", multi=True)
    m1.granted()
    m2 = Acq("P2", multi=True)
    check("two slots granted", m1.granted() and m2.granted())
    ollama.max_active = 0
    t0 = time.time()
    a = Chat("translator", seconds=0.6, slot=m1.sid, path="/api/generate")
    b = Chat("translator", seconds=0.6, slot=m2.sid, path="/api/generate")
    check("both pass-through requests answered", wait_until(lambda: a.done and b.done, 8) and a.status == 200 and b.status == 200)
    check("they ran one after another", ollama.max_active == 1 and time.time() - t0 >= 1.15,
          f"max_active={ollama.max_active} dur={time.time() - t0:.2f}")
    s = Chat("translator", seconds=0.2, slot="deadbeef0000", path="/api/generate")
    time.sleep(0.8)
    check("stale marker does not bypass", not s.started)
    release(m1)
    release(m2)
    check("stale-marker request runs as a normal queue entry", wait_until(lambda: s.done, 6) and s.status == 200)
    check("idle after T7", wait_until(idle))
    ollama.loaded.clear()


def t_lease(ollama, c0, c1):
    print(f"T8 lease expiry ({LEASE} s) interrupts only the instance of that slot")
    m1 = Acq("E1", multi=True)
    m1.granted()                               # E1 first: it gets instance 1
    m2 = Acq("E2", multi=True)
    check("two slots granted", m1.granted() and m2.granted()
          and (m1.inst, m2.inst) == ("RTX 5070 Ti", "RTX 5060 Ti"), f"{m1.data} {m2.data}")
    i0, i1 = c0.count("POST", "/interrupt"), c1.count("POST", "/interrupt")
    end = time.time() + LEASE + 2.5
    while time.time() < end:
        code, hb = req("POST", "/proxy/heartbeat", {"slot_id": m2.sid})
        time.sleep(1.0)
    check("heartbeat keeps m2 alive", hb.get("ok") is True)
    code, hb1 = req("POST", "/proxy/heartbeat", {"slot_id": m1.sid})
    check("m1 expired (heartbeat unknown)", hb1.get("ok") is False, str(hb1))
    check("/interrupt only at instance 1", c0.count("POST", "/interrupt") == i0 + 1 and c1.count("POST", "/interrupt") == i1,
          f"{c0.count('POST', '/interrupt') - i0}/{c1.count('POST', '/interrupt') - i1}")
    st = status()
    check("status: one slot left, lease_expired recorded",
          len(st["slots"]) == 1 and any(f["reason"] == "lease_expired" for f in st["recent_finished"]))
    m3 = Acq("E3", multi=True)
    check("freed instance is usable again", m3.granted() and m3.inst == "RTX 5070 Ti")
    release(m2)
    release(m3)
    code, rel = release(m1)
    check("late release of the expired slot is harmless", rel.get("note") == "unknown")
    check("idle after T8", wait_until(idle))


def t_abort_waiting(ollama, c0, c1):
    print("T9 client leaves while waiting for a slot")
    m1 = Acq("A1", multi=True)
    m1.granted()
    m2 = Acq("A2", multi=True)
    check("two slots granted", m1.granted() and m2.granted())
    body = json.dumps({"label": "A3", "tag": "A3", "multi": True}).encode()
    s = socket.create_connection(BASE)
    s.sendall(b"POST /proxy/acquire HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
              + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
    check("request is queued", wait_until(lambda: len(status()["queue"]) == 1, 3))
    s.close()
    check("entry purged after the client left", wait_until(lambda: len(status()["queue"]) == 0, 8))
    release(m1)
    release(m2)
    check("idle after T9", wait_until(idle))


def t_chat_regression(ollama, c0, c1):
    print("T10 chat queue regression: one at a time, kill-tasks, unload")
    ollama.max_active = 0
    chats = [Chat("llama", 0.4, tag="r1"), Chat("qwen", 0.4, tag="r2"), Chat("llama", 0.4, tag="r3")]
    check("three chats finish", wait_until(lambda: all(c.done for c in chats), 10) and all(c.status == 200 for c in chats))
    check("strictly one generation at a time", ollama.max_active == 1, str(ollama.max_active))
    fin = [f for f in status()["recent_finished"] if f["tag"] in ("r1", "r2", "r3")]
    check("finish reasons recorded as done", len(fin) == 3 and all(f["reason"] == "done" for f in fin), str(fin))
    k = Chat("llama", 5.0, tag="kill")
    wait_until(lambda: k.started, 5)
    code, data = req("POST", "/proxy/kill-tasks", {})
    check("kill-tasks ends the running chat", code == 200 and len(data["killed"]) == 1 and wait_until(lambda: k.done, 5))
    check("finish reason killed", any(f["tag"] == "kill" and f["reason"] == "killed" for f in status()["recent_finished"]))
    wait_until(lambda: ollama.active == 0, 8)
    ollama.loaded.update({"llama", "qwen"})
    code, data = req("POST", "/proxy/unload", {})
    check("unload evicts all models", code == 200 and data["ok"] and not ollama.loaded, str(data))
    code, data = req("GET", "/proxy/handover")
    check("handover endpoint unchanged", code == 200 and data["mode"] == "on" and data["effective"] == {"free_comfy": True, "unload_ollama": True}, str(data))
    check("idle after T10", wait_until(idle))


def t_mixed(ollama, c0, c1):
    print("T11 legacy and multi clients side by side")
    lg = Acq("X1", multi=False)
    check("legacy on instance 1", lg.granted() and lg.inst == "RTX 5070 Ti")
    mu = Acq("X2", multi=True)
    check("multi takes instance 2 next to the legacy slot", mu.granted() and mu.inst == "RTX 5060 Ti")
    release(lg)
    release(mu)
    check("idle after T11", wait_until(idle))


def t_progress(ollama, c0, c1):
    print("T15 progress of a series in the status (v5.6)")

    def beat(a, **fields):
        return req("POST", "/proxy/heartbeat", {"slot_id": a.sid, **fields})

    def slot(tag_or_label):
        return next(sl for sl in status()["slots"] if sl["label"] == tag_or_label)

    s1 = Acq("S1", multi=True, tag="series", jobs_total=10, jobs_done=0)
    s1.granted()
    s2 = Acq("S2", multi=True, tag="series", jobs_total=10, jobs_done=0)
    check("both slots of the series granted", s1.granted() and s2.granted())
    st = status()
    check("slots show size and progress from the acquire",
          [(sl["jobs_total"], sl["jobs_done"]) for sl in st["slots"]] == [(10, 0), (10, 0)], str(st["slots"]))
    check("both slots carry the same tag", {sl["tag"] for sl in st["slots"]} == {"series"})
    check("heartbeat with progress is accepted", beat(s1, jobs_total=10, jobs_done=3)[1].get("ok") is True)
    check("status follows the heartbeat", (slot("S1")["jobs_total"], slot("S1")["jobs_done"]) == (10, 3), str(slot("S1")))
    check("the other slot keeps its own numbers", slot("S2")["jobs_done"] == 0)
    beat(s1)
    check("heartbeat without numbers leaves them", slot("S1")["jobs_done"] == 3)
    beat(s1, jobs_done="vier", jobs_total=-2)
    check("invalid numbers are ignored", (slot("S1")["jobs_total"], slot("S1")["jobs_done"]) == (10, 3), str(slot("S1")))
    beat(s1, jobs_done=True)
    check("a boolean is not a number", slot("S1")["jobs_done"] == 3)
    w1 = Acq("W1", multi=True, tag="waiting", jobs_total=6, jobs_done=0)
    w1.queued()                                # W1 waits in front of W2
    w2 = Acq("W2", multi=True, tag="plain")
    time.sleep(0.6)
    q = {e["label"]: e for e in status()["queue"]}
    check("waiting series shows its size", q.get("W1", {}).get("jobs_total") == 6, str(q))
    check("waiting job without numbers shows null", "W2" in q and q["W2"]["jobs_total"] is None, str(q))
    release(s1)
    check("waiting series gets the freed slot", w1.granted())
    check("its slot carries the numbers from the acquire",
          (slot("W1")["jobs_total"], slot("W1")["jobs_done"]) == (6, 0), str(status()["slots"]))
    release(s2)
    check("plain job granted", w2.granted())
    check("a slot without numbers shows null",
          (slot("W2")["jobs_total"], slot("W2")["jobs_done"]) == (None, None), str(slot("W2")))
    check("heartbeat of a client without numbers still works", beat(w2)[1].get("ok") is True)
    release(w1)
    release(w2)
    check("idle after T15", wait_until(idle))


def t_stress(ollama, c0, c1):
    print("T13 stress: 45 mixed requests, chat and image work never overlap")
    import random
    rnd = random.Random(7)
    holds = []            # (t_grant, t_release, instance)
    lock = threading.Lock()
    threads = []
    violations = []
    stop = threading.Event()

    def watcher():
        while not stop.is_set():
            st = status()
            infl = st["inflight"]
            if infl and infl.get("kind") != "image" and st["slots"]:
                violations.append(("chat inflight with slots", infl, st["slots"]))
            names = [s_["instance"] for s_ in st["slots"]]
            if len(names) != len(set(names)):
                violations.append(("two slots on one instance", names))
            time.sleep(0.05)

    def image_job(i, multi):
        a = Acq(f"S{i}", multi=multi)
        a.join(90)
        if a.status != 200:
            violations.append(("acquire failed", i, a.status, a.data))
            return
        t0 = time.time()
        if rnd.random() < 0.5:
            tr = Chat("translator", seconds=0.1, slot=a.sid, path="/api/generate")
            tr.join(30)
            if tr.status != 200:
                violations.append(("pass-through failed", i, tr.status))
        time.sleep(rnd.uniform(0.1, 0.5))
        release(a)
        with lock:
            holds.append((t0, time.time(), a.inst))

    def chat_job(i):
        c = Chat(rnd.choice(["llama", "qwen"]), seconds=rnd.uniform(0.1, 0.4), tag=f"sc{i}")
        c.join(90)
        if c.status != 200:
            violations.append(("chat failed", i, c.status))

    w = threading.Thread(target=watcher, daemon=True)
    w.start()
    n_calls = len(ollama.calls)
    for i in range(45):
        r = rnd.random()
        if r < 0.45:
            t = threading.Thread(target=image_job, args=(i, True), daemon=True)
        elif r < 0.6:
            t = threading.Thread(target=image_job, args=(i, False), daemon=True)
        else:
            t = threading.Thread(target=chat_job, args=(i,), daemon=True)
        t.start()
        threads.append(t)
        time.sleep(rnd.uniform(0.0, 0.25))
    for t in threads:
        t.join(120)
    stop.set()
    w.join(2)
    check("all 45 requests finished", all(not t.is_alive() for t in threads))
    check("no invariant violations seen in the status", not violations, str(violations[:3]))
    # chat generations (not pass-through) must not overlap slot holds
    chats = [c for c in ollama.calls[n_calls:] if c[1] != "translator"]
    overlap = 0
    for (_, _, c0_, c1_) in chats:
        for (h0, h1, _) in holds:
            if min(c1_, h1) - max(c0_, h0) > 0.05:
                overlap += 1
    check("no chat generation overlapped an image slot", overlap == 0, f"{overlap} overlaps, {len(chats)} chats, {len(holds)} holds")
    per = {}
    for (h0, h1, inst) in holds:
        per.setdefault(inst, []).append((h0, h1))
    both = sum(1 for (a0, a1) in per.get("RTX 5070 Ti", []) for (b0, b1) in per.get("RTX 5060 Ti", [])
               if min(a1, b1) - max(a0, b0) > 0.05)
    print(f"        {len(chats)} chats, {len(holds)} image jobs "
          f"({len(per.get('RTX 5070 Ti', []))} on instance 1, {len(per.get('RTX 5060 Ti', []))} on instance 2), "
          f"{both} parallel pairs")
    check("image jobs really ran in parallel on both instances", both > 0)
    same = 0
    for inst, lst in per.items():
        lst.sort()
        for (a, b) in zip(lst, lst[1:]):
            if a[1] - b[0] > 0.05:
                same += 1
    check("never two image jobs on the same instance at once", same == 0, str(same))
    check("idle after T13", wait_until(idle, 15))
    ollama.loaded.clear()


def run_main(src):
    ollama = FakeOllama()
    c0 = FakeComfy(8189, "fake 5070")
    c1 = FakeComfy(8190, "fake 5060")
    proc, tmp = start_proxy(src, ENV_TWO)
    try:
        print((tmp / "stdout.txt").read_text())
        req("POST", "/proxy/handover", {"mode": "on"})
        st = status()
        check("fresh start: comfy list present, never probed", [c["online"] for c in st["comfy"]] == [None, None]
              and [c["name"] for c in st["comfy"]] == ["RTX 5070 Ti", "RTX 5060 Ti"], str(st["comfy"]))
        time.sleep(1.0)
        check("no polling while idle", c0.count("GET", "/system_stats") == 0 and c1.count("GET", "/system_stats") == 0)
        for t in (t_legacy, t_multi_parallel, t_chat_hold, t_task_not_held, t_offline,
                  t_comes_back, t_passthrough, t_lease, t_abort_waiting,
                  t_chat_regression, t_mixed, t_progress, t_stress):
            try:
                t(ollama, c0, c1)
            except Exception:
                traceback.print_exc()
                check(f"{t.__name__} crashed", False, traceback.format_exc()[-300:])
        probes = c0.count("GET", "/system_stats") + c1.count("GET", "/system_stats")
        time.sleep(6)
        check("no probes while idle at the end",
              c0.count("GET", "/system_stats") + c1.count("GET", "/system_stats") == probes)
        print("\n--- last events ---")
        for e in events()[-25:]:
            print("   ", e)
    finally:
        stop_proxy(proc)
        c0.stop()
        c1.stop()
        ollama.server.shutdown()
        ollama.server.server_close()
    return tmp


def run_legacy_configs(src):
    print("\nT12 configuration fallbacks")
    ollama = FakeOllama()
    c0 = FakeComfy(8189, "fake")
    # (a) COMFY_INSTANCES empty, COMFY_URL set -> one instance "comfyui"
    proc, tmp = start_proxy(src, ENV_LEASE + ["ALPAKA_COMFY_URL=http://127.0.0.1:8189"])
    try:
        req("POST", "/proxy/handover", {"mode": "on"})
        a = Acq("C1", multi=True)
        check("COMFY_URL fallback: slot granted", a.granted())
        check("COMFY_URL fallback: instance named, no client url", a.inst == "comfyui" and "comfy_url" not in a.data, str(a.data))
        b = Acq("C2", multi=True)
        time.sleep(1.0)
        check("COMFY_URL fallback: only one slot", b.status is None)
        release(a)
        check("second granted after release", b.granted())
        release(b)
        f = c0.count("POST", "/free")
        ch = Chat("llama", 0.2)
        wait_until(lambda: ch.done, 5)
        check("COMFY_URL fallback: /free before the chat", c0.count("POST", "/free") == f + 1)
        check("status comfy lists the single instance", [c["name"] for c in status()["comfy"]] == ["comfyui"])
    finally:
        stop_proxy(proc)
    # (b) nothing configured -> one anonymous slot
    proc, tmp = start_proxy(src, ENV_LEASE)
    try:
        print((tmp / "stdout.txt").read_text())
        a = Acq("N1", multi=False)
        check("no instance configured: slot granted", a.granted())
        check("answer has only slot_id and lease_ttl", set(a.data) == {"slot_id", "lease_ttl"}, str(a.data))
        b = Acq("N2", multi=True)
        time.sleep(1.0)
        check("no instance configured: one anonymous slot", b.status is None)
        st = status()
        check("status comfy empty, slot listed", st["comfy"] == [] and len(st["slots"]) == 1, str(st["slots"]))
        release(a)
        check("second granted after release", b.granted())
        release(b)
        ch = Chat("llama", 0.2)
        check("chat runs afterwards", wait_until(lambda: ch.done, 5) and ch.status == 200)
        code, data = req("POST", "/proxy/handover", {"mode": "on"})
        check("handover note about missing instance", "no ComfyUI instance" in (data.get("note") or ""), str(data))
        code, data = req("GET", "/proxy/comfy")
        check("GET /proxy/comfy with nothing configured", code == 200 and data == {"instances": []}, str(data))
    finally:
        stop_proxy(proc)
        c0.stop()
        ollama.server.shutdown()
        ollama.server.server_close()


def run_local_settings(src):
    print("\nT14 local settings (.env)")
    out = lambda tmp: (tmp / "stdout.txt").read_text()

    # (a) no .env at all -> built-in defaults, no instance, logs next to the script
    ollama = FakeOllama()
    proc, tmp = start_proxy(src, env=None)
    try:
        text = out(tmp)
        check("no .env: start-up says so", "no .env next to the script -> built-in defaults" in text, text[:400])
        check("no .env: no ComfyUI instance", status()["comfy"] == [] and "none configured" in text)
        check("no .env: handover off", req("GET", "/proxy/handover")[1].get("mode") == "off")
        ch = Chat("llama", 0.2)
        check("no .env: chat works", wait_until(lambda: ch.done, 5) and ch.status == 200)
        check("no .env: request log in proxy-logs", wait_until(lambda: len(list((tmp / "proxy-logs").glob("*.log"))) == 1, 3))
        check("service log names the settings source",
              "settings: no .env next to the script" in (tmp / "alpaka.log").read_text())
    finally:
        stop_proxy(proc)

    # (b) a messy but valid file: UTF-16 with BOM (Windows PowerShell 5),
    #     quotes, comments, blank lines, lower-case key, plus mistakes
    c0 = FakeComfy(8189, "fake")
    c1 = FakeComfy(8190, "fake")
    env = [
        "# my machine", "",
        "ALPAKA_COMFY_2_NAME = 'Zweite Karte'",
        "ALPAKA_COMFY_2_URL=http://127.0.0.1:8190/",
        'ALPAKA_COMFY_1_NAME="Erste Karte"',
        "ALPAKA_COMFY_1_URL = http://127.0.0.1:8189",
        "ALPAKA_COMFY_1_CLIENT_URL=http://host.docker.internal:8189",
        "ALPAKA_COMFY_3_NAME=ohne Adresse",
        "ALPAKA_COMFY_4_URL=https://127.0.0.1:8191",
        "alpaka_clean_handover=ON",
        "ALPAKA_LEASE_TTL=6",
        "ALPAKA_LOG_DIR=meine logs/anfragen",
        "ALPAKA_LISTEN_PORT=99999",
        "ALPAKA_LOG_REQUESTS=vielleicht",
        "ALPAKA_COMFY_RECHECK=2,5",
        "ALPAKA_TYPO=1",
        "LISTEN_HOST=0.0.0.0",
        "this is not a setting",
    ]
    proc, tmp = start_proxy(src, env, encoding="utf-16")
    try:
        text = out(tmp)
        st = status()
        check("UTF-16 .env is read", ".env found, applied:" in text, text[:500])
        check("instances in numbered order, names unquoted",
              [c["name"] for c in st["comfy"]] == ["Erste Karte", "Zweite Karte"], str(st["comfy"]))
        check("status shows the client urls: own one for 1, instance url without trailing slash for 2",
              [c["url"] for c in st["comfy"]] == ["http://host.docker.internal:8189", "http://127.0.0.1:8190"], str(st["comfy"]))
        check("lower-case key accepted: handover on from .env",
              req("GET", "/proxy/handover")[1].get("mode") == "on")
        for needle, name in (
            ("ALPAKA_COMFY_3_URL is missing -> instance 3 ignored", "instance without URL reported"),
            ("expected http://host:port -> instance 4 ignored", "https instance URL reported"),
            ("ALPAKA_LISTEN_PORT='99999' (.env): expected a port between 1 and 65535", "invalid port reported"),
            ("ALPAKA_LOG_REQUESTS='vielleicht' (.env): expected true or false", "invalid switch reported"),
            ("ALPAKA_TYPO (.env) is not a known setting -> ignored", "unknown key reported"),
            (".env: LISTEN_HOST ignored (settings start with ALPAKA_)", "key without prefix reported"),
            (".env line 18 ignored (expected KEY=VALUE)", "broken line reported with its number"),
        ):
            check(name, needle in text, text[:900])
        check("warnings also in the service log",
              "WARNING settings: ALPAKA_TYPO" in (tmp / "alpaka.log").read_text())
        check("invalid port -> default port stays (proxy answers on 11435)", isinstance(st.get("events"), list))
        a = Acq("S1", multi=True)
        a.granted()
        b = Acq("S2", multi=True)
        check("slots on both configured instances", a.granted() and b.granted()
              and {a.inst, b.inst} == {"Erste Karte", "Zweite Karte"}, f"{a.data} {b.data}")
        check("client urls: own one for 1, instance url for 2",
              {a.data.get("comfy_url"), b.data.get("comfy_url")}
              == {"http://host.docker.internal:8189", "http://127.0.0.1:8190"}, f"{a.data} {b.data}")
        check("lease from .env", a.data.get("lease_ttl") == 6, str(a.data))
        release(a)
        release(b)
        ch = Chat("llama", 0.2)
        check("chat works", wait_until(lambda: ch.done, 5) and ch.status == 200)
        check("relative log dir (with a space) below the script folder",
              wait_until(lambda: len(list((tmp / "meine logs" / "anfragen").glob("*.log"))) >= 1, 3)
              and not (tmp / "proxy-logs").exists())
        check("clean handover from .env: /free at both instances",
              c0.count("POST", "/free") == 1 and c1.count("POST", "/free") == 1,
              f"{c0.count('POST', '/free')} {c1.count('POST', '/free')}")
    finally:
        stop_proxy(proc)
        ollama.server.shutdown()
        ollama.server.server_close()

    # (c) ports from .env, the environment overrides .env, logging off
    ollama2 = FakeOllama(11446)
    env = ["ALPAKA_LISTEN_PORT=11445", "ALPAKA_UPSTREAM_PORT=11446",
           "ALPAKA_COMFY_1_NAME=aus der Datei", "ALPAKA_COMFY_1_URL=http://127.0.0.1:8189",
           "ALPAKA_LOG_REQUESTS=true", "ALPAKA_SERVICE_LOG=dienst.log"]
    environ = {"ALPAKA_COMFY_1_NAME": "aus der Umgebung", "ALPAKA_LOG_REQUESTS": "false",
               "ALPAKA_LEASE_TTL": "7"}
    proc, tmp = start_proxy(src, env, environ=environ, base=("127.0.0.1", 11445))
    global BASE
    old_base = BASE
    BASE = ("127.0.0.1", 11445)
    try:
        text = out(tmp)
        st = status()
        check("listen port from .env", isinstance(st.get("events"), list) and "http://127.0.0.1:11445 -> http://127.0.0.1:11446" in text)
        check("environment beats .env (instance name)", [c["name"] for c in st["comfy"]] == ["aus der Umgebung"], str(st["comfy"]))
        a = Acq("E1", multi=True)
        check("environment-only value applied (lease 7)", a.granted() and a.data.get("lease_ttl") == 7, str(a.data))
        release(a)
        calls = len(ollama2.calls)
        ch = Chat("llama", 0.2)
        check("upstream port from .env: chat answered by the other Ollama",
              wait_until(lambda: ch.done, 5) and ch.status == 200
              and wait_until(lambda: len(ollama2.calls) == calls + 1, 2), str(ollama2.calls))
        time.sleep(0.5)
        check("environment beats .env (logging off): no request log", not (tmp / "proxy-logs").exists())
        check("service log at the configured place", (tmp / "dienst.log").exists() and not (tmp / "alpaka.log").exists())
    finally:
        BASE = old_base
        stop_proxy(proc)
        c0.stop()
        c1.stop()
        ollama2.server.shutdown()
        ollama2.server.server_close()

    # (d) the shipped template: every line is a comment, and every key in it is known
    example = src.with_name(".env.example")
    if example.exists():
        lines = [l for l in example.read_text(encoding="utf-8").splitlines() if l.strip()]
        check(".env.example: only comment lines", all(l.startswith("#") for l in lines))
        active = [l[1:] for l in lines if l.startswith("#ALPAKA_")]
        ollama3 = FakeOllama()
        proc, tmp = start_proxy(src, [l for l in active if not l.endswith("=")])
        try:
            text = out(tmp)
            check(".env.example with all lines switched on: no warning", "WARNING" not in text.replace(
                "WARNING: CLEAN_HANDOVER", ""), text[:900])
            check(".env.example: both example instances listed",
                  [c["name"] for c in status()["comfy"]] == ["GPU 0", "GPU 1"])
        finally:
            stop_proxy(proc)
            ollama3.server.shutdown()
            ollama3.server.server_close()
    else:
        print("  (.env.example not next to the proxy file -> template check skipped)")


if __name__ == "__main__":
    src = Path(sys.argv[1]).resolve()
    tmp = run_main(src)
    run_legacy_configs(src)
    run_local_settings(src)
    failed = [r for r in RESULTS if not r[1]]
    print(f"\n{len(RESULTS) - len(failed)} of {len(RESULTS)} checks passed")
    for name, _, detail in failed:
        print("FAILED:", name, "|", detail)
    sys.exit(1 if failed else 0)
