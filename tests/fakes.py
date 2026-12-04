"""Fake Ollama and fake ComfyUI servers for testing the Alpaka proxy."""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeOllama:
    def __init__(self, port=11436):
        self.port = port
        self.loaded = set()
        self.lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.calls = []          # (kind, model, t_start, t_end)
        self.unloads = []        # (model, t)
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def _json(self, obj, status=200):
                data = json.dumps(obj).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if self.path.startswith("/api/ps"):
                    with outer.lock:
                        models = [{"name": m, "model": m} for m in sorted(outer.loaded)]
                    self._json({"models": models})
                else:
                    self._json({"ok": True})

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n) or b"{}")
                model = body.get("model")
                if body.get("keep_alive") == 0 and not body.get("prompt") \
                        and not body.get("messages"):
                    with outer.lock:
                        outer.loaded.discard(model)
                        outer.unloads.append((model, time.time()))
                    self._json({"model": model, "done": True,
                                "done_reason": "unload"})
                    return
                seconds = float((body.get("options") or {}).get("fake_seconds", 0.3))
                t0 = time.time()
                with outer.lock:
                    outer.loaded.add(model)
                    outer.active += 1
                    outer.max_active = max(outer.max_active, outer.active)
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/x-ndjson")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    steps = max(1, int(seconds / 0.1))
                    for i in range(steps):
                        time.sleep(seconds / steps)
                        if self.path.startswith("/api/chat"):
                            line = {"model": model, "message": {"role": "assistant", "content": f"w{i} "}, "done": False}
                        else:
                            line = {"model": model, "response": f"w{i} ", "done": False}
                        self.wfile.write((json.dumps(line) + "\n").encode())
                        self.wfile.flush()
                    self.wfile.write((json.dumps({"model": model, "done": True, "done_reason": "stop"}) + "\n").encode())
                    self.wfile.flush()
                except Exception:
                    pass
                finally:
                    with outer.lock:
                        outer.active -= 1
                        outer.calls.append((self.path, model, t0, time.time()))
                    self.close_connection = True

        self.server = ThreadingHTTPServer(("127.0.0.1", port), H)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


class FakeComfy:
    def __init__(self, port, name):
        self.port = port
        self.name = name
        self.calls = []          # (method, path, t)
        self.server = None
        self.slow = 0.0          # artificial answer delay
        self.start()

    def start(self):
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def _json(self, obj, status=200):
                data = json.dumps(obj).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if outer.slow:
                    time.sleep(outer.slow)
                outer.calls.append(("GET", self.path, time.time()))
                self._json({"system": {"argv": []}, "devices": [{"name": outer.name}]})

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                outer.calls.append(("POST", self.path, time.time(), raw.decode()))
                self._json({})

        self.server = ThreadingHTTPServer(("127.0.0.1", self.port), H)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def stop(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            self.server = None

    def count(self, method, path):
        return sum(1 for c in self.calls if c[0] == method and c[1] == path)
