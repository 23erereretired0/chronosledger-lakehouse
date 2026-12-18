"""ChronosLedger live demo website.

  .venv\\Scripts\\python web\\app.py        -> opens http://127.0.0.1:8765

Drop the Olist CSVs (files you skip come from data/raw), press "Run all proofs" and the page shows
the five hackathon proofs live against Azure. Standard library only. It listens on 127.0.0.1 only:
it acts with your az login, so it must never be reachable from the network.
"""
import http.server
import json
import pathlib
import shutil
import sys
import threading
import time
import urllib.parse
import webbrowser

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import demo  # noqa: E402

PORT = 8765
STEPS = ["input", "iac", "transition", "idempotency", "quarantine", "pruning"]
MAX_UPLOAD = 1 << 30  # 1 GB
LOCK = threading.Lock()
UPLOADED = {}  # entity -> {"file", "rows", "mb"} for this server session
STATE = {}


def reset_state() -> None:
    STATE.clear()
    STATE.update(running=False, started=None, finished=None, log=[],
                 steps={k: {"status": "waiting", "data": {}, "error": None, "started": None, "finished": None}
                        for k in STEPS})


def log(text: str) -> None:
    line = f"{time.strftime('%H:%M:%S')}  {demo.clean(text)}"
    print(line, flush=True)
    with LOCK:
        STATE["log"] = (STATE["log"] + [line])[-500:]


def update(key: str, status: str | None = None, error: str | None = None, **data) -> None:
    with LOCK:
        s = STATE["steps"][key]
        if status:
            s["status"] = status
            s["started" if status == "running" else "finished"] = time.time()
        if error:
            s["error"] = error
        s["data"].update(data)


def worker() -> None:
    try:
        demo.run_all(dict(UPLOADED), log, update)
    except Exception as exc:
        log(f"run stopped: {exc}")
    finally:
        with LOCK:
            STATE["running"], STATE["finished"] = False, time.time()


def environment() -> dict:
    try:
        cfg = json.loads((demo.ROOT / ".chronos.json").read_text())
        return {k: cfg.get(k) for k in ("resource_group", "function_app_name", "lake_account_name", "synapse_workspace")}
    except (OSError, ValueError):
        return {"error": "No deployment found: run python ops.py deploy first"}


ENV = environment()


class Handler(http.server.BaseHTTPRequestHandler):
    def send(self, code: int, body: bytes, kind: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, code: int, obj) -> None:
        self.send(code, json.dumps(obj, default=str).encode())

    def do_GET(self) -> None:
        if self.path in ("/", "/index.html"):
            self.send(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/state":
            with LOCK:
                snapshot = json.loads(json.dumps(STATE, default=str))
            self.send_json(200, snapshot | {"uploads": UPLOADED, "env": ENV, "now": time.time()})
        else:
            self.send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        if STATE["running"]:
            return self.send_json(409, {"error": "a run is in progress"})
        if self.path == "/api/upload":
            return self.upload()
        if self.path == "/api/run":
            reset_state()
            STATE["running"], STATE["started"] = True, time.time()
            threading.Thread(target=worker, daemon=True).start()
            return self.send_json(202, {"started": True})
        self.send_json(404, {"error": "not found"})

    def upload(self) -> None:
        """Raw file body (no multipart). The table is recognised from the CSV header, not the name."""
        name = urllib.parse.unquote(self.headers.get("X-File-Name", "file.csv"))[:200]
        size = int(self.headers.get("Content-Length") or 0)
        if not 0 < size <= MAX_UPLOAD:
            return self.send_json(400, {"error": f"{name}: empty or larger than 1 GB"})
        demo.UPLOADS.mkdir(parents=True, exist_ok=True)
        tmp, left = demo.UPLOADS / "incoming.tmp", size
        with tmp.open("wb") as out:
            while left:
                chunk = self.rfile.read(min(left, 1 << 20))
                if not chunk:
                    break
                out.write(chunk)
                left -= len(chunk)
        with tmp.open("rb") as f:
            header = f.readline().decode("utf-8-sig", errors="replace")
            lines = sum(chunk.count(b"\n") for chunk in iter(lambda: f.read(1 << 20), b""))
        entity = demo.entity_of(header)
        if not entity:
            tmp.unlink()
            return self.send_json(400, {"error": f"{name} is not an Olist orders, order_items, "
                                                 "order_payments or customers CSV (header not recognised)"})
        tmp.replace(demo.UPLOADS / f"{entity}.csv")
        UPLOADED[entity] = {"file": name, "rows": lines, "mb": round(size / 1e6, 1)}
        self.send_json(200, {"entity": entity, **UPLOADED[entity]})

    def log_message(self, *args) -> None:  # keep the console for the run log
        pass


def main() -> None:
    shutil.rmtree(demo.UPLOADS, ignore_errors=True)  # every session starts with "use data/raw"
    reset_state()
    server = http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    url = f"http://127.0.0.1:{PORT}"
    print(f"ChronosLedger demo: {url}  (Ctrl+C to stop)", flush=True)
    if "--no-browser" not in sys.argv:
        threading.Timer(1.0, webbrowser.open, [url]).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
