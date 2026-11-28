"""Dispatcher dashboard: state store plus a small HTTP server.

Standard library only. The page gets a JSON snapshot once a second over
server-sent events (`/events`), with `/api/snapshot` as a polling fallback.
`POST /ingest/<topic short name>` accepts messages from an HTTP output
connector when the dashboard cannot read Kafka directly.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import config, fleet
from .pipeline import STAGES

log = logging.getLogger("reeferwatch.dashboard")
WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
MIME = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
        ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml"}
RATE_WINDOW_S = 10.0
SEVERITY_ORDER = {"breach": 0, "at_risk": 1, "watch": 2, "ok": 3}


class DashboardState:
    """Thread-safe view of the pipeline output. Feed it with ingest(topic, msg)."""

    def __init__(self, mode: str, time_scale: float = 1.0, clock=time.monotonic,
                 topics: list[str] | None = None):
        """`topics` (full names) limits the pipeline panel to the topics actually
        being read, so stages that are not deployed are not drawn as idle boxes."""
        self.mode = mode
        self.time_scale = time_scale
        self._clock = clock
        self._lock = threading.Lock()
        self._short = {full: short for short, full in config.topics().items()}
        self._active = None if topics is None else {self._short.get(t, t) for t in topics}
        self._trucks: dict[str, dict] = {}
        self._trails: dict[str, deque] = {}
        self._alerts: deque = deque(maxlen=60)
        self._arrivals: dict[str, deque] = {s: deque() for s in config.TOPIC_NAMES}
        self._totals: dict[str, int] = {s: 0 for s in config.TOPIC_NAMES}
        self._last_ts = 0

    def ingest(self, topic: str, msg: dict) -> None:
        short = self._short.get(topic, topic)
        now = self._clock()
        with self._lock:
            if short in self._totals:
                self._totals[short] += 1
                arrivals = self._arrivals[short]
                arrivals.append(now)
                while arrivals and now - arrivals[0] > RATE_WINDOW_S:
                    arrivals.popleft()
            ts = msg.get("ts")
            if isinstance(ts, (int, float)):
                self._last_ts = max(self._last_ts, int(ts))
            if short == "rw.decisions":
                if msg.get("msg_type") == "shipment_state":
                    self._on_state(msg)
                elif msg.get("msg_type") == "alert":
                    self._alerts.appendleft(dict(msg, origin="Custom transform"))
            elif short in ("rw.alerts.temp", "rw.alerts.door"):
                self._alerts.appendleft(self._utility_alert(short, msg))

    def _on_state(self, msg: dict) -> None:
        truck_id = msg.get("truck_id")
        if not truck_id:
            return
        previous = self._trucks.get(truck_id)
        if previous and previous.get("shipment_id") != msg.get("shipment_id"):
            self._trails.pop(truck_id, None)
        self._trucks[truck_id] = msg
        if isinstance(msg.get("lat"), (int, float)) and isinstance(msg.get("lon"), (int, float)):
            trail = self._trails.setdefault(truck_id, deque(maxlen=240))
            point = [round(msg["lat"], 4), round(msg["lon"], 4)]
            if not trail or trail[-1] != point:
                trail.append(point)

    @staticmethod
    def _utility_alert(short: str, msg: dict) -> dict:
        """Normalise an alert from the platform's Alert utility; its exact shape may vary."""
        kind = "utility_temp" if short.endswith("temp") else "utility_door"
        title = msg.get("alert_name") or ("Cabin over limit" if kind == "utility_temp" else "Door open")
        detail = msg.get("rule") or ", ".join(
            f"{k}={v}" for k, v in msg.items() if isinstance(v, (str, int, float, bool)))[:160]
        return {"msg_type": "alert", "kind": kind, "severity": "info", "title": title,
                "truck_id": msg.get("truck_id", ""), "message": detail,
                "action": "", "ts": msg.get("ts"), "event_time": msg.get("event_time", ""),
                "origin": "Alert utility"}

    def snapshot(self) -> dict:
        now = self._clock()
        with self._lock:
            rates, totals = {}, dict(self._totals)
            for short, arrivals in self._arrivals.items():
                while arrivals and now - arrivals[0] > RATE_WINDOW_S:
                    arrivals.popleft()
                rates[short] = round(len(arrivals) / RATE_WINDOW_S, 1)
            trucks = sorted(self._trucks.values(),
                            key=lambda t: (SEVERITY_ORDER.get(t.get("status"), 9), t.get("truck_id", "")))
            stages = []
            active = self._active
            for stage in STAGES:
                if active is not None and not active.intersection(stage["outputs"]):
                    continue
                stage = dict(stage)
                if active is not None and stage["id"] == "brain" and "rw.fused" not in active:
                    stage["component"] += ": geofence, fuse, decide"
                stages.append(dict(
                    stage,
                    rate_in=round(sum(rates[t] for t in stage["inputs"]), 1),
                    rate_out=round(sum(rates[t] for t in stage["outputs"]), 1),
                    total_out=sum(totals[t] for t in stage["outputs"])))
            return {
                "mode": self.mode, "time_scale": self.time_scale, "sim_ts": self._last_ts,
                "trucks": trucks, "trails": {k: list(v) for k, v in self._trails.items()},
                "alerts": list(self._alerts), "stages": stages,
                "topics": [{"name": full, "short": short, "rate": rates[short], "total": totals[short]}
                           for short, full in config.topics().items()
                           if active is None or short in active],
            }


def _handler(state: DashboardState, stop: threading.Event):
    token = config.get("RW_INGEST_TOKEN")
    config.register_secret(token)
    zones = json.dumps({"zones": fleet.ZONES}).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # keep the console quiet
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/api/snapshot":
                self._send(200, json.dumps(state.snapshot()).encode("utf-8"), "application/json")
            elif path == "/api/zones":
                self._send(200, zones, "application/json")
            elif path == "/events":
                self._events()
            else:
                name = "index.html" if path == "/" else os.path.basename(path)
                full = os.path.join(WEB_DIR, name)
                ext = os.path.splitext(name)[1]
                if ext in MIME and os.path.isfile(full):
                    with open(full, "rb") as fh:
                        self._send(200, fh.read(), MIME[ext])
                else:
                    self._send(404, b"not found", "text/plain")

        def _events(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            try:
                while not stop.is_set():
                    data = json.dumps(state.snapshot(), separators=(",", ":"))
                    self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    stop.wait(1.0)
            except (BrokenPipeError, ConnectionError, OSError):
                pass

        def do_POST(self):
            path = self.path.split("?", 1)[0]
            if not path.startswith("/ingest/"):
                return self._send(404, b"not found", "text/plain")
            if token and self.headers.get("X-RW-Token", "") != token:
                return self._send(401, b"unauthorized", "text/plain")
            short = path[len("/ingest/"):]
            length = int(self.headers.get("Content-Length") or 0)
            if short not in config.TOPIC_NAMES or length <= 0 or length > 1_000_000:
                return self._send(400, b"bad request", "text/plain")
            try:
                payload = json.loads(self.rfile.read(length))
            except ValueError:
                return self._send(400, b"bad json", "text/plain")
            for msg in payload if isinstance(payload, list) else [payload]:
                if isinstance(msg, dict):
                    state.ingest(short, msg)
            self._send(200, b"ok", "text/plain")

    return Handler


def serve(state: DashboardState, stop: threading.Event, host: str = "127.0.0.1", port: int = 8765):
    """Start the HTTP server in a daemon thread and return it."""
    server = ThreadingHTTPServer((host, port), _handler(state, stop))
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, name="dashboard-http", daemon=True).start()
    log.info("dashboard at http://%s:%d", host, port)
    return server
