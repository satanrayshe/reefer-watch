"""Local stand-ins for the Condense prebuilt stages.

On Condense the Split, Geofence, Alert and Merge steps are prebuilt components
configured in the UI. These small classes do the same jobs in-process so the
whole pipeline can be run and tested on a laptop without the platform. They are
only used by the local mock (`python -m reeferwatch local`) and the tests.
"""

from __future__ import annotations

from .generator import iso
from .geo import zone_for


class Split:
    """Route each message to the first profile whose field equals the value."""

    def __init__(self, bus, field: str, routes: dict[str, str]):
        self.bus, self.field, self.routes = bus, field, routes

    def __call__(self, topic: str, msg: dict) -> None:
        dest = self.routes.get(msg.get(self.field))
        if dest:
            self.bus.publish(dest, msg)


class Geofence:
    """Tag each GPS message with the circular zone it is inside ("" if none)."""

    def __init__(self, bus, zones: list[dict], out_topic: str):
        self.bus, self.zones, self.out_topic = bus, zones, out_topic

    def __call__(self, topic: str, msg: dict) -> None:
        z = zone_for(msg["lat"], msg["lon"], self.zones)
        tagged = dict(msg, zone=z["name"] if z else "", zone_type=z["type"] if z else "",
                      in_zone=z is not None)
        self.bus.publish(self.out_topic, tagged)


class Alert:
    """Emit once when `field <op> value` has stayed true for `duration_s`, per group."""

    OPS = {">": lambda a, b: a > b, "<": lambda a, b: a < b, "==": lambda a, b: a == b}

    def __init__(self, bus, name: str, field: str, op: str, value, duration_s: float,
                 group_by: str, out_topic: str):
        self.bus, self.name, self.field, self.op, self.value = bus, name, field, op, value
        self.duration_s, self.group_by, self.out_topic = duration_s, group_by, out_topic
        self._since: dict[str, float] = {}
        self._fired: set[str] = set()

    def __call__(self, topic: str, msg: dict) -> None:
        key = msg.get(self.group_by)
        actual = msg.get(self.field)
        now = msg["ts"] / 1000.0
        if actual is None or not self.OPS[self.op](actual, self.value):
            self._since.pop(key, None)
            self._fired.discard(key)
            return
        start = self._since.setdefault(key, now)
        if now - start >= self.duration_s and key not in self._fired:
            self._fired.add(key)
            self.bus.publish(self.out_topic, {
                "msg_type": "utility_alert", "alert_name": self.name, self.group_by: key,
                "rule": f"{self.field} {self.op} {self.value} for {self.duration_s:.0f} s",
                "value": actual, "ts": msg["ts"], "event_time": iso(msg["ts"]),
                "source": "simulated"})


class Merge:
    """Join stream A with the latest stream B message for the same key.

    Emits one fused message per A message. If no B message arrived within the
    grace period the A message is emitted on its own ("emit partial").
    On a field collision the A value wins.
    """

    def __init__(self, bus, key: str, grace_s: float, out_topic: str):
        self.bus, self.key, self.grace_s, self.out_topic = bus, key, grace_s, out_topic
        self._latest_b: dict[str, dict] = {}

    def on_b(self, topic: str, msg: dict) -> None:
        self._latest_b[msg.get(self.key)] = msg

    def on_a(self, topic: str, msg: dict) -> None:
        b = self._latest_b.get(msg.get(self.key))
        fused = dict(msg)
        if b is not None and abs(msg["ts"] - b["ts"]) <= self.grace_s * 1000:
            fused = {**b, **msg}
        fused["msg_type"] = "fused"
        self.bus.publish(self.out_topic, fused)
