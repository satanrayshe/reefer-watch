"""Decision logic ("reeferbrain"): the custom transform.

Pure and I/O free: feed it messages with `Brain.ingest(msg)` and it returns the
messages to publish. It runs unchanged in the local mock, in tests and inside
the Condense custom transform.

It accepts fused messages (reefer fields joined with zoned GPS fields) and also
plain `reefer` and `gps` messages, so it keeps working if a prebuilt stage
upstream is removed. If a message carries no zone tag, the brain does the
geofencing itself from the zone table.

All timing uses the event time in the message (`ts`, epoch milliseconds), never
the wall clock, so replays give the same answers at any speed.

Excursion budget
----------------
Each product class has a range and a budget in minutes. While the cabin is
inside the range nothing is used. Outside it, budget is used at
`1 + excess_c / step_c` minutes per minute, so a hotter cabin uses it faster.
The projection assumes the current temperature slope continues:

    time to limit   t0 = (limit - temp) / slope            (0 if already over)
    burn rate       b(t) = b0 + slope * t / step_c
    budget left     B = b0 * t + slope * t^2 / (2 * step_c)
    =>              t = (-b0 + sqrt(b0^2 + 2 * slope * B / step_c)) * step_c / slope
"""

from __future__ import annotations

import json
import math
import os
from collections import deque
from dataclasses import dataclass, field

from . import fleet
from .generator import iso
from .geo import haversine_km, zone_for


@dataclass
class BrainConfig:
    door_open_s: float = 120.0        # door open this long outside a zone -> alert
    fault_s: float = 120.0            # fault signature must hold this long
    seal_s: float = 180.0             # slow-drift signature must hold this long
    risk_s: float = 240.0             # "will not arrive inside budget" must hold this long
    clear_s: float = 60.0             # condition false this long -> alert may fire again
    slope_window_s: float = 300.0     # window for the temperature slope
    slope_min_span_s: float = 60.0
    fault_slope: float = 0.05         # deg C per minute, compressor-fault signature
    seal_slope: float = 0.015         # deg C per minute, slow-drift signature
    project_slope: float = 0.02       # slopes below this are treated as stable
    band_c: float = 1.0               # normal thermostat swing above the setpoint
    low_current_a: float = 2.0
    high_current_a: float = 6.0
    road_factor: float = 1.3          # straight-line distance -> road distance
    default_speed_kmph: float = 45.0
    max_gap_s: float = 120.0          # longer gaps between messages are not integrated
    safe_zone_types: tuple = ("depot", "customer", "cold_store")
    zone_field: str = "zone"          # field a geofence stage upstream writes
    aliases: dict = field(default_factory=dict)   # incoming field name -> name used here

    @classmethod
    def from_env(cls) -> "BrainConfig":
        cfg = cls()
        for name in ("door_open_s", "fault_s", "seal_s", "risk_s", "clear_s",
                     "slope_window_s", "band_c", "fault_slope", "seal_slope", "low_current_a",
                     "high_current_a", "road_factor", "default_speed_kmph"):
            raw = os.environ.get("RW_" + name.upper(), "").strip()
            if raw:
                setattr(cfg, name, float(raw))
        cfg.zone_field = os.environ.get("RW_ZONE_FIELD", cfg.zone_field).strip() or "zone"
        raw = os.environ.get("RW_FIELD_ALIASES_JSON", "").strip()
        if raw:
            cfg.aliases = dict(json.loads(raw))
        return cfg


@dataclass
class Shipment:
    truck_id: str
    shipment_id: str = ""
    product_class: str = ""
    lat: float | None = None
    lon: float | None = None
    speed_kmph: float = 0.0
    speed_ema: float | None = None
    zone: str = ""
    zone_type: str = ""
    last_ts_s: float | None = None
    temps: deque = field(default_factory=deque)       # (ts_s, temp)
    budget_used_min: float = 0.0
    minutes_out_of_range: float = 0.0
    since: dict = field(default_factory=dict)         # condition -> ts_s it became true
    last_true: dict = field(default_factory=dict)     # alert kind -> ts_s last true
    active: set = field(default_factory=set)          # alert kinds currently raised
    delivered: bool = False                           # parked with the door open at the destination
    last_door_open_s: float | None = None             # event time the door was last seen open


def burn_rate(temp_c: float, low_c: float, high_c: float, step_c: float) -> float:
    """Budget minutes used per minute at this temperature (0 inside the range)."""
    excess = max(temp_c - high_c, low_c - temp_c, 0.0)
    return 0.0 if excess <= 0 else 1.0 + excess / step_c


def minutes_to_exhaustion(temp_c: float, slope: float, budget_left: float,
                          high_c: float, low_c: float, step_c: float,
                          min_slope: float = 0.02) -> float | None:
    """Projected minutes until the budget is used up, or None if it is not being used.

    Only warming is projected (slope in deg C per minute); see the module docstring.
    """
    if budget_left <= 0:
        return 0.0
    b0 = burn_rate(temp_c, low_c, high_c, step_c)
    if b0 > 0 and slope <= -min_slope:
        # Cooling back towards the range: budget used on the way down, at the average rate.
        excess = max(temp_c - high_c, low_c - temp_c)
        used = (1.0 + excess / (2.0 * step_c)) * excess / -slope
        return None if used < budget_left else budget_left / b0
    if slope < min_slope:
        return budget_left / b0 if b0 > 0 else None
    if temp_c < high_c:
        t0 = (high_c - temp_c) / slope
        b0 = 1.0
    else:
        t0 = 0.0
    t = (-b0 + math.sqrt(b0 * b0 + 2.0 * slope * budget_left / step_c)) * step_c / slope
    return t0 + t


def slope_per_min(samples, min_span_s: float) -> float:
    """Least-squares slope of (ts_s, temp) samples in deg C per minute."""
    n = len(samples)
    if n < 3 or samples[-1][0] - samples[0][0] < min_span_s:
        return 0.0
    t0 = samples[0][0]
    xs = [(s[0] - t0) / 60.0 for s in samples]
    ys = [s[1] for s in samples]
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    return 0.0 if den == 0 else sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den


class Brain:
    def __init__(self, cfg: BrainConfig | None = None, zones: list[dict] | None = None,
                 products: dict | None = None):
        self.cfg = cfg or BrainConfig()
        self.zones = zones if zones is not None else fleet.ZONES
        self.products = products if products is not None else fleet.PRODUCTS
        self.stores = [z for z in self.zones if z["type"] == "cold_store"]
        self.zone_types = {z["name"]: z["type"] for z in self.zones}
        self.shipments: dict[str, Shipment] = {}

    # -- public --------------------------------------------------------------
    def normalise(self, msg: dict) -> dict:
        """Lift one level of nested objects to the top and apply field aliases.

        A join stage may nest each side under its own key or rename colliding
        fields; this makes either shape look like the flat message the logic expects.
        Top-level fields win over nested ones.
        """
        if self.cfg.aliases or any(isinstance(v, dict) for v in msg.values()):
            flat = {}
            for value in msg.values():
                if isinstance(value, dict):
                    flat.update(value)
            flat.update({k: v for k, v in msg.items() if not isinstance(v, dict)})
            for src, dst in self.cfg.aliases.items():
                if src in flat:
                    flat[dst] = flat[src]
            return flat
        return msg

    def ingest(self, msg: dict) -> list[dict]:
        msg = self.normalise(msg)
        truck_id = msg.get("truck_id")
        if not truck_id or not isinstance(msg.get("ts"), (int, float)):
            return []
        s = self.shipments.get(truck_id)
        shipment_id = msg.get("shipment_id") or (s.shipment_id if s else "")
        if s is None or (shipment_id and s.shipment_id and shipment_id != s.shipment_id):
            s = self.shipments[truck_id] = Shipment(truck_id=truck_id)
        s.shipment_id = shipment_id
        self._update_position(s, msg)
        if isinstance(msg.get("cabin_temp_c"), (int, float)):
            return self._evaluate(s, msg)
        return []

    # -- internals -----------------------------------------------------------
    def _update_position(self, s: Shipment, msg: dict) -> None:
        lat, lon = msg.get("lat"), msg.get("lon")
        if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
            return
        s.lat, s.lon = float(lat), float(lon)
        speed = msg.get("speed_kmph")
        if isinstance(speed, (int, float)):
            s.speed_kmph = float(speed)
            if speed > 5.0:
                s.speed_ema = speed if s.speed_ema is None else 0.95 * s.speed_ema + 0.05 * speed
        tagged = msg.get(self.cfg.zone_field)
        if isinstance(tagged, str):
            # A geofence stage upstream tagged the message ("" means outside).
            s.zone = tagged
            s.zone_type = msg.get("zone_type") or self.zone_types.get(tagged, "")
        else:
            z = zone_for(s.lat, s.lon, self.zones)
            s.zone, s.zone_type = (z["name"], z["type"]) if z else ("", "")

    def _held(self, s: Shipment, name: str, cond: bool, now: float, need_s: float) -> bool:
        """True once `cond` has been continuously true for `need_s` seconds."""
        if not cond:
            s.since.pop(name, None)
            return False
        start = s.since.setdefault(name, now)
        return now - start >= need_s

    def _evaluate(self, s: Shipment, msg: dict) -> list[dict]:
        cfg = self.cfg
        now = msg["ts"] / 1000.0
        temp = float(msg["cabin_temp_c"])
        s.product_class = msg.get("product_class") or s.product_class or "vaccine"
        prod = self.products.get(s.product_class) or next(iter(self.products.values()))
        low = float(msg.get("limit_low_c", prod["low_c"]))
        high = float(msg.get("limit_high_c", prod["high_c"]))
        setpoint = float(msg.get("setpoint_c", prod["setpoint_c"]))
        step = float(prod["step_c"])
        budget_total = float(prod["budget_min"])
        door_open = bool(msg.get("door_open", False))
        amps = msg.get("compressor_a")
        amps = float(amps) if isinstance(amps, (int, float)) else None

        # Unloading at the destination ends the shipment: the budget stops there.
        if door_open and s.zone and s.zone == msg.get("dest_name") and s.speed_kmph < 1.0:
            s.delivered = True

        # integrate the budget over the time since the previous reading
        if s.last_ts_s is not None and now <= s.last_ts_s:
            return []                                   # duplicate or out of order
        dt_min = 0.0
        if s.last_ts_s is not None and now - s.last_ts_s <= cfg.max_gap_s:
            dt_min = (now - s.last_ts_s) / 60.0
        s.last_ts_s = now
        rate = 0.0 if s.delivered else burn_rate(temp, low, high, step)
        s.budget_used_min += rate * dt_min
        if rate > 0:
            s.minutes_out_of_range += dt_min
        budget_left = max(0.0, budget_total - s.budget_used_min)

        s.temps.append((now, temp))
        while s.temps and now - s.temps[0][0] > cfg.slope_window_s:
            s.temps.popleft()
        slope = slope_per_min(s.temps, cfg.slope_min_span_s)

        # projection, ETA and diversion
        # After a door closes the window still holds the warm-up, so the slope is
        # not projected until the window has refilled with door-closed readings.
        if door_open:
            s.last_door_open_s = now
        settled = s.last_door_open_s is None or now - s.last_door_open_s >= cfg.slope_window_s
        # Inside the thermostat band the cabin rises and falls with every compressor
        # cycle; that is not a trend, so only warming above the band is projected.
        warm = temp > setpoint + cfg.band_c
        if door_open or settled:
            proj_slope = slope if warm or slope < 0 else 0.0
        else:
            recent = [p for p in s.temps if now - p[0] <= 90.0]
            proj_slope = min(0.0, slope_per_min(recent, 30.0))
        mte = None if s.delivered else minutes_to_exhaustion(temp, proj_slope, budget_left, high, low, step, cfg.project_slope)
        speed = s.speed_ema or cfg.default_speed_kmph
        eta_min = None
        dest_lat, dest_lon = msg.get("dest_lat"), msg.get("dest_lon")
        if s.lat is not None and isinstance(dest_lat, (int, float)) and isinstance(dest_lon, (int, float)):
            eta_min = haversine_km(s.lat, s.lon, dest_lat, dest_lon) * cfg.road_factor / speed * 60.0
        inside = True if eta_min is None or mte is None else mte > eta_min
        store, store_km, store_min = self._nearest_store(s, speed)

        # conditions
        live = not s.delivered
        in_safe_zone = bool(s.zone) and s.zone_type in cfg.safe_zone_types
        door_alert = self._held(s, "door", door_open and not in_safe_zone, now, cfg.door_open_s)
        fault = self._held(s, "fault", amps is not None and amps < cfg.low_current_a and warm
                           and not door_open and slope > cfg.fault_slope, now, cfg.fault_s)
        seal = self._held(s, "seal", amps is not None and amps > cfg.high_current_a and warm
                          and not door_open and slope > cfg.seal_slope, now, cfg.seal_s)
        over = self._held(s, "over", rate > 0, now, 0.0)
        risk = self._held(s, "risk", not inside and not door_open and budget_left > 0, now, cfg.risk_s)
        spent = budget_left <= 0

        def fmt(v):
            return "unknown" if v is None else f"{v:.0f} min"

        divert = "No cold store in the table."
        if store:
            reach = "reachable before the budget runs out" if mte is None or store_min < mte \
                else "budget runs out before arrival there"
            divert = (f"Nearest cold store: {store['name']}, {store_km:.0f} km straight-line, "
                      f"about {store_min:.0f} min ({reach}; sample data).")
        where = f"in {s.zone}" if s.zone else "outside every geofence"
        candidates = [
            ("door_open_outside_zone", door_alert, "warning",
             "Door open outside a geofence",
             f"Door open for {cfg.door_open_s / 60:.0f}+ min {where}; cabin {temp:.1f} C.",
             "Call the driver and have the door closed now."),
            ("compressor_fault", fault, "critical",
             "Compressor fault signature",
             f"Cabin rising {slope:.2f} C/min with compressor current {amps or 0:.1f} A and door closed. "
             f"Budget runs out in {fmt(mte)}, ETA {fmt(eta_min)}.",
             "Call the driver to check the unit. " + divert),
            ("seal_leak", seal, "warning",
             "Slow warming with the compressor running",
             f"Cabin rising {slope:.2f} C/min while the compressor draws {amps or 0:.1f} A continuously. "
             f"Budget runs out in {fmt(mte)}, ETA {fmt(eta_min)}.",
             "Have the door seal and load placement checked at the next stop."),
            ("temp_excursion", over, "warning",
             "Cabin outside the product range",
             f"Cabin {temp:.1f} C, allowed {low:.0f} to {high:.0f} C. "
             f"{budget_left:.0f} of {budget_total:.0f} budget minutes left.",
             "Watch this load; act on any open door or unit alert."),
            ("budget_at_risk", risk, "critical",
             "Will not arrive inside budget",
             f"Budget runs out in {fmt(mte)} but ETA is {fmt(eta_min)}.",
             "Divert now. " + divert),
            ("budget_exhausted", spent, "critical",
             "Excursion budget used up",
             f"{s.budget_used_min:.0f} budget minutes used of {budget_total:.0f}; "
             f"{s.minutes_out_of_range:.0f} min outside the range.",
             "Hold the load for a quality check at delivery. " + divert),
        ]
        out: list[dict] = []
        for kind, cond, severity, title, text, action in candidates:
            if cond and live:
                s.last_true[kind] = now
                if kind not in s.active:
                    s.active.add(kind)
                    out.append({
                        "msg_type": "alert", "alert_id": f"{s.truck_id}-{kind}-{msg['ts']}",
                        "truck_id": s.truck_id, "shipment_id": s.shipment_id, "kind": kind,
                        "severity": severity, "title": title, "message": text, "action": action,
                        "reason": (f"temp={temp:.2f}C slope={slope:.3f}C/min amps={amps} door_open={door_open} "
                                   f"zone='{s.zone}' budget_left={budget_left:.1f}min "
                                   f"to_exhaustion={fmt(mte)} eta={fmt(eta_min)}"),
                        "lat": s.lat, "lon": s.lon, "ts": msg["ts"], "event_time": iso(msg["ts"]),
                        "data_source": "simulated",
                    })
            elif kind in s.active and now - s.last_true.get(kind, now) >= cfg.clear_s                     and (kind in ("door_open_outside_zone", "temp_excursion") or not warm):
                # Unit and budget alerts stay raised until the cabin is back in its band.
                s.active.discard(kind)

        if s.delivered:
            status = "delivered"
        elif spent:
            status = "breach"
        elif "budget_at_risk" in s.active:
            status = "at_risk"
        elif s.active or rate > 0:
            status = "watch"
        else:
            status = "ok"
        out.append({
            "msg_type": "shipment_state", "truck_id": s.truck_id, "shipment_id": s.shipment_id,
            "product_class": s.product_class, "product_label": prod["label"],
            "limit_low_c": low, "limit_high_c": high, "cabin_temp_c": temp,
            "temp_slope_c_per_min": round(slope, 3), "door_open": door_open, "compressor_a": amps,
            "lat": s.lat, "lon": s.lon, "speed_kmph": s.speed_kmph, "zone": s.zone,
            "minutes_out_of_range": round(s.minutes_out_of_range, 1),
            "budget_total_min": budget_total,
            "budget_used_min": round(s.budget_used_min, 1),
            "budget_left_min": round(budget_left, 1),
            "budget_left_pct": round(100.0 * budget_left / budget_total, 1) if budget_total else 0.0,
            "minutes_to_exhaustion": None if mte is None else round(mte, 1),
            "eta_min": None if eta_min is None else round(eta_min, 1),
            "dest_name": msg.get("dest_name", ""),
            "arrives_inside_budget": inside and not spent,
            "nearest_cold_store": store["name"] if store else "",
            "nearest_cold_store_km": None if store is None else round(store_km, 1),
            "status": status, "active_alerts": ",".join(sorted(s.active)),
            "ts": msg["ts"], "event_time": iso(msg["ts"]), "data_source": "simulated",
        })
        return out

    def _nearest_store(self, s: Shipment, speed: float):
        if s.lat is None or not self.stores:
            return None, None, None
        best = min(self.stores, key=lambda z: haversine_km(s.lat, s.lon, z["lat"], z["lon"]))
        km = haversine_km(s.lat, s.lon, best["lat"], best["lon"])
        return best, km, km * self.cfg.road_factor / speed * 60.0
