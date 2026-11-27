"""Synthetic reefer-fleet generator.

Produces three flat JSON message types per truck: `gps`, `reefer` and `can`.
All values are simulated; every message carries `"source": "simulated"`.

The simulation is deterministic: the same seed, tick length and number of
steps always produce the same messages, so scenarios can be replayed in tests.
"""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone

from . import fleet
from .geo import Polyline

IST = timezone(timedelta(hours=5, minutes=30))
# The simulated afternoon starts here, so the compressor fails in peak heat.
SIM_START = datetime(2026, 11, 28, 13, 30, tzinfo=IST)

# Scripted events, in simulated minutes since the truck's trip (re)started.
SCENARIOS: dict[str, dict] = {
    "normal": {},
    # Door open while loading inside the depot geofence: expected, not an alert.
    "depot_loading": {"stop": (0.0, 3.0), "door": (0.2, 2.6)},
    # Roadside stop outside every geofence, door left open.
    "door_left_open": {"stop": (3.0, 15.0), "door": (4.0, 12.5)},
    # Compressor stops in afternoon heat while the truck keeps driving.
    "compressor_failure": {"compressor_fail_at": 4.0},
    # Bad door seal: heat leaks in faster than the unit can remove it.
    "seal_leak": {"leak_from": 2.0, "leak_factor": 2.6},
}

K_LEAK = 0.004       # per minute, fraction of (ambient - cabin) leaking in
K_DOOR = 0.03        # per minute, extra gain while the door is open
COOL_RATE = 0.5      # deg C per minute removed while the compressor runs
CRUISE_KMPH = 55.0
UNLOAD_MIN = 6.0     # minutes parked at the destination before the next trip


def iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, IST).isoformat(timespec="seconds")


def ambient_c(ts_ms: int) -> float:
    """Simple daily curve peaking mid-afternoon."""
    t = datetime.fromtimestamp(ts_ms / 1000.0, IST)
    hour = t.hour + t.minute / 60.0 + t.second / 3600.0
    return 30.0 + 7.0 * math.cos((hour - 15.0) / 24.0 * 2.0 * math.pi)


class TruckSim:
    def __init__(self, spec: dict, index: int, seed: int):
        self.spec = spec
        self.index = index
        self.rng = random.Random(seed * 1000 + index)
        self.route = Polyline(fleet.ROUTES[spec["route"]])
        self.product = fleet.PRODUCTS[spec["product"]]
        self.script = SCENARIOS[spec.get("scenario", "normal")]
        self.trip = 0
        self.odometer_km = 40000.0 + 3100.0 * index
        self.fuel_pct = 78.0 - 4.0 * index
        self._start_trip()

    def _start_trip(self) -> None:
        self.trip += 1
        self.shipment_id = f"SHP-{self.index + 1}{self.trip:03d}"
        self.km = self.spec.get("start_frac", 0.0) * self.route.length_km
        self.t_min = 0.0
        self.cabin_c = self.product["setpoint_c"] + self.rng.uniform(-0.3, 0.3)
        self.compressor_on = True
        self.speed_kmph = 0.0
        self.arrived_min: float | None = None

    def _in_window(self, key: str) -> bool:
        w = self.script.get(key)
        return bool(w) and w[0] <= self.t_min < w[1]

    def step(self, dt_s: float, ts_ms: int, with_can: bool) -> list[dict]:
        dt_min = dt_s / 60.0
        self.t_min += dt_min
        rng = self.rng

        # --- movement -------------------------------------------------------
        arrived = self.km >= self.route.length_km - 0.05
        if arrived and self.arrived_min is None:
            self.arrived_min = self.t_min
        stopped = arrived or self._in_window("stop")
        target = 0.0 if stopped else CRUISE_KMPH + 6.0 * math.sin(self.t_min / 7.0 + self.index)
        self.speed_kmph += (target - self.speed_kmph) * min(1.0, dt_s / 20.0)
        if stopped and self.speed_kmph < 1.0:
            self.speed_kmph = 0.0
        step_km = self.speed_kmph * dt_s / 3600.0
        self.km = min(self.route.length_km, self.km + step_km)
        self.odometer_km += step_km
        self.fuel_pct = max(5.0, self.fuel_pct - step_km * 0.03)
        lat, lon, heading = self.route.at(self.km)

        # --- reefer unit ----------------------------------------------------
        door_open = self._in_window("door") or (
            self.arrived_min is not None and self.t_min - self.arrived_min > 1.0)
        fail_at = self.script.get("compressor_fail_at")
        failed = fail_at is not None and self.t_min >= fail_at
        leak_factor = 1.0
        if "leak_from" in self.script and self.t_min >= self.script["leak_from"]:
            leak_factor = self.script["leak_factor"]
        amb = ambient_c(ts_ms) + rng.gauss(0.0, 0.15)
        sp = self.product["setpoint_c"]
        if failed:
            self.compressor_on = False
        elif self.cabin_c > sp + 0.5:
            self.compressor_on = True
        elif self.cabin_c < sp - 0.5:
            self.compressor_on = False
        rate = K_LEAK * leak_factor * (amb - self.cabin_c)
        if door_open:
            rate += K_DOOR * (amb - self.cabin_c)
        if self.compressor_on:
            rate -= COOL_RATE
        self.cabin_c += rate * dt_min + rng.gauss(0.0, 0.01)
        if failed:
            amps = 0.4 + abs(rng.gauss(0.0, 0.05))
        elif self.compressor_on:
            amps = 8.5 + rng.gauss(0.0, 0.3)
        else:
            amps = 0.8 + abs(rng.gauss(0.0, 0.05))
        probe1 = self.cabin_c + rng.gauss(0.0, 0.05)
        probe2 = self.cabin_c + 0.4 + rng.gauss(0.0, 0.05)

        end_lat, end_lon = self.route.points[-1]
        base = {"truck_id": self.spec["truck_id"], "shipment_id": self.shipment_id,
                "ts": ts_ms, "event_time": iso(ts_ms), "source": "simulated"}
        out = [
            {"msg_type": "gps", **base, "lat": round(lat, 5), "lon": round(lon, 5),
             "speed_kmph": round(self.speed_kmph, 1), "heading_deg": round(heading, 1)},
            {"msg_type": "reefer", **base,
             "product_class": self.spec["product"],
             "cabin_temp_c": round(probe1, 2), "probe2_temp_c": round(probe2, 2),
             "setpoint_c": sp,
             "limit_low_c": self.product["low_c"], "limit_high_c": self.product["high_c"],
             "temp_over_limit_c": round(probe1 - self.product["high_c"], 2),
             "door_open": door_open, "compressor_a": round(amps, 2),
             "ambient_c": round(amb, 1),
             "dest_name": self.spec["dest_name"],
             "dest_lat": end_lat, "dest_lon": end_lon},
        ]
        if with_can:
            moving = self.speed_kmph > 1.0
            out.append({"msg_type": "can", **base, "ignition": True,
                        "engine_rpm": int(1450 + rng.gauss(0, 40)) if moving else int(750 + rng.gauss(0, 15)),
                        "fuel_pct": round(self.fuel_pct, 1),
                        "odometer_km": round(self.odometer_km, 2),
                        "battery_v": round(27.6 + rng.gauss(0, 0.1), 2)})

        if self.arrived_min is not None and self.t_min - self.arrived_min > UNLOAD_MIN:
            self._start_trip()
        return out


class FleetSim:
    """Steps every truck forward by `dt_s` simulated seconds per call."""

    def __init__(self, seed: int = 7, trucks: list[dict] | None = None,
                 start: datetime = SIM_START, can_every: int = 5):
        self.trucks = [TruckSim(spec, i, seed) for i, spec in enumerate(trucks or fleet.TRUCKS)]
        self.ts_ms = int(start.timestamp() * 1000)
        self.tick = 0
        self.can_every = max(1, can_every)

    def step(self, dt_s: float) -> list[dict]:
        self.tick += 1
        self.ts_ms += int(dt_s * 1000)
        with_can = self.tick % self.can_every == 0
        out: list[dict] = []
        for truck in self.trucks:
            out.extend(truck.step(dt_s, self.ts_ms, with_can))
        return out
