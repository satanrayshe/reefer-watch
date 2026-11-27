"""Sample fleet, routes, zones and product classes.

Everything in this file is made up for the demo. The depots, customer drops and
cold stores do not exist; the route points are rough hand-placed points along
real highway corridors so the map looks plausible. Budget numbers are
illustrative and are not taken from any product's stability data.

Each table can be replaced at deploy time with a JSON string in an environment
variable (see `load_overrides`), so tuning does not need a rebuild.
"""

from __future__ import annotations

import json
import os

# Allowed range, thermostat setpoint and excursion budget per product class.
# budget_min: minutes the load may spend outside its range, at the base rate.
# step_c:     every `step_c` degrees outside the range adds 1x to the burn rate.
PRODUCTS: dict[str, dict] = {
    "vaccine": {"label": "Vaccines, 2 to 8 C", "low_c": 2.0, "high_c": 8.0,
                "setpoint_c": 5.0, "budget_min": 60.0, "step_c": 2.0},
    "dairy": {"label": "Dairy, 0 to 4 C", "low_c": 0.0, "high_c": 4.0,
              "setpoint_c": 2.0, "budget_min": 120.0, "step_c": 2.0},
    "frozen": {"label": "Frozen food, below -15 C", "low_c": -30.0, "high_c": -15.0,
               "setpoint_c": -20.0, "budget_min": 90.0, "step_c": 3.0},
}

ROUTES: dict[str, list[tuple[float, float]]] = {
    "chn-blr": [(13.0827, 80.2707), (12.9675, 79.9480), (12.8700, 79.7200),
                (12.9165, 79.1325), (12.7900, 78.7170), (12.5266, 78.2150),
                (12.7409, 77.8253), (12.9716, 77.5946)],
    "blr-mys": [(12.9716, 77.5946), (12.7210, 77.2810), (12.5220, 76.8950),
                (12.2958, 76.6394)],
    "blr-ctd": [(13.0280, 77.5120), (13.3400, 77.1010), (13.7410, 76.9040),
                (14.2250, 76.3980)],
    "chn-nlr": [(13.0827, 80.2707), (13.4070, 80.1100), (13.7000, 80.0200),
                (14.4426, 79.9865)],
    "slm-cbe": [(11.6643, 78.1460), (11.3410, 77.7172), (11.0168, 76.9558)],
}

ZONES: list[dict] = [
    {"name": "Sample Depot Chennai", "type": "depot", "lat": 13.0827, "lon": 80.2707, "radius_m": 1500},
    {"name": "Sample Depot Bengaluru", "type": "depot", "lat": 12.9716, "lon": 77.5946, "radius_m": 1500},
    {"name": "Sample Depot Bengaluru North", "type": "depot", "lat": 13.0280, "lon": 77.5120, "radius_m": 1500},
    {"name": "Sample Depot Salem", "type": "depot", "lat": 11.6643, "lon": 78.1460, "radius_m": 1500},
    {"name": "Sample Customer Mysuru", "type": "customer", "lat": 12.2958, "lon": 76.6394, "radius_m": 1500},
    {"name": "Sample Customer Chitradurga", "type": "customer", "lat": 14.2250, "lon": 76.3980, "radius_m": 1500},
    {"name": "Sample Customer Nellore", "type": "customer", "lat": 14.4426, "lon": 79.9865, "radius_m": 1500},
    {"name": "Sample Customer Coimbatore", "type": "customer", "lat": 11.0168, "lon": 76.9558, "radius_m": 1500},
    {"name": "Sample Cold Store Vellore", "type": "cold_store", "lat": 12.9300, "lon": 79.1500, "radius_m": 800},
    {"name": "Sample Cold Store Krishnagiri", "type": "cold_store", "lat": 12.5400, "lon": 78.2300, "radius_m": 800},
    {"name": "Sample Cold Store Hosur", "type": "cold_store", "lat": 12.7300, "lon": 77.8400, "radius_m": 800},
    {"name": "Sample Cold Store Ramanagara", "type": "cold_store", "lat": 12.7300, "lon": 77.2900, "radius_m": 800},
    {"name": "Sample Cold Store Mandya", "type": "cold_store", "lat": 12.5300, "lon": 76.9000, "radius_m": 800},
    {"name": "Sample Cold Store Tumakuru", "type": "cold_store", "lat": 13.3300, "lon": 77.1100, "radius_m": 800},
    {"name": "Sample Cold Store Sira", "type": "cold_store", "lat": 13.7300, "lon": 76.9100, "radius_m": 800},
    {"name": "Sample Cold Store Sullurpeta", "type": "cold_store", "lat": 13.6900, "lon": 80.0300, "radius_m": 800},
    {"name": "Sample Cold Store Erode", "type": "cold_store", "lat": 11.3500, "lon": 77.7200, "radius_m": 800},
]

# scenario: which scripted story the truck plays (see generator.SCENARIOS).
# start_frac: how far along its route the truck is when the simulation starts.
TRUCKS: list[dict] = [
    {"truck_id": "RW-01", "product": "vaccine", "route": "chn-blr", "start_frac": 0.42,
     "dest_name": "Sample Depot Bengaluru", "scenario": "compressor_failure"},
    {"truck_id": "RW-02", "product": "dairy", "route": "blr-mys", "start_frac": 0.15,
     "dest_name": "Sample Customer Mysuru", "scenario": "door_left_open"},
    {"truck_id": "RW-03", "product": "frozen", "route": "blr-ctd", "start_frac": 0.12,
     "dest_name": "Sample Customer Chitradurga", "scenario": "seal_leak"},
    {"truck_id": "RW-04", "product": "vaccine", "route": "chn-nlr", "start_frac": 0.0,
     "dest_name": "Sample Customer Nellore", "scenario": "depot_loading"},
    {"truck_id": "RW-05", "product": "dairy", "route": "slm-cbe", "start_frac": 0.30,
     "dest_name": "Sample Customer Coimbatore", "scenario": "normal"},
    {"truck_id": "RW-06", "product": "frozen", "route": "chn-blr", "start_frac": 0.08,
     "dest_name": "Sample Depot Bengaluru", "scenario": "normal"},
]


def _override(name: str, current):
    raw = os.environ.get(name, "").strip()
    if not raw:
        return current
    value = json.loads(raw)
    if type(value) is not type(current):
        raise ValueError(f"{name} must be a JSON {type(current).__name__}")
    return value


def load_overrides() -> None:
    """Replace the tables above from RW_PRODUCTS_JSON, RW_ZONES_JSON, RW_TRUCKS_JSON."""
    global PRODUCTS, ZONES, TRUCKS
    PRODUCTS = _override("RW_PRODUCTS_JSON", PRODUCTS)
    ZONES = _override("RW_ZONES_JSON", ZONES)
    TRUCKS = _override("RW_TRUCKS_JSON", TRUCKS)


def cold_stores() -> list[dict]:
    return [z for z in ZONES if z["type"] == "cold_store"]
