"""Pipeline shape: one description shared by the local mock and the dashboard."""

from __future__ import annotations

from . import config, fleet
from .brain import Brain, BrainConfig
from .stages import Alert, Geofence, Merge, Split

# Stage list in pipeline order. "component" is the Condense component that does
# this job when the pipeline runs on the platform. Topics are short names.
STAGES = [
    {"id": "ingest", "label": "Ingest", "component": "Custom input connector (reeferwatchgen)",
     "inputs": [], "outputs": ["rw.raw"]},
    {"id": "split", "label": "Route", "component": "Split utility",
     "inputs": ["rw.raw"], "outputs": ["rw.gps", "rw.reefer", "rw.can"]},
    {"id": "geofence", "label": "Place", "component": "Geofence transform",
     "inputs": ["rw.gps"], "outputs": ["rw.gps.zoned"]},
    {"id": "alerts", "label": "Detect", "component": "Alert utility (x2)",
     "inputs": ["rw.reefer"], "outputs": ["rw.alerts.temp", "rw.alerts.door"]},
    {"id": "merge", "label": "Fuse", "component": "Merge utility",
     "inputs": ["rw.reefer", "rw.gps.zoned"], "outputs": ["rw.fused"]},
    {"id": "brain", "label": "Decide", "component": "Custom transform (reeferbrain)",
     "inputs": ["rw.fused"], "outputs": ["rw.decisions"]},
]


def build_local(bus) -> Brain:
    """Wire the local stand-in stages and the brain onto a MemoryBus.

    The stand-ins use the same thresholds the Condense utilities are configured
    with in the wiring checklist (300 s over limit, 120 s door open).
    """
    t = config.topics()
    split = Split(bus, "msg_type", {"gps": t["rw.gps"], "reefer": t["rw.reefer"], "can": t["rw.can"]})
    geofence = Geofence(bus, fleet.ZONES, t["rw.gps.zoned"])
    temp_alert = Alert(bus, "Cabin over limit", "temp_over_limit_c", ">", 0.0, 300.0,
                       "truck_id", t["rw.alerts.temp"])
    door_alert = Alert(bus, "Door open", "door_open", "==", True, 120.0,
                       "truck_id", t["rw.alerts.door"])
    merge = Merge(bus, "truck_id", 10.0, t["rw.fused"])
    brain = Brain(BrainConfig.from_env())

    def decide(topic: str, msg: dict) -> None:
        for out in brain.ingest(msg):
            bus.publish(t["rw.decisions"], out)

    bus.subscribe(t["rw.raw"], split)
    bus.subscribe(t["rw.gps"], geofence)
    bus.subscribe(t["rw.gps.zoned"], merge.on_b)   # before reefer so the join sees this tick's GPS
    bus.subscribe(t["rw.reefer"], temp_alert)
    bus.subscribe(t["rw.reefer"], door_alert)
    bus.subscribe(t["rw.reefer"], merge.on_a)
    bus.subscribe(t["rw.fused"], decide)
    return brain
