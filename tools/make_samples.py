"""Write one sample message per pipeline topic into samples/.

The Condense utilities detect field names and types from a sample message, so
these files can be uploaded when a topic is still empty.

    python tools/make_samples.py
"""

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from reeferwatch import config  # noqa: E402
from reeferwatch.bus import MemoryBus  # noqa: E402
from reeferwatch.generator import FleetSim  # noqa: E402
from reeferwatch.pipeline import build_local  # noqa: E402


def main() -> None:
    bus = MemoryBus()
    build_local(bus)
    latest: dict[str, dict] = {}

    def tap(topic: str, msg: dict) -> None:
        # Prefer the compressor-failure truck so the samples show non-trivial values.
        if topic not in latest or msg.get("truck_id") == "RW-01":
            if not (topic.endswith("decisions") and msg.get("msg_type") != "shipment_state"):
                latest[topic] = msg

    bus.tap(tap)
    sim = FleetSim(seed=7)
    alerts = []
    bus.subscribe(config.topic("rw.decisions"), lambda t, m: alerts.append(m) if m["msg_type"] == "alert" else None)
    for _ in range(300):
        for msg in sim.step(6.0):
            bus.publish(config.topic("rw.raw"), msg)
    out_dir = os.path.join(ROOT, "samples")
    os.makedirs(out_dir, exist_ok=True)
    latest["rw.decisions.alert"] = alerts[0]
    for name, msg in sorted(latest.items()):
        with open(os.path.join(out_dir, name + ".json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(msg, fh, indent=2)
            fh.write("\n")
        print("wrote", name + ".json")


if __name__ == "__main__":
    main()
