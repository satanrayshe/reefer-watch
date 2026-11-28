"""Entry point: `python -m reeferwatch <role>` or the ROLE environment variable.

Roles
  local      whole pipeline in one process with stand-in stages, plus the dashboard
  simulate   run the local pipeline headless for N simulated minutes and print the alerts
  generator  publish synthetic fleet messages to Kafka (or an HTTP input connector)
  transform  the decision logic as a Kafka consumer/producer (the custom transform)
  dashboard  read the pipeline topics from Kafka and serve the dashboard
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time

from . import config, fleet
from .brain import Brain, BrainConfig
from .bus import HttpSink, KafkaBus, MemoryBus
from .dashboard import DashboardState, serve
from .generator import FleetSim
from .pipeline import build_local

log = logging.getLogger("reeferwatch")


def _stop_event() -> threading.Event:
    stop = threading.Event()
    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", signal.SIGINT)):
        try:
            signal.signal(sig, lambda *_: stop.set())
        except (ValueError, OSError):
            pass
    return stop


def _timing() -> tuple[float, float]:
    """(wall seconds between ticks, simulated seconds per wall second)."""
    return max(0.2, config.get_float("RW_TICK_S", 1.0)), max(0.1, config.get_float("RW_TIME_SCALE", 6.0))


def _run_ticks(sim: FleetSim, publish, stop: threading.Event) -> None:
    tick_s, scale = _timing()
    log.info("generator: %d trucks, tick %.1f s, simulated clock x%.0f (all data simulated)",
             len(sim.trucks), tick_s, scale)
    next_at = time.monotonic()
    while not stop.is_set():
        for msg in sim.step(tick_s * scale):
            publish(msg)
        next_at += tick_s
        stop.wait(max(0.0, next_at - time.monotonic()))


def run_local(args) -> None:
    stop = _stop_event()
    bus = MemoryBus()
    build_local(bus)
    state = DashboardState("Local mock (in-process stand-ins for the Condense stages)", _timing()[1])
    bus.tap(state.ingest)
    serve(state, stop, config.get("RW_DASH_HOST", "127.0.0.1"), int(config.get_float("RW_DASH_PORT", 8765)))
    raw = config.topic("rw.raw")
    _run_ticks(FleetSim(seed=args.seed), lambda m: bus.publish(raw, m), stop)


def run_simulate(args) -> None:
    bus = MemoryBus()
    build_local(bus)
    counts: dict[str, int] = {}
    decisions = config.topic("rw.decisions")

    def tap(topic: str, msg: dict) -> None:
        counts[topic] = counts.get(topic, 0) + 1
        if topic == decisions and msg.get("msg_type") == "alert":
            print(f"{msg['event_time'][11:19]}  {msg['truck_id']}  {msg['kind']:<24} {msg['message']}")
            print(f"{'':10}{'':7}-> {msg['action']}")

    bus.tap(tap)
    sim = FleetSim(seed=args.seed)
    raw = config.topic("rw.raw")
    for _ in range(int(args.minutes * 60 / args.dt)):
        for msg in sim.step(args.dt):
            bus.publish(raw, msg)
    print("\nmessages per topic:")
    for topic in sorted(counts):
        print(f"  {topic:<22} {counts[topic]}")


def run_generator(args) -> None:
    stop = _stop_event()
    url = config.get("RW_HTTP_INGEST_URL")
    sink = HttpSink(url, config.get("RW_HTTP_INGEST_HEADER")) if url else KafkaBus("reeferwatch-generator")
    t = config.topics()
    fanout = config.get("RW_GEN_FANOUT") == "1"   # write per-type topics directly (no Split stage)
    by_type = {"gps": t["rw.gps"], "reefer": t["rw.reefer"], "can": t["rw.can"]}
    out_topic = config.get("RW_OUTPUT_TOPIC", t["rw.raw"])
    log.info("generator -> %s", "per-type topics" if fanout else out_topic)

    def publish(msg: dict) -> None:
        sink.publish(by_type[msg["msg_type"]] if fanout else out_topic, msg, key=msg["truck_id"])

    try:
        _run_ticks(FleetSim(seed=args.seed), publish, stop)
    finally:
        sink.flush()


def run_transform(args) -> None:
    stop = _stop_event()
    bus = KafkaBus("reeferwatch-brain")
    brain = Brain(BrainConfig.from_env())
    inputs = [x.strip() for x in config.get("RW_INPUT_TOPICS", config.topic("rw.fused")).split(",") if x.strip()]
    output = config.get("RW_OUTPUT_TOPIC", config.topic("rw.decisions"))
    seen = [0, 0]

    def handle(topic: str, msg: dict) -> None:
        seen[0] += 1
        for out in brain.ingest(msg):
            seen[1] += 1
            bus.publish(output, out, key=out.get("truck_id"))
        if seen[0] % 500 == 0:
            log.info("transform: %d messages in, %d out", seen[0], seen[1])

    log.info("transform: %s -> %s", ", ".join(inputs), output)
    bus.consume(inputs, config.group("brain"), handle, stop, config.get("RW_OFFSET_RESET", "latest"))
    bus.flush()


def run_dashboard(args) -> None:
    stop = _stop_event()
    http = config.get("RW_DASH_SOURCE", "kafka") == "http"
    names = [x.strip() for x in config.get("RW_DASH_TOPICS", "").split(",") if x.strip()]
    state = DashboardState("Condense pipeline (reading the team's Kafka topics)", _timing()[1],
                           topics=names or None)
    serve(state, stop, config.get("RW_DASH_HOST", "127.0.0.1"), int(config.get_float("RW_DASH_PORT", 8765)))
    if http:
        log.info("dashboard: waiting for POST /ingest/<topic> from an HTTP output connector")
        stop.wait()
        return
    KafkaBus("reeferwatch-dashboard").consume(names or list(config.topics().values()), config.group("dashboard"),
                                              state.ingest, stop, config.get("RW_OFFSET_RESET", "latest"))


ROLES = {"local": run_local, "simulate": run_simulate, "generator": run_generator,
         "transform": run_transform, "dashboard": run_dashboard}


def main(argv: list[str] | None = None) -> None:
    config.load_env_file()
    parser = argparse.ArgumentParser(prog="reeferwatch", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("role", nargs="?", default=os.environ.get("ROLE", "local").lower(), choices=sorted(ROLES))
    parser.add_argument("--seed", type=int, default=int(config.get_float("RW_SEED", 7)))
    parser.add_argument("--minutes", type=float, default=45.0, help="simulate: simulated minutes to run")
    parser.add_argument("--dt", type=float, default=6.0, help="simulate: simulated seconds per tick")
    args = parser.parse_args(argv)
    config.setup_logging()
    fleet.load_overrides()
    log.info("role=%s; pipeline-related environment names: %s", args.role, config.describe_env())
    ROLES[args.role](args)


if __name__ == "__main__":
    main(sys.argv[1:])
