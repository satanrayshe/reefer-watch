"""End-to-end replay of the seeded scenarios through the local stand-in pipeline."""

import json
import os
import threading
import unittest
import urllib.request

from reeferwatch import config
from reeferwatch.bus import MemoryBus
from reeferwatch.dashboard import DashboardState, serve
from reeferwatch.generator import FleetSim
from reeferwatch.pipeline import STAGES, build_local
from reeferwatch.stages import Alert, Merge


def replay(minutes: float, taps=()):
    bus = MemoryBus()
    build_local(bus)
    seen: dict[str, list[dict]] = {}
    bus.tap(lambda topic, msg: seen.setdefault(topic, []).append(msg))
    for tap in taps:
        bus.tap(tap)
    sim = FleetSim(seed=7)
    for _ in range(int(minutes * 60 / 6.0)):
        for msg in sim.step(6.0):
            bus.publish(config.topic("rw.raw"), msg)
    return seen


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state = DashboardState("test")
        cls.seen = replay(70, taps=[cls.state.ingest])
        cls.alerts = [m for m in cls.seen["rw.decisions"] if m["msg_type"] == "alert"]

    def kinds(self, truck_id):
        return [a["kind"] for a in self.alerts if a["truck_id"] == truck_id]

    def test_split_routes_every_raw_message(self):
        n = {t: len(self.seen[t]) for t in ("rw.raw", "rw.gps", "rw.reefer", "rw.can")}
        self.assertEqual(n["rw.raw"], n["rw.gps"] + n["rw.reefer"] + n["rw.can"])
        self.assertTrue(all(m["msg_type"] == "gps" for m in self.seen["rw.gps"]))

    def test_merge_fuses_reefer_with_zoned_gps(self):
        self.assertEqual(len(self.seen["rw.fused"]), len(self.seen["rw.reefer"]))
        for m in self.seen["rw.fused"][:50]:
            self.assertIn("cabin_temp_c", m)
            self.assertIn("lat", m)
            self.assertIn("zone", m)

    def test_compressor_failure_story(self):
        got = self.kinds("RW-01")
        self.assertEqual(got[:2], ["compressor_fault", "budget_at_risk"])
        self.assertIn("budget_exhausted", got)
        fault = next(a for a in self.alerts if a["kind"] == "compressor_fault")
        self.assertIn("Sample Cold Store", fault["action"])

    def test_door_left_open_story(self):
        got = self.kinds("RW-02")
        self.assertEqual(got[0], "door_open_outside_zone")
        self.assertNotIn("budget_at_risk", got)        # the load recovers once the door is closed
        self.assertNotIn("compressor_fault", got)

    def test_seal_leak_story(self):
        self.assertIn("seal_leak", self.kinds("RW-03"))

    def test_normal_trucks_raise_no_alerts(self):
        for truck_id in ("RW-04", "RW-05", "RW-06"):
            self.assertEqual(self.kinds(truck_id), [], truck_id)

    def test_alert_utility_and_transform_disagree_on_depot_loading(self):
        # The plain "door open for 120 s" rule fires for RW-04 loading inside its depot;
        # the transform knows the truck is inside a geofence and stays quiet.
        utility = {m["truck_id"] for m in self.seen["rw.alerts.door"]}
        self.assertIn("RW-04", utility)
        self.assertNotIn("door_open_outside_zone", self.kinds("RW-04"))

    def test_dashboard_snapshot(self):
        snap = self.state.snapshot()
        self.assertEqual(len(snap["trucks"]), 6)
        self.assertEqual(snap["trucks"][0]["truck_id"], "RW-01")      # worst status first
        self.assertEqual([s["id"] for s in snap["stages"]], [s["id"] for s in STAGES])
        self.assertTrue(all(s["total_out"] > 0 for s in snap["stages"]))
        self.assertTrue(any(a["origin"] == "Alert utility" for a in snap["alerts"]))
        json.dumps(snap)                                               # must be serialisable

    def test_dashboard_panel_follows_the_topics_being_read(self):
        # On the sandbox only the raw and decisions topics exist: the panel must
        # show two stages, not idle boxes for stages that are not deployed.
        state = DashboardState("test", topics=[config.topic("rw.decisions"), config.topic("rw.raw")])
        state.ingest(config.topic("rw.raw"), {"truck_id": "X", "ts": 1})
        snap = state.snapshot()
        self.assertEqual([s["id"] for s in snap["stages"]], ["ingest", "brain"])
        self.assertIn("geofence", snap["stages"][1]["component"])
        self.assertEqual([t["short"] for t in snap["topics"]], ["rw.raw", "rw.decisions"])
        self.assertEqual(snap["stages"][0]["total_out"], 1)

    def test_dashboard_http(self):
        stop = threading.Event()
        server = serve(self.state, stop, "127.0.0.1", 0)
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}"
            with urllib.request.urlopen(base + "/api/snapshot", timeout=5) as r:
                self.assertEqual(len(json.load(r)["trucks"]), 6)
            with urllib.request.urlopen(base + "/", timeout=5) as r:
                self.assertIn(b"simulated", r.read())
            req = urllib.request.Request(base + "/ingest/rw.can", data=b'{"truck_id":"X","ts":1}',
                                         headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=5) as r:
                self.assertEqual(r.status, 200)
        finally:
            stop.set()
            server.shutdown()
            server.server_close()


class RawInputTests(unittest.TestCase):
    def test_transform_alone_on_the_raw_topic_tells_the_same_story(self):
        # With no prebuilt stages upstream the transform reads the raw stream
        # directly and does its own geofencing.
        from reeferwatch.brain import Brain
        brain, sim, alerts = Brain(), FleetSim(seed=7), []
        for _ in range(int(40 * 60 / 6.0)):
            for msg in sim.step(6.0):
                alerts += [(o["truck_id"], o["kind"]) for o in brain.ingest(msg) if o["msg_type"] == "alert"]
        self.assertIn(("RW-01", "compressor_fault"), alerts)
        self.assertIn(("RW-01", "budget_at_risk"), alerts)
        self.assertIn(("RW-02", "door_open_outside_zone"), alerts)
        self.assertFalse([a for a in alerts if a[0] in ("RW-04", "RW-05", "RW-06")])


class StageTests(unittest.TestCase):
    def test_alert_fires_once_per_episode_per_group(self):
        bus = MemoryBus()
        got = []
        bus.subscribe("out", lambda t, m: got.append(m))
        alert = Alert(bus, "hot", "v", ">", 0, 60.0, "truck_id", "out")
        for s in range(0, 200, 10):
            alert("in", {"truck_id": "A", "v": 1, "ts": s * 1000})
            alert("in", {"truck_id": "B", "v": -1, "ts": s * 1000})
        self.assertEqual([m["truck_id"] for m in got], ["A"])
        alert("in", {"truck_id": "A", "v": -1, "ts": 200_000})          # episode ends
        for s in range(210, 300, 10):
            alert("in", {"truck_id": "A", "v": 1, "ts": s * 1000})
        self.assertEqual(len(got), 2)

    def test_merge_emits_partial_outside_grace(self):
        bus = MemoryBus()
        got = []
        bus.subscribe("out", lambda t, m: got.append(m))
        merge = Merge(bus, "truck_id", 10.0, "out")
        merge.on_b("b", {"truck_id": "A", "ts": 0, "lat": 1.0})
        merge.on_a("a", {"truck_id": "A", "ts": 5_000, "cabin_temp_c": 5.0})
        merge.on_a("a", {"truck_id": "A", "ts": 60_000, "cabin_temp_c": 5.0})
        self.assertIn("lat", got[0])
        self.assertNotIn("lat", got[1])


class ConfigTests(unittest.TestCase):
    def test_prefix_and_overrides(self):
        old = dict(os.environ)
        try:
            os.environ["RW_PREFIX"] = "team-x"
            self.assertEqual(config.topic("rw.gps.zoned"), "team-x.rw.gps.zoned")
            self.assertEqual(config.group("brain"), "team-x.rw.brain")
            os.environ["RW_TOPIC_GPS_ZONED"] = "team-x.custom"
            self.assertEqual(config.topic("rw.gps.zoned"), "team-x.custom")
        finally:
            os.environ.clear()
            os.environ.update(old)

    def test_underscore_prefix(self):
        old = dict(os.environ)
        try:
            os.environ["RW_PREFIX"] = "mnc_"
            self.assertEqual(config.topic("rw.raw"), "mnc_rw_raw")
            self.assertEqual(config.topic("rw.decisions"), "mnc_rw_decisions")
            self.assertEqual(config.group("transform"), "mnc_rw_transform")
            self.assertEqual(config.topics()["rw.gps.zoned"], "mnc_rw_gps_zoned")
        finally:
            os.environ.clear()
            os.environ.update(old)

    def test_secrets_are_redacted(self):
        config.register_secret("s3cr3t-value")
        self.assertEqual(config.redact("login failed for s3cr3t-value"), "login failed for ***")

    def test_env_file_loads_without_overriding(self):
        old = dict(os.environ)
        path = os.path.join(os.path.dirname(__file__), "_tmp.env")
        try:
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("# comment\nRW_PREFIX=from-file\nRW_KAFKA_PASSWORD='pw-from-file'\nEMPTY=\n")
            os.environ["RW_PREFIX"] = "from-env"
            os.environ.pop("RW_KAFKA_PASSWORD", None)
            self.assertTrue(config.load_env_file(path))
            self.assertEqual(os.environ["RW_PREFIX"], "from-env")
            self.assertEqual(os.environ["RW_KAFKA_PASSWORD"], "pw-from-file")
            config.register_env_secrets()
            self.assertNotIn("pw-from-file", config.redact("auth pw-from-file"))
        finally:
            os.remove(path)
            os.environ.clear()
            os.environ.update(old)


if __name__ == "__main__":
    unittest.main()
