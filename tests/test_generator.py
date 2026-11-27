import json
import unittest

from reeferwatch import fleet
from reeferwatch.generator import FleetSim


def run(minutes: float, dt: float = 6.0, seed: int = 7) -> list[dict]:
    sim = FleetSim(seed=seed)
    out: list[dict] = []
    for _ in range(int(minutes * 60 / dt)):
        out.extend(sim.step(dt))
    return out


class GeneratorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.msgs = run(30)

    def reefer(self, truck_id):
        return [m for m in self.msgs if m["msg_type"] == "reefer" and m["truck_id"] == truck_id]

    def test_same_seed_gives_same_messages(self):
        self.assertEqual(json.dumps(run(5)), json.dumps(run(5)))
        self.assertNotEqual(json.dumps(run(5)), json.dumps(run(5, seed=8)))

    def test_messages_are_flat_and_labelled_simulated(self):
        for m in self.msgs:
            self.assertEqual(m["source"], "simulated")
            for value in m.values():
                self.assertIsInstance(value, (str, int, float, bool))
        self.assertEqual({m["msg_type"] for m in self.msgs}, {"gps", "reefer", "can"})

    def test_every_truck_reports(self):
        ids = {m["truck_id"] for m in self.msgs if m["msg_type"] == "gps"}
        self.assertEqual(ids, {t["truck_id"] for t in fleet.TRUCKS})

    def test_compressor_failure_scenario(self):
        late = self.reefer("RW-01")[-20:]
        self.assertTrue(all(m["compressor_a"] < 1.0 for m in late))
        self.assertGreater(late[-1]["cabin_temp_c"], 7.0)
        self.assertFalse(any(m["door_open"] for m in self.reefer("RW-01")))

    def test_door_left_open_scenario(self):
        rows = self.reefer("RW-02")
        open_rows = [m for m in rows if m["door_open"]]
        self.assertGreater(len(open_rows), 60)                 # more than six simulated minutes
        self.assertGreater(max(m["cabin_temp_c"] for m in rows), 4.0)
        self.assertLess(rows[-1]["cabin_temp_c"], 4.0)         # recovers after the door closes

    def test_normal_trip_stays_in_range(self):
        for truck_id in ("RW-05", "RW-06"):
            for m in self.reefer(truck_id):
                self.assertLessEqual(m["temp_over_limit_c"], 0.0)
                self.assertFalse(m["door_open"])

    def test_trucks_move_along_their_routes(self):
        gps = [m for m in self.msgs if m["msg_type"] == "gps" and m["truck_id"] == "RW-06"]
        self.assertNotEqual((gps[0]["lat"], gps[0]["lon"]), (gps[-1]["lat"], gps[-1]["lon"]))
        self.assertTrue(all(0 <= m["speed_kmph"] < 80 for m in gps))


if __name__ == "__main__":
    unittest.main()
