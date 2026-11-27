import unittest

from reeferwatch.brain import Brain, BrainConfig, burn_rate, minutes_to_exhaustion, slope_per_min

T0 = 1_800_000_000_000  # any fixed epoch in milliseconds
ZONES = [
    {"name": "Depot", "type": "depot", "lat": 13.0, "lon": 80.0, "radius_m": 1500},
    {"name": "Store", "type": "cold_store", "lat": 13.2, "lon": 80.0, "radius_m": 800},
]
ROAD = (13.1, 80.0)   # outside both zones


def reading(sec, temp, *, door=False, amps=8.5, pos=ROAD, speed=50.0, **extra):
    msg = {"msg_type": "fused", "truck_id": "T1", "shipment_id": "S1", "ts": T0 + int(sec * 1000),
           "product_class": "vaccine", "cabin_temp_c": temp, "setpoint_c": 5.0,
           "limit_low_c": 2.0, "limit_high_c": 8.0, "door_open": door, "compressor_a": amps,
           "lat": pos[0], "lon": pos[1], "speed_kmph": speed,
           "dest_name": "Customer", "dest_lat": 14.5, "dest_lon": 80.0}
    msg.update(extra)
    return msg


def feed(brain, readings):
    out = []
    for msg in readings:
        out.extend(brain.ingest(msg))
    return out


def kinds(out):
    return [m["kind"] for m in out if m["msg_type"] == "alert"]


def last_state(out):
    return [m for m in out if m["msg_type"] == "shipment_state"][-1]


class MathTests(unittest.TestCase):
    def test_burn_rate(self):
        self.assertEqual(burn_rate(5.0, 2.0, 8.0, 2.0), 0.0)
        self.assertEqual(burn_rate(8.0, 2.0, 8.0, 2.0), 0.0)
        self.assertEqual(burn_rate(10.0, 2.0, 8.0, 2.0), 2.0)   # 1 + 2/2
        self.assertEqual(burn_rate(1.0, 2.0, 8.0, 2.0), 1.5)    # too cold also counts

    def test_slope(self):
        samples = [(i * 10.0, 5.0 + 0.1 * i * 10.0 / 60.0) for i in range(30)]
        self.assertAlmostEqual(slope_per_min(samples, 60.0), 0.1, places=6)
        self.assertEqual(slope_per_min(samples[:3], 60.0), 0.0)  # too short a span

    def test_projection_stable_in_range_never_runs_out(self):
        self.assertIsNone(minutes_to_exhaustion(5.0, 0.0, 60.0, 8.0, 2.0, 2.0))

    def test_projection_over_limit_and_steady(self):
        self.assertAlmostEqual(minutes_to_exhaustion(10.0, 0.0, 60.0, 8.0, 2.0, 2.0), 30.0)

    def test_projection_rising_matches_numeric_integration(self):
        temp, slope, budget = 6.0, 0.1, 60.0
        predicted = minutes_to_exhaustion(temp, slope, budget, 8.0, 2.0, 2.0)
        t, used, dt = 0.0, 0.0, 0.001
        while used < budget:
            used += burn_rate(temp + slope * t, 2.0, 8.0, 2.0) * dt
            t += dt
        self.assertAlmostEqual(predicted, t, delta=0.05)

    def test_projection_recovering(self):
        # 1 C over and cooling 0.5 C/min: back in range in 2 min, far inside a 60 min budget.
        self.assertIsNone(minutes_to_exhaustion(9.0, -0.5, 60.0, 8.0, 2.0, 2.0))
        self.assertEqual(minutes_to_exhaustion(9.0, 0.0, 0.0, 8.0, 2.0, 2.0), 0.0)


class BrainTests(unittest.TestCase):
    def setUp(self):
        self.brain = Brain(zones=ZONES)

    def test_normal_readings_raise_nothing(self):
        out = feed(self.brain, [reading(s, 5.0 + 0.3 * ((s // 60) % 2)) for s in range(0, 1800, 10)])
        self.assertEqual(kinds(out), [])
        state = last_state(out)
        self.assertEqual(state["status"], "ok")
        self.assertEqual(state["budget_left_min"], 60.0)
        self.assertTrue(state["arrives_inside_budget"])
        self.assertIsNotNone(state["eta_min"])

    def test_budget_integrates_degree_weighted_minutes(self):
        out = feed(self.brain, [reading(s, 10.0) for s in range(0, 601, 10)])  # 10 min at 2x
        state = last_state(out)
        self.assertAlmostEqual(state["budget_used_min"], 20.0, delta=0.1)
        self.assertAlmostEqual(state["minutes_out_of_range"], 10.0, delta=0.1)
        self.assertIn("temp_excursion", kinds(out))

    def test_door_open_outside_zone_alerts_after_two_minutes(self):
        out = feed(self.brain, [reading(s, 5.0, door=True, speed=0.0) for s in range(0, 115, 10)])
        self.assertNotIn("door_open_outside_zone", kinds(out))
        out = feed(self.brain, [reading(s, 5.0, door=True, speed=0.0) for s in range(120, 200, 10)])
        self.assertEqual(kinds(out).count("door_open_outside_zone"), 1)
        alert = [m for m in out if m["msg_type"] == "alert"][0]
        self.assertIn("Call the driver", alert["action"])

    def test_door_open_inside_depot_is_not_an_alert(self):
        out = feed(self.brain, [reading(s, 5.0, door=True, speed=0.0, pos=(13.0, 80.0)) for s in range(0, 600, 10)])
        self.assertEqual(kinds(out), [])
        self.assertEqual(last_state(out)["zone"], "Depot")

    def test_zone_tag_from_upstream_geofence_is_used(self):
        tagged = [reading(s, 5.0, door=True, speed=0.0, zone="Depot", zone_type="depot") for s in range(0, 600, 10)]
        self.assertEqual(kinds(feed(self.brain, tagged)), [])

    def test_compressor_fault_then_risk_with_divert(self):
        rows = [reading(s, 5.0 + 0.12 * s / 60.0, amps=0.4) for s in range(0, 1500, 10)]
        out = feed(self.brain, rows)
        got = kinds(out)
        self.assertIn("compressor_fault", got)
        self.assertIn("budget_at_risk", got)
        self.assertLess(got.index("compressor_fault"), got.index("budget_at_risk"))
        self.assertEqual(got.count("compressor_fault"), 1)            # raised once, not every reading
        risk = [m for m in out if m.get("kind") == "budget_at_risk"][0]
        self.assertIn("Store", risk["action"])
        state = last_state(out)
        self.assertFalse(state["arrives_inside_budget"])
        self.assertEqual(state["status"], "at_risk")
        self.assertEqual(state["nearest_cold_store"], "Store")

    def test_normal_compressor_cycle_is_not_a_fault(self):
        # Off-cycle: low current while the cabin drifts up inside the thermostat band.
        rows = [reading(s, 4.5 + 0.1 * s / 60.0, amps=0.8) for s in range(0, 590, 10)]
        self.assertEqual(kinds(feed(self.brain, rows)), [])

    def test_slow_drift_with_compressor_running(self):
        rows = [reading(s, 6.2 + 0.04 * s / 60.0, amps=8.6) for s in range(0, 900, 10)]
        self.assertIn("seal_leak", kinds(feed(self.brain, rows)))

    def test_budget_exhausted(self):
        out = feed(self.brain, [reading(s, 12.0) for s in range(0, 1300, 10)])  # 3x burn, 60 min budget
        self.assertIn("budget_exhausted", kinds(out))
        state = last_state(out)
        self.assertEqual(state["status"], "breach")
        self.assertEqual(state["budget_left_min"], 0.0)

    def test_duplicates_and_long_gaps_are_not_integrated(self):
        feed(self.brain, [reading(0, 10.0), reading(10, 10.0)])
        self.assertEqual(self.brain.ingest(reading(10, 10.0)), [])        # duplicate timestamp
        out = feed(self.brain, [reading(4000, 10.0)])                     # gap longer than max_gap_s
        self.assertLess(last_state(out)["budget_used_min"], 1.0)

    def test_new_shipment_resets_budget(self):
        feed(self.brain, [reading(s, 10.0) for s in range(0, 600, 10)])
        out = feed(self.brain, [reading(700, 5.0, shipment_id="S2")])
        self.assertEqual(last_state(out)["budget_used_min"], 0.0)

    def test_gps_only_messages_update_position(self):
        self.brain.ingest({"msg_type": "gps", "truck_id": "T1", "ts": T0, "lat": 13.0, "lon": 80.0, "speed_kmph": 0.0})
        out = self.brain.ingest({k: v for k, v in reading(5, 5.0).items() if k not in ("lat", "lon", "speed_kmph")})
        self.assertEqual(last_state(out)["zone"], "Depot")

    def test_delivery_stops_the_budget(self):
        at_customer = dict(pos=(14.5, 80.0), speed=0.0, door=True)
        zones = ZONES + [{"name": "Customer", "type": "customer", "lat": 14.5, "lon": 80.0, "radius_m": 1500}]
        brain = Brain(zones=zones)
        out = feed(brain, [reading(s, 9.5, **at_customer) for s in range(0, 600, 10)])
        self.assertEqual(last_state(out)["status"], "delivered")
        self.assertEqual(kinds(out), [])

    def test_nested_and_renamed_join_output_is_accepted(self):
        flat = reading(0, 5.0, pos=(13.0, 80.0), speed=0.0)
        gps_keys = ("lat", "lon", "speed_kmph")
        nested = {"a": {k: v for k, v in flat.items() if k not in gps_keys},
                  "b": {"truck_id": "T1", "ts": flat["ts"], "lat_b": 13.0, "lon_b": 80.0, "speed_kmph": 0.0}}
        brain = Brain(BrainConfig(aliases={"lat_b": "lat", "lon_b": "lon"}), zones=ZONES)
        self.assertEqual(last_state(brain.ingest(nested))["zone"], "Depot")

    def test_bad_messages_are_ignored(self):
        self.assertEqual(self.brain.ingest({}), [])
        self.assertEqual(self.brain.ingest({"truck_id": "T1"}), [])
        self.assertEqual(self.brain.ingest({"truck_id": "T1", "ts": "yesterday", "cabin_temp_c": 5}), [])


if __name__ == "__main__":
    unittest.main()
