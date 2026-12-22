"""Tests for the filter rules and the expected aggregates of project 18.

Run with:  python3 -m unittest discover -s tests -v
"""

import json
import os
import unittest

import filter_rules as rules

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
FALLBACK = os.path.join(ROOT, "data", "fallback", "opensky-states-20261222T054807Z.json")
MIXED = os.path.join(ROOT, "data", "test-fixtures", "mixed-snapshot.json")


def load(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


class RealSnapshotTest(unittest.TestCase):
    """The saved response from the live API, captured 2026-12-22T05:48:07Z."""

    def setUp(self):
        self.doc = load(FALLBACK)

    def test_snapshot_is_well_formed(self):
        self.assertEqual(self.doc["time"], 1797917744)
        self.assertEqual(len(self.doc["states"]), 3)
        for state in self.doc["states"]:
            self.assertEqual(len(state), 17)

    def test_counts(self):
        counts = rules.classify_snapshot(self.doc)
        self.assertEqual(counts["total"], 3)
        self.assertEqual(counts["kept"], 3)
        self.assertEqual(counts["dropped"], 0)

    def test_no_aircraft_on_the_ground(self):
        """The case the filter test has to cover explicitly: nothing to drop, and nothing dropped wrongly."""
        counts = rules.classify_snapshot(self.doc)
        self.assertEqual(counts[rules.DROP_ON_GROUND], 0)
        self.assertEqual(counts[rules.DROP_NULL_ALTITUDE], 0)
        self.assertEqual(counts[rules.DROP_NULL_VELOCITY], 0)
        self.assertEqual(counts[rules.DROP_NO_COUNTRY], 0)

    def test_aggregates(self):
        rows = rules.aggregate(self.doc)
        self.assertEqual(len(rows), 3)
        by_country = {row["origin_country"]: row for row in rows}
        self.assertEqual(set(by_country), {"Turkey", "Ukraine", "Russian Federation"})
        self.assertAlmostEqual(by_country["Turkey"]["avg_altitude_m"], 11277.6)
        self.assertAlmostEqual(by_country["Ukraine"]["avg_altitude_m"], 10668.0)
        self.assertAlmostEqual(by_country["Russian Federation"]["avg_altitude_m"], 9746.0)
        self.assertAlmostEqual(by_country["Turkey"]["avg_velocity_ms"], 248.6)

    def test_window_bounds(self):
        start, end = rules.window_bounds(self.doc["time"])
        self.assertEqual(start, "2026-12-22T05:35:00Z")
        self.assertEqual(end, "2026-12-22T05:40:00Z")


class MixedFixtureTest(unittest.TestCase):
    """The hand built fixture, which adds one grounded aircraft and one with a null altitude."""

    def setUp(self):
        self.doc = load(MIXED)

    def test_fixture_is_labelled_as_hand_built(self):
        self.assertIn("Hand built fixture", self.doc["_note"])

    def test_counts(self):
        counts = rules.classify_snapshot(self.doc)
        self.assertEqual(counts["total"], 4)
        self.assertEqual(counts["kept"], 2)
        self.assertEqual(counts["dropped"], 2)
        self.assertEqual(counts[rules.DROP_ON_GROUND], 1)
        self.assertEqual(counts[rules.DROP_NULL_ALTITUDE], 1)

    def test_kept_records_are_the_airborne_ones(self):
        kept = rules.kept_records(self.doc)
        self.assertEqual([state[0] for state in kept], ["4bb104", "5082f0"])

    def test_aggregates_ignore_dropped_records(self):
        rows = rules.aggregate(self.doc)
        by_country = {row["origin_country"]: row for row in rows}
        self.assertEqual(set(by_country), {"Turkey", "Ukraine"})
        self.assertEqual(by_country["Turkey"]["aircraft"], 1)
        self.assertAlmostEqual(by_country["Turkey"]["avg_altitude_m"], 11277.6)


class EdgeCaseTest(unittest.TestCase):
    """Small hand built states for the rules that the two samples above do not reach."""

    def state(self, country="Turkey", altitude=1000.0, on_ground=False, velocity=100.0):
        return ["000000", "TEST    ", country, 0, 0, 31.0, 30.0, altitude, on_ground, velocity,
                0.0, 0.0, None, 1050.0, "0000", False, 0]

    def test_all_on_the_ground(self):
        doc = {"time": 1797917744, "states": [self.state(on_ground=True), self.state(on_ground=True)]}
        counts = rules.classify_snapshot(doc)
        self.assertEqual(counts["kept"], 0)
        self.assertEqual(counts["dropped"], 2)
        self.assertEqual(rules.aggregate(doc), [])

    def test_string_boolean_from_the_nifi_attribute(self):
        doc = {"time": 1797917744, "states": [self.state(on_ground="false"), self.state(on_ground="true")]}
        counts = rules.classify_snapshot(doc)
        self.assertEqual(counts["kept"], 1)
        self.assertEqual(counts[rules.DROP_ON_GROUND], 1)

    def test_blank_country_is_dropped(self):
        doc = {"time": 1797917744, "states": [self.state(country=""), self.state(country="   ")]}
        counts = rules.classify_snapshot(doc)
        self.assertEqual(counts["kept"], 0)
        self.assertEqual(counts[rules.DROP_NO_COUNTRY], 2)

    def test_null_velocity_is_dropped(self):
        doc = {"time": 1797917744, "states": [self.state(velocity=None)]}
        self.assertEqual(rules.classify_snapshot(doc)["kept"], 0)

    def test_empty_states_is_not_an_error(self):
        counts = rules.classify_snapshot({"time": 1797917744, "states": None})
        self.assertEqual(counts["total"], 0)
        self.assertEqual(counts["kept"], 0)


if __name__ == "__main__":
    unittest.main()
