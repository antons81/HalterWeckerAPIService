#!/usr/bin/env python3

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from build_swiss_departure_index import stop_payload_matches, stop_time_targets, transport_type


class SwissDepartureIndexTests(unittest.TestCase):
    def test_maps_standard_and_extended_swiss_route_types(self) -> None:
        self.assertEqual(transport_type("0"), "tram")
        self.assertEqual(transport_type("109"), "train")
        self.assertEqual(transport_type("700"), "bus")
        self.assertEqual(transport_type("900"), "tram")

    def test_rejects_unknown_route_type(self) -> None:
        self.assertIsNone(transport_type("not-a-route-type"))
        self.assertIsNone(transport_type("1700"))

    def test_base_stop_consumes_station_group_stop_times(self) -> None:
        stops = {
            "ch:1:sloid:7785": {
                "parent_station": "Parentch:1:sloid:7785",
                "platform_code": "",
            },
            "ch:1:sloid:7785:0:75435": {
                "parent_station": "Parentch:1:sloid:7785",
                "platform_code": "3",
            },
        }

        targets = stop_time_targets(stops, stops)

        self.assertEqual(targets["ch:1:sloid:7785"], ["ch:1:sloid:7785"])
        self.assertEqual(
            targets["ch:1:sloid:7785:0:75435"],
            ["ch:1:sloid:7785", "ch:1:sloid:7785:0:75435"],
        )

    def test_platform_stop_does_not_consume_sibling_stop_times(self) -> None:
        stops = {
            "ch:1:sloid:7785:0:75435": {
                "parent_station": "Parentch:1:sloid:7785",
                "platform_code": "3",
            },
            "ch:1:sloid:7785:0:530727": {
                "parent_station": "Parentch:1:sloid:7785",
                "platform_code": "4",
            },
        }

        targets = stop_time_targets(stops, stops)

        self.assertEqual(targets["ch:1:sloid:7785:0:75435"], ["ch:1:sloid:7785:0:75435"])
        self.assertEqual(targets["ch:1:sloid:7785:0:530727"], ["ch:1:sloid:7785:0:530727"])

    def test_unchanged_stop_file_is_reusable_when_only_fetch_time_changes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="haltewecker-swiss-stop-reuse-") as temporary:
            previous_path = Path(temporary) / "stop.json"
            previous = {
                "staticFeed": {"version": "20261218", "fetchedAt": "2026-12-18T04:31:08Z"},
                "timezone": "Europe/Zurich",
                "stop": {"id": "S1", "name": "Central", "platform": "2"},
                "departures": [{"tripId": "T1", "departureTime": "08:10:00"}],
            }
            previous_path.write_text(json.dumps(previous), encoding="utf-8")
            current = {
                **previous,
                "staticFeed": {"version": "20261218", "fetchedAt": "2026-12-24T05:00:00Z"},
            }

            self.assertTrue(stop_payload_matches(previous_path, current))
            self.assertEqual(current["staticFeed"]["fetchedAt"], "2026-12-24T05:00:00Z")

            current["departures"] = [{"tripId": "T1", "departureTime": "08:11:00"}]
            self.assertFalse(stop_payload_matches(previous_path, current))


if __name__ == "__main__":
    unittest.main()
