#!/usr/bin/env python3
"""Run the standard stop-data builders with verified regional package reuse."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import build_stop_packages as builders
from scripts.austrian_sources import load_austrian_sources
from scripts.regional_stop_package_cache import cached_regional_packages


def main(argv: list[str] | None = None) -> None:
    args = builders.parse_build_stop_packages_args(argv)
    cache_root = Path(args.gtfs_cache_root).parent
    swiss_builder = builders.build_swiss_stop_packages
    austrian_builder = builders.build_austrian_stop_packages_from_sources
    nl_stops = builders.build_nl_stop_packages
    nl_routes = builders.build_nl_route_index
    nl_departures = builders.build_nl_departure_index

    def swiss(archive, cities, output):
        return cached_regional_packages(
            "swiss", [("swiss", archive)], cities, {}, output, cache_root,
            lambda target: swiss_builder(archive, cities, target),
        )

    def austria(archives, cities, output, registry=None, component_years_by_source=None):
        registry = registry or load_austrian_sources()
        inputs = [
            (f"{source}:{index}", archive)
            for source, value in archives.items()
            for index, archive in enumerate(value if isinstance(value, list) else [value])
        ]
        return cached_regional_packages(
            "austria", inputs, [city for city in cities if city.get("packageMode") == "austrian"],
            {"registry": registry, "componentYears": component_years_by_source},
            output, cache_root,
            lambda target: austrian_builder(archives, cities, target, registry, component_years_by_source),
        )

    def netherlands(archive, cities, output):
        def build(target):
            manifest = nl_stops(archive, cities, target)
            builders.timed_stage("netherlands", "routes", lambda: nl_routes(archive, cities, target))
            builders.timed_stage("netherlands", "departures", lambda: nl_departures(archive, cities, target))
            return manifest

        return cached_regional_packages(
            "netherlands", [("netherlands", archive)],
            [city for city in cities if str(city["id"]) in builders.nl_city_ids(cities)],
            {}, output, cache_root, build, include_departures=True,
        )

    # The Netherlands cache restores all three outputs together.
    builders.build_swiss_stop_packages = swiss
    builders.build_austrian_stop_packages_from_sources = austria
    builders.build_nl_stop_packages = netherlands
    builders.build_nl_route_index = lambda *_args: None
    builders.build_nl_departure_index = lambda *_args: None
    try:
        builders.main(argv)
    finally:
        builders.build_swiss_stop_packages = swiss_builder
        builders.build_austrian_stop_packages_from_sources = austrian_builder
        builders.build_nl_stop_packages = nl_stops
        builders.build_nl_route_index = nl_routes
        builders.build_nl_departure_index = nl_departures


if __name__ == "__main__":
    main()
