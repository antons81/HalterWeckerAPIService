"""Verify published output seals before planning from verified upstream inputs."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from pathlib import Path

from scripts.artifact_provenance import file_artifact_provenance
from scripts.incremental_build_planner import Manifest, Operation, Window, read_object
from scripts.release_state import read_state, verify_candidate_stop_data

# These roles use dedicated artifacts instead of a scoped SQLite import adapter.
OUTPUTS = {
    "kyiv:supplemental-stop-catalog": ("stop-data/stops/kyiv.json",),
    "kyiv-systems": ("stop-data/transit/kyiv-systems.json",),
    "netherlands": ("stop-data/stops/{city}.json", "stop-data/routes/{city}.json", "stop-data/departures/{city}.json"),
    "rnv": ("stop-data/transit/rnv", "stop-data/stops/{city}.json"),
    "swiss": ("stop-data/swiss-static/manifest.json", "stop-data/swiss-static/stops", "stop-data/departures/{city}.json"),
    "vbb": ("stop-data/transit/vbb", "stop-data/stops/{city}.json"),
}


def file_record(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"unsealed published file: {path.name}")
    sha, size = file_artifact_provenance(path)
    return {"sha256": sha, "size": size}


def verify_output_seals(release: Path, metadata: dict) -> None:
    digests = metadata["incrementalBuild"].get("artifactDigests", {})
    if file_record(release / "departures.sqlite") != digests.get("departures.sqlite"):
        raise ValueError("published departures.sqlite checksum or size mismatch")
    # The committed checkpoint predates the shared digest contract on older releases.
    # It seals the same immutable tree and also binds the release metadata.
    state = read_state(release, release.name)
    files = state.get("candidateIntegrity", {}).get("files", {})
    if state["completedStage"] != "commit" or files.get("release-metadata.json") != file_record(
        release / "release-metadata.json"
    ):
        raise ValueError("published metadata is not bound to a committed checkpoint")
    verify_candidate_stop_data(release)


def matches_generator_receipt(release: Path, source_id: str, checksum: str) -> bool:
    receipt = release / "stop-data/provenance/input-artifacts.json"
    if not receipt.is_file():
        return False
    source = read_object(receipt).get("sources", {}).get(source_id, {})
    return source.get("sha256") == checksum


def dutch_window(release: Path, repository: Path, required: Window, checksum: str) -> Window | None:
    from scripts.build_stop_packages import nl_city_ids

    if not matches_generator_receipt(release, "netherlands", checksum):
        return None
    cities = nl_city_ids(json.loads((repository / "config/cities.json").read_text(encoding="utf-8")))
    if not cities:
        return None
    for city in cities:
        read_object(release / "stop-data/routes" / f"{city}.json")
        stops = json.loads((release / "stop-data/stops" / f"{city}.json").read_text(encoding="utf-8"))
        ids = {item["id"] for item in stops}
        departures = read_object(release / "stop-data/departures" / f"{city}.json")["stops"]
        witnessed = {
            date.fromisoformat(row["serviceDate"])
            for key, rows in departures.items() if key in ids
            for row in rows if row.get("p") and row.get("serviceDate")
        }
        in_window = {day for day in witnessed if required.start <= day <= required.end}
        if len(in_window) != (required.end - required.start).days + 1:
            return None
    return required


def verified_baseline(release: Path, baseline: Manifest, candidate: Manifest, repository: Path) -> Manifest:
    """Recover REUSE evidence without changing the published manifest or granting write operations."""

    metadata = read_object(release / "release-metadata.json")
    verify_output_seals(release, metadata)
    sources = dict(baseline.sources)
    for key in ("kyiv:supplemental-stop-catalog", "netherlands"):
        previous = sources.get(key)
        current = candidate.sources.get(key)
        if previous is None or current is None or previous.dependencies != current.dependencies:
            continue
        if not current.content_matches(previous):
            continue
        if key == "netherlands":
            window = dutch_window(release, repository, current.window, previous.archive.sha256) if current.window else None
            if window is None:
                continue
        else:
            if current.window is not None or previous.window is not None:
                continue
            if not matches_generator_receipt(release, key, previous.archive.sha256):
                continue
            path = release / OUTPUTS[key][0]
            stops = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(stops, list) or not any(isinstance(row, dict) and row.get("id") for row in stops):
                continue
            window = None
        operations = (previous.operations or frozenset()) | {Operation.REUSE}
        sources[key] = replace(previous, operations=operations, window=window)
    return replace(baseline, sources=sources)


def source_matrix(repository: Path):
    from scripts.bootstrap_incremental_baseline import source_role
    from scripts.incremental_build_planner import DEPENDENCIES
    from scripts.verified_upstream_manifest import configured_inputs

    for key, config in sorted(configured_inputs(repository).items()):
        role, sql = source_role(key, config)
        if key == "kyiv:supplemental-stop-catalog":
            calendar, reuse = "none", "sealed static output and unchanged inputs"
        elif key == "netherlands":
            calendar, reuse = "all configured cities cover requested service dates", "sealed outputs and generator input receipt"
        elif key in OUTPUTS:
            calendar, reuse = "published schedule evidence required", "unverified output calendar or associations"
        else:
            calendar, reuse = "published window and verified upstream coverage", "requires published operation evidence"
        yield {
            "sourceID": key, "role": role, "sqlOwnership": sql,
            "inputDependencies": "|".join(DEPENDENCIES),
            "outputArtifacts": "|".join(OUTPUTS.get(key, ("stop-data", "departures.sqlite") if sql else ("stop-data",))),
            "calendar": calendar, "reuse": reuse,
            "calendarOnly": "requires published operation evidence" if sql else "not enabled by this proof",
            "scopedUpdate": "existing scoped adapter only" if key in {"cta-chicago", "stm-montreal"} else "not enabled",
        }


if __name__ == "__main__":
    import csv
    import sys

    rows = list(source_matrix(Path(__file__).resolve().parents[1]))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
