"""Read-only evidence for independently published RouteRecall GTFS geometry."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import sqlite3
import zipfile
from contextlib import closing
from pathlib import Path
from urllib.parse import quote, urlencode

from scripts.artifact_provenance import file_artifact_provenance

PROVIDERS = frozenset({"nrw-openvrr", "vbb", "vrs-gtfs"})

STRUCTURAL_MEMBERS = ("agency.txt", "routes.txt", "stops.txt", "trips.txt", "shapes.txt")
STOP_SEQUENCE = ("trip_id", "stop_sequence", "stop_id")
SUPPORTED_SCHEMAS = {"1", "2"}


def member(archive: zipfile.ZipFile, table: str) -> zipfile.ZipInfo:
    matches = [
        item for item in archive.infolist() if not item.is_dir() and Path(item.filename).name == table
    ]
    if len(matches) != 1:
        raise ValueError(f"{table} must identify exactly one GTFS member")
    return matches[0]


def member_hash(archive: zipfile.ZipFile, table: str) -> str:
    with archive.open(member(archive, table)) as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def stop_sequence_hash(archive: zipfile.ZipFile) -> str:
    digest = hashlib.sha256()
    with archive.open(member(archive, "stop_times.txt")) as stream, io.TextIOWrapper(
        stream, encoding="utf-8-sig", newline="",
    ) as text:
        rows = csv.DictReader(text)
        if not rows.fieldnames or not set(STOP_SEQUENCE).issubset(rows.fieldnames):
            raise ValueError("stop times lack ordered trip/stop identifiers")
        for row in rows:
            values = [row[field] for field in STOP_SEQUENCE]
            if not all(values):
                raise ValueError("stop times contain incomplete trip/stop identifiers")
            digest.update(json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
            digest.update(b"\n")
    return digest.hexdigest()


def file_identity(path: Path) -> tuple[Path, int, int, int, int, int]:
    resolved = path.resolve(strict=True)
    stat = resolved.stat()
    return resolved, stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def inspect_index(path: Path, provider_id: str) -> dict[str, str]:
    identity = file_identity(path)
    resolved = identity[0]
    if not resolved.is_file() or any(Path(str(resolved) + suffix).exists() for suffix in ("-wal", "-journal")):
        raise ValueError("geometry must be a sealed SQLite file")
    with closing(sqlite3.connect(resolved.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError("geometry SQLite integrity check failed")
        metadata = dict(db.execute("SELECT key,value FROM feed_metadata"))
        for key in ("archiveSHA256", "shapesFileSHA256"):
            if not re.fullmatch(r"[a-f0-9]{64}", metadata.get(key, "")):
                raise ValueError(f"geometry is missing current {key} evidence")
        if metadata.get("providerID") != provider_id:
            raise ValueError("geometry provider identity mismatch")
        if metadata.get("schemaVersion") not in SUPPORTED_SCHEMAS:
            raise ValueError("unsupported RouteRecall geometry schema")

        valid = 0
        for encoded, checksum, points in db.execute(
            "SELECT encoded_coordinates,checksum,point_count FROM shapes WHERE is_valid=1"
        ):
            if not isinstance(encoded, bytes) or points < 2 or hashlib.sha256(encoded).hexdigest() != checksum:
                raise ValueError("geometry contains an invalid shape checksum")
            valid += 1
        if not valid:
            raise ValueError("geometry index has no valid shapes")
        inconsistent = db.execute("""
            SELECT 1
            FROM route_patterns AS p
            LEFT JOIN shapes AS s ON s.shape_id=p.shape_id AND s.is_valid=1
            LEFT JOIN routes AS r ON r.route_id=p.route_id
            WHERE p.validation_status='validated' AND (
                s.shape_id IS NULL OR r.route_id IS NULL OR p.stop_count < 2
                OR p.stop_count != (SELECT COUNT(*) FROM pattern_stops WHERE pattern_id=p.pattern_id)
                OR NOT EXISTS (
                    SELECT 1 FROM pattern_trips AS pt JOIN trips AS t USING(trip_id)
                    WHERE pt.pattern_id=p.pattern_id AND t.route_id=p.route_id
                      AND t.direction_id IS p.direction_id AND t.shape_id=p.shape_id
                )
            ) LIMIT 1
        """).fetchone()
        if inconsistent or not db.execute(
            "SELECT 1 FROM route_patterns WHERE validation_status='validated' LIMIT 1"
        ).fetchone():
            raise ValueError("no coherent validated route patterns")
    if file_identity(path) != identity:
        raise ValueError("geometry pointer changed during verification")
    return {key: metadata[key] for key in ("providerID", "schemaVersion", "archiveSHA256", "shapesFileSHA256")}


def compare(
    path: Path, reference_zip: Path, candidate_zip: Path, *, provider_id: str,
    reference_namespace: str, candidate_namespace: str,
) -> dict:
    """Compare two raw inputs for the same externally materialized provider index."""
    result = {"providerID": provider_id, "status": "UNVERIFIED", "copiesCreated": 0}
    try:
        index_identity = file_identity(path)
        index = inspect_index(path, provider_id)
        result["index"] = index
        old_identity, new_identity = file_identity(reference_zip), file_identity(candidate_zip)
        reference_sha, _ = file_artifact_provenance(reference_zip)
        candidate_sha = reference_sha if old_identity == new_identity else file_artifact_provenance(candidate_zip)[0]
        result["candidateArchiveSHA256"] = candidate_sha
        if reference_sha != index["archiveSHA256"]:
            raise ValueError("reference ZIP does not match the mounted index provenance")
        if not reference_namespace or not candidate_namespace:
            raise ValueError("explicit namespace evidence is required")
        if reference_namespace != candidate_namespace:
            return result | {"status": "INCOMPATIBLE", "changedDependencies": ["namespace"]}
        with zipfile.ZipFile(reference_zip) as previous:
            old = {name: member_hash(previous, name) for name in STRUCTURAL_MEMBERS}
            if old["shapes.txt"] != index["shapesFileSHA256"]:
                raise ValueError("reference shapes.txt does not match the mounted index provenance")
            old["stopSequence"] = stop_sequence_hash(previous)
        new = old
        if candidate_sha != reference_sha:
            with zipfile.ZipFile(candidate_zip) as current:
                new = {name: member_hash(current, name) for name in STRUCTURAL_MEMBERS}
                new["stopSequence"] = stop_sequence_hash(current)
        if file_identity(reference_zip) != old_identity or file_identity(candidate_zip) != new_identity:
            raise ValueError("geometry ZIP changed during verification")
        if file_identity(path) != index_identity:
            raise ValueError("mounted geometry changed while checking the input ZIPs")
        changed = sorted(key for key in old if old[key] != new[key])
        return result | {
            "status": "INCOMPATIBLE" if changed else "COMPATIBLE",
            "changedDependencies": changed,
            "candidateShapesSHA256": new["shapes.txt"],
            "indexIdentity": (str(index_identity[0]), *index_identity[1:]),
            "scope": "provider-structural-inputs",
            "requiresConsumerProbe": True,
        }
    except (OSError, ValueError, sqlite3.Error, zipfile.BadZipFile, csv.Error, RuntimeError) as error:
        return result | {"reason": str(error)}


def pin_mounted_indexes(root: Path) -> dict[str, tuple[str, int, int, int, int, int]]:
    pinned = {}
    for provider_id in sorted(PROVIDERS):
        identity = file_identity(root / provider_id / "current/geometry.sqlite")
        if not identity[0].is_relative_to(root):
            raise ValueError(f"{provider_id}: geometry escapes the read-only mount")
        pinned[provider_id] = (str(identity[0]), *identity[1:])
    return pinned


def planner_evidence(contract: dict, verified_candidate) -> dict:
    """Check mount reuse independently of the unified SQLite operation."""
    if set(contract) != PROVIDERS:
        raise ValueError("geometry contract must cover VRR, VBB and VRS")
    results = {}
    for provider_id, inputs in sorted(contract.items()):
        index = Path(inputs["index"])
        result = compare(
            index, Path(inputs["referenceZIP"]), Path(inputs["candidateZIP"]),
            provider_id=provider_id, reference_namespace=inputs["referenceNamespace"],
            candidate_namespace=inputs["candidateNamespace"],
        )
        # VBB's raw input is represented explicitly in the HalteWecker manifest.
        # VRR and VRS use independent feeds and must also pass the consumer probe.
        if provider_id == "vbb":
            source = verified_candidate.sources.get("vbb")
            if source is None or result.get("candidateArchiveSHA256") != source.archive.sha256:
                result.update(status="UNVERIFIED", reason="candidate VBB ZIP is not bound to verified upstream evidence")
        results[provider_id] = result
    return {
        "mountReuseAllowed": all(entry["status"] == "COMPATIBLE" for entry in results.values()),
        "providers": results,
        "requiresConsumerProbe": True,
    }


def probe_consumer(get, root: str, expectations: list[dict]) -> list[dict]:
    """Fail if a real consumer falls back or changes its pinned route and geometry."""
    if {probe["providerID"] for probe in expectations} != PROVIDERS:
        raise ValueError("geometry probes must cover VRR, VBB and VRS")
    results = []
    for probe in expectations:
        city, line = probe["city"], probe["line"]
        route_id, pattern_id = probe["routeID"], probe["patternID"]
        escaped_route = quote(route_id, safe="")
        escaped_pattern = quote(pattern_id, safe="")
        search = get(root + "/v1/lines/search?" + urlencode({"city": city, "line": line}))
        if not any(item["id"] == route_id for item in search["lines"]):
            raise ValueError(f"{city}/{line}: expected route missing from search")
        detail = get(f"{root}/v1/lines/{escaped_route}")["line"]
        if detail["id"] != route_id or not any(row["id"] == pattern_id for row in detail["patterns"]):
            raise ValueError(f"{city}/{line}: expected pattern missing from route details")
        pattern = get(f"{root}/v1/lines/{escaped_route}/patterns/{escaped_pattern}?" + urlencode({"city": city}))["pattern"]
        geometry = get(f"{root}/v2/lines/{escaped_route}/geometry?" + urlencode({
            "city": city, "pattern": pattern_id, "date": probe["date"],
        }))
        selected = next((row for row in geometry["patterns"] if row["id"] == pattern_id), {})
        metadata = selected.get("geometryMetadata", {})
        points = selected.get("geometry", [])
        coordinates_sha = hashlib.sha256(json.dumps(points, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        expected_stops = probe["stopIDs"]
        if (
            not isinstance(expected_stops, list) or len(expected_stops) < 2
            or [stop["id"] for stop in pattern["stops"]] != expected_stops
            or [stop["id"] for stop in selected.get("stops", [])] != expected_stops
            or selected.get("direction") != probe["direction"]
            or selected.get("geometrySource") != "gtfsShapes"
            or metadata.get("providerID") != probe["providerID"]
            or metadata.get("shapeID") != probe["shapeID"]
            or len(points) < 2 or coordinates_sha != probe["coordinatesSHA256"]
        ):
            raise ValueError(f"{city}/{line}: route direction, stop order or selected external shape changed")
        results.append({"providerID": probe["providerID"], "routeID": route_id, "patternID": pattern_id,
                        "shapeID": probe["shapeID"], "pointCount": len(points)})
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", required=True, type=Path)
    parser.add_argument("--reference-zip", required=True, type=Path)
    parser.add_argument("--candidate-zip", required=True, type=Path)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--reference-namespace", required=True)
    parser.add_argument("--candidate-namespace", required=True)
    args = parser.parse_args()
    evidence = compare(
        args.index, args.reference_zip, args.candidate_zip, provider_id=args.provider,
        reference_namespace=args.reference_namespace, candidate_namespace=args.candidate_namespace,
    )
    print(json.dumps(evidence, sort_keys=True))
    raise SystemExit(0 if evidence["status"] == "COMPATIBLE" else 75)


if __name__ == "__main__":
    main()
