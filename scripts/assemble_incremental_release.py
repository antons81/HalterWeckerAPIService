"""Assemble a detached experimental release from a verified package inventory.

Created by Anton on 2026-11-30.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
from argparse import Namespace
from pathlib import Path

from scripts import incremental_unified_sqlite as stage
from scripts.disk_budget import GIB, free_bytes, guard_threshold_bytes
from scripts.incremental_artifacts import BuildBlocked, record, regular_file, write_json
from scripts.incremental_build_planner import Manifest, disk_plan, identifier, read_object
from scripts.incremental_workspace import workspace
from scripts.validate_release_consistency import validate_release

REQUIRED = {
    "release-metadata.json", "gtfs-artifacts.json", "stop-data/manifest.json",
    "stop-data/cities.json", "stop-data/transit-radar-cities.json",
}


def verify_local_references(value, inventory: dict) -> None:
    if isinstance(value, list):
        for item in value:
            verify_local_references(item, inventory)
    elif isinstance(value, dict):
        for key, item in value.items():
            if key in {"path", "pinnedPath", "databasePath", "artifactPath"}:
                if not isinstance(item, str) or item not in inventory:
                    raise BuildBlocked("artifact manifest references bytes outside the detached inventory")
            else:
                verify_local_references(item, inventory)


def verify_packages(package_root: Path, inventory: dict, payload: dict, release_id: str) -> dict:
    if not REQUIRED <= inventory.keys():
        raise BuildBlocked("required production package files are missing")
    for name, expected in inventory.items():
        if name in (stage.DATABASE, stage.RECEIPT, "release-state.json") or name.endswith(("-wal", "-shm", "-journal")):
            raise BuildBlocked("package inventory includes mutable release state")
        if record(regular_file(package_root, name)) != expected:
            raise BuildBlocked("package checksum mismatch")
    metadata = read_object(regular_file(package_root, "release-metadata.json"))
    manifest = read_object(regular_file(package_root, "stop-data/manifest.json"))
    if metadata.get("releaseID") != release_id or manifest.get("releaseID") != release_id:
        raise BuildBlocked("package generation differs from requested release")
    if not isinstance(manifest.get("version"), str) or not manifest.get("cities"):
        raise BuildBlocked("stop-data manifest is incomplete")
    for name in inventory:
        if name.endswith("-artifacts.json") or name == "release-metadata.json":
            verify_local_references(read_object(regular_file(package_root, name)), inventory)
    provenance = (metadata.get("sourceArtifacts") or {}) | (metadata.get("inputProvenance") or {})
    sources = Manifest.parse(payload, baseline=False).sources
    if set(provenance) != set(sources) or any(
        provenance[key].get("sha256") != source.archive.sha256 or source.archive.sha256 is None
        for key, source in sources.items()
    ):
        raise BuildBlocked("package source provenance differs from planned accepted archives")
    windows = {key: payload["sources"][key]["requiredWindow"] for key in sources}
    if metadata.get("sourceCalendarWindows") != windows or manifest.get("sourceCalendarWindows") != windows:
        raise BuildBlocked("package calendar evidence differs from the planned windows")
    for city in manifest["cities"]:
        if "stop-data/" + city["url"] not in inventory:
            raise BuildBlocked(f"city package is missing for {city['id']}")
    return manifest


def assemble(data_root: Path, inputs: Path, packages: Path, inventory: dict,
             output: Path, minimum: int = 20, *, consumer_preflight=None) -> dict:
    root = data_root.resolve(strict=True)
    packages = packages.resolve(strict=True)
    output = output.parent.resolve(strict=True) / output.name
    if output.is_symlink() or output.exists() or output == root or root in output.parents:
        raise BuildBlocked("output must be a new detached directory")
    if root.stat().st_dev != output.parent.stat().st_dev:
        raise BuildBlocked("candidate must be on the data filesystem")
    release_id = identifier(output.name, "candidate ID")
    payload = read_object(inputs)
    manifest = verify_packages(packages, inventory, payload, release_id)
    # Preserve the original input directory for relative pinned archive references.
    payload_path = inputs.resolve(strict=True)
    baseline_db, _ = stage.pin_database((root / "current-release").resolve(strict=True))
    initial = free_bytes(output.parent)
    budget = disk_plan({"operation": stage.Operation.SCOPED_UPDATE}, payload.get("diskEstimates", {}),
                       baseline_db.stat().st_size, min(initial, 100 * GIB), minimum)
    if budget["status"] != "PASS" or budget["additionalBytes"] > 70 * GIB:
        raise BuildBlocked("combined candidate exceeds its disk budget")
    if sum(item["size"] for item in inventory.values()) > budget["artifactsBytes"]:
        raise BuildBlocked("artifact copies exceed the planned allowance")
    peak = 0

    def check_disk():
        nonlocal peak
        available = free_bytes(output.parent)
        peak = max(peak, initial - available)
        if available < guard_threshold_bytes(minimum) or peak > budget["additionalBytes"]:
            raise BuildBlocked("combined candidate exceeded the disk forecast or reserve")

    with workspace(output.parent, ".phase41-release-") as (private, _lease):
        target = Path(private) / release_id
        report = stage.execute(Namespace(data_root=root, inputs=payload_path, output=target,
                                        minimum_free_gib=minimum, release_manifest=manifest))
        if report["status"] == "NOOP":
            return report | {
                "sqliteOperation": report.get("operation", "NOOP"),
                "geometryOperation": "NOT_EVALUATED",
                "runtimeIndexOperation": "NOT_EVALUATED",
                "candidateReadiness": "NOT_EVALUATED",
            }
        peak = max(peak, report["peak_disk_usage"])
        for name, expected in sorted(inventory.items()):
            source = regular_file(packages, name)
            destination = target / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            with source.open("rb") as reader, destination.open("xb") as writer:
                while block := reader.read(1024 * 1024):
                    writer.write(block)
                    check_disk()
            if record(destination) != expected:
                raise BuildBlocked("package changed while copying")
        validate_release(target)
        consumer_report = consumer_preflight(target, baseline_db.parent) if consumer_preflight else None
        if consumer_report is not None and consumer_report.get("status") != "PASS":
            raise BuildBlocked("existing consumer preflight did not pass")
        check_disk()
        write_json(target / "phase41-assembly.json", {
            "validation": "release-consistency", "consumerPreflight": consumer_report, "activation": False,
        })
        output.mkdir()
        try:
            os.replace(target, output)
        except BaseException:
            output.rmdir()
            raise
    geometry_operation = consumer_report.get("geometryOperation", "NOT_EVALUATED") if consumer_report else "NOT_EVALUATED"
    runtime_index_operation = consumer_report.get("runtimeIndexOperation", "NOT_EVALUATED") if consumer_report else "NOT_EVALUATED"
    candidate_readiness = (
        "READY" if consumer_report and consumer_report.get("status") == "PASS"
        else "BLOCKED" if consumer_report else "NOT_EVALUATED"
    )
    return report | {
        "status": "ASSEMBLED_CONSISTENCY_CHECKED",
        "peak_disk_usage": peak,
        "sqliteOperation": report.get("operation"),
        "geometryOperation": geometry_operation,
        "runtimeIndexOperation": runtime_index_operation,
        "candidateReadiness": candidate_readiness,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("data-root", "inputs", "packages", "inventory", "output"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=20)
    parser.add_argument("--consumer-preflight", action="store_true",
                        help="run existing Docker consumer validation in the local environment")
    parser.add_argument("--geometry-probes", type=Path, help="Pinned consumer expectations for enabled geometry providers")
    parser.add_argument("--external-geometry-contract", type=Path)
    args = parser.parse_args()
    if (args.consumer_preflight and not (args.geometry_probes and args.external_geometry_contract)
            or not args.consumer_preflight and (args.geometry_probes or args.external_geometry_contract)):
        parser.error("consumer preflight requires both the geometry contract and the consumer probes")
    preflight = None
    if args.consumer_preflight:
        from scripts.external_geometry_compatibility import planner_evidence
        from scripts.validate_shared_release_consumers import validate_release_pair

        geometry = planner_evidence(read_object(args.external_geometry_contract),
                                    Manifest.parse(read_object(args.inputs), baseline=False))
        if not geometry["mountReuseAllowed"]:
            raise BuildBlocked("external geometry compatibility is unverified or incompatible")
        probes = json.loads(args.geometry_probes.read_text(encoding="utf-8"))

        def preflight(candidate, baseline):
            result = validate_release_pair(
                candidate, baseline, (), (), "static-departures-api", "routerecall-api",
                geometry_probes=probes,
                expected_geometry_indexes={key: row["indexIdentity"] for key, row in geometry["providers"].items()},
            )
            return result | {
                "geometryOperation": geometry["geometryOperation"],
                "runtimeIndexOperation": geometry["runtimeIndexOperation"],
                "candidateReadiness": "READY" if result.get("status") == "PASS" else "BLOCKED",
                "geometryRegistrySHA256": geometry.get("registrySHA256"),
            }

    print(json.dumps(assemble(args.data_root, args.inputs, args.packages,
                             read_object(args.inventory), args.output, args.minimum_free_gib,
                             consumer_preflight=preflight)))


if __name__ == "__main__":
    main()
