"""Assemble a detached experimental release from a verified package inventory.

Created by Anton on 2026-11-30.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import tempfile
from argparse import Namespace
from pathlib import Path

from scripts import incremental_unified_sqlite as stage
from scripts.disk_budget import (
    GIB, MINIMUM_FREE_GIB, DiskBudgetExceeded, current_operation, free_bytes,
    guard_threshold_bytes, manifest_input_paths, operation_context,
)
from scripts.incremental_artifacts import BuildBlocked, record, regular_file, write_json
from scripts.incremental_build_planner import Manifest, disk_plan, identifier, read_object
from scripts.incremental_workspace import workspace
from scripts.validate_release_consistency import validate_release

REQUIRED = {
    "release-metadata.json", "gtfs-artifacts.json", "stop-data/manifest.json",
    "stop-data/cities.json", "stop-data/transit-radar-cities.json",
}

RELEASE_METADATA_OUTPUTS = {
    "release-metadata.json", "gtfs-artifacts.json", "stop-data/manifest.json",
    "stop-data/cities.json", "stop-data/transit-radar-cities.json",
    "stop-data/attributions.json", "stop-data/provenance",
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


def _path_is_in_contract(path: str, contracts: set[str]) -> bool:
    return any(path == contract or path.startswith(contract.rstrip("/") + "/") for contract in contracts)


def artifact_output_contracts(plan: dict, inspected: dict, package_root: Path,
                              inventory: dict) -> set[str]:
    from scripts.artifact_only_operations import (
        configured_artifact_adapters,
        output_paths_for_source,
        source_dependency_fingerprint,
        validate_rnv_dependency_evidence,
    )
    from scripts.artifact_reuse_evidence import generator_receipt

    contracts = set(RELEASE_METADATA_OUTPUTS)
    registry = stage.source_registry(stage.REPO)
    configured = configured_artifact_adapters(stage.REPO, registry)
    for source_id, decision in plan.get("artifactSources", {}).items():
        if decision.get("operation") not in {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}:
            continue
        adapter_id = decision.get("artifactAdapter")
        adapter = configured.get(source_id)
        current = inspected["candidate"].sources.get(source_id)
        previous = inspected.get("baseline").sources.get(source_id) if inspected.get("baseline") else None
        if not adapter_id or not adapter or not current or not previous:
            raise BuildBlocked(f"{source_id}: artifact rebuild lacks a configured baseline adapter")
        expected_dependencies = source_dependency_fingerprint(
            adapter_id, stage.REPO, adapter.get("source", {}),
        )
        if current.artifact_dependencies != expected_dependencies:
            raise BuildBlocked(f"{source_id}: artifact generator/configuration fingerprint is stale")
        new_receipt = generator_receipt(package_root, source_id)
        old_receipt = generator_receipt(inspected["release"], source_id)
        for label, receipt in (("candidate", new_receipt), ("baseline", old_receipt)):
            receipt_paths = output_paths_for_source(
                source_id, adapter_id, stage.REPO,
                package_root if label == "candidate" else inspected["release"], receipt,
            )
            output_root = package_root if label == "candidate" else inspected["release"]
            for relative in receipt_paths:
                path = output_root / relative
                if path.is_dir() and not path.is_symlink():
                    outputs = [item for item in path.rglob("*") if item.is_file()]
                    if not outputs or any(item.is_symlink() for item in outputs):
                        raise BuildBlocked(f"{source_id}: owned artifact directory is empty or unsafe")
                    relative_outputs = {item.relative_to(output_root).as_posix() for item in outputs}
                    if label == "candidate" and not relative_outputs <= inventory.keys():
                        raise BuildBlocked(f"{source_id}: artifact directory has unsealed candidate outputs")
                else:
                    regular_file(output_root, relative)
                    if label == "candidate" and relative not in inventory:
                        raise BuildBlocked(f"{source_id}: artifact output is absent from candidate inventory")
            contracts.update(receipt_paths)
        if new_receipt.get("sha256") != current.archive.sha256:
            raise BuildBlocked(f"{source_id}: artifact output receipt does not match the verified input")
        if adapter_id == "rnv-network-overlay":
            dependency = new_receipt.get("rnvDependencyEvidence")
            semantic = current.semantic_fingerprints or {}
            if (not validate_rnv_dependency_evidence(dependency)
                    or dependency.get("fingerprint") != semantic.get("rnvDependencyFingerprint")):
                raise BuildBlocked(
                    "rnv: artifact rebuild requires fresh municipality, gateway, and generator evidence"
                )
    return contracts


def _atomic_copy(source: Path, destination: Path) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".candidate", dir=destination.parent,
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as writer, source.open("rb") as reader:
            shutil.copyfileobj(reader, writer, 1024 * 1024)
            writer.flush()
            os.fsync(writer.fileno())
        os.replace(temporary, destination)
        return destination.stat().st_blocks * 512
    finally:
        if temporary.exists():
            temporary.unlink()


def assemble_artifact_inventory(
    baseline: Path, packages: Path, target: Path, inventory: dict,
    changed_contracts: set[str], check_disk, *, source_contracts: set[str] | None = None,
) -> dict:
    """Reuse unchanged immutable files by inode and atomically copy changed outputs."""
    reused_logical = 0
    reused_files = 0
    linked_files = 0
    isolated_copies = 0
    written_logical = 0
    written_allocated = 0
    rebuilt_files = 0
    metadata_files_updated = 0
    for name, expected in sorted(inventory.items()):
        source = regular_file(packages, name)
        old_path = baseline / name
        if old_path.exists() or old_path.is_symlink():
            old_path = regular_file(baseline, name)
            old_record = record(old_path)
        else:
            old_record = None
        destination = target / name
        if old_record == expected:
            reused_files += 1
            reused_logical += expected["size"]
            mutable_metadata = _path_is_in_contract(name, RELEASE_METADATA_OUTPUTS)
            if mutable_metadata or old_path.stat().st_nlink != 1:
                written_logical += expected["size"]
                written_allocated += _atomic_copy(source, destination)
                isolated_copies += 1
                if mutable_metadata:
                    metadata_files_updated += 1
                check_disk()
            else:
                if old_path.stat().st_dev != target.stat().st_dev:
                    raise BuildBlocked("immutable artifact reuse requires the candidate and baseline on one filesystem")
                destination.parent.mkdir(parents=True, exist_ok=True)
                os.link(old_path, destination)
                linked_files += 1
                check_disk()
        else:
            if not _path_is_in_contract(name, changed_contracts):
                raise BuildBlocked(f"unowned artifact changed during artifact-only assembly: {name}")
            written_logical += expected["size"]
            written_allocated += _atomic_copy(source, destination)
            if source_contracts is not None and _path_is_in_contract(name, source_contracts):
                rebuilt_files += 1
            else:
                metadata_files_updated += 1
            check_disk()
        if record(destination) != expected:
            raise BuildBlocked(f"candidate artifact checksum changed during assembly: {name}")
    return {
        "artifactsReused": reused_files,
        "bytesReusedLogical": reused_logical,
        "bytesReusedAllocated": 0,
        "artifactsCopiedForIsolation": isolated_copies,
        "artifactsRebuilt": rebuilt_files,
        "metadataFilesUpdated": metadata_files_updated,
        "bytesWrittenLogical": written_logical,
        "bytesWrittenAllocated": written_allocated,
        "hardlinksUsedForImmutableArtifacts": linked_files > 0,
        "immutableArtifactHardlinks": linked_files,
    }


def assemble(data_root: Path, inputs: Path, packages: Path, inventory: dict,
             output: Path, minimum: int = MINIMUM_FREE_GIB, *, consumer_preflight=None) -> dict:
    with operation_context(data_root, minimum):
        return _assemble(data_root, inputs, packages, inventory, output, minimum,
                         consumer_preflight=consumer_preflight)


def _assemble(data_root: Path, inputs: Path, packages: Path, inventory: dict,
              output: Path, minimum: int, *, consumer_preflight=None) -> dict:
    root = data_root.resolve(strict=True)
    packages = packages.resolve(strict=True)
    output = output.parent.resolve(strict=True) / output.name
    if output.is_symlink() or output.exists() or output == root or root in output.parents:
        raise BuildBlocked("output must be a new detached directory")
    if root.stat().st_dev != output.parent.stat().st_dev:
        raise BuildBlocked("candidate must be on the data filesystem")
    release_id = identifier(output.name, "candidate ID")
    payload = read_object(inputs)
    operation_budget = current_operation()
    if operation_budget is not None:
        package_paths = tuple(packages / name for name in inventory)
        operation_budget.account_paths((*package_paths, *manifest_input_paths(payload, inputs.resolve(strict=True).parent)))
    manifest = verify_packages(packages, inventory, payload, release_id)
    # Preserve the original input directory for relative pinned archive references.
    payload_path = inputs.resolve(strict=True)
    inspected = stage.inspect_plan(root, payload_path)
    plan = inspected["plan"]
    baseline_db, _ = stage.pin_database((root / "current-release").resolve(strict=True))
    initial = free_bytes(output.parent)
    if plan["operation"] == stage.Operation.NOOP and not plan.get("artifactOnly"):
        report = stage.execute(Namespace(data_root=root, inputs=payload_path, output=output,
                                        minimum_free_gib=minimum, release_manifest=manifest))
        return report | {
            "sqliteOperation": report.get("operation", "NOOP"),
            "geometryOperation": "NOT_EVALUATED",
            "runtimeIndexOperation": "NOT_EVALUATED",
            "candidateReadiness": "NOT_EVALUATED",
        }
    contracts = set()
    estimates = dict(payload.get("diskEstimates", {}))
    changed_artifact_bytes = 0
    if plan.get("artifactOnly"):
        if consumer_preflight is None:
            raise BuildBlocked("artifact-only candidate requires the existing consumer preflight")
        contracts = artifact_output_contracts(plan, inspected, packages, inventory)
        source_contracts = contracts - RELEASE_METADATA_OUTPUTS
        baseline_release = inspected["release"]
        for name, expected in inventory.items():
            old_path = baseline_release / name
            old_record = record(regular_file(baseline_release, name)) if old_path.exists() or old_path.is_symlink() else None
            mutable_metadata = _path_is_in_contract(name, RELEASE_METADATA_OUTPUTS)
            needs_isolated_copy = old_path.exists() and old_path.stat().st_nlink != 1
            if old_record != expected:
                if not _path_is_in_contract(name, contracts):
                    raise BuildBlocked(f"unowned artifact changed during artifact-only planning: {name}")
            if old_record != expected or mutable_metadata or needs_isolated_copy:
                changed_artifact_bytes += expected["size"]
        estimated_artifacts = estimates.get("artifactsBytes", 0)
        if type(estimated_artifacts) is not int or estimated_artifacts < changed_artifact_bytes:
            raise BuildBlocked("artifact-only disk estimate is smaller than the changed output inventory")
    budget = disk_plan(plan, estimates, baseline_db.stat().st_size,
                       min(initial, 100 * GIB), minimum)
    if budget["status"] != "PASS" or budget["additionalBytes"] > 70 * GIB:
        raise BuildBlocked("combined candidate exceeds its disk budget")
    if not plan.get("artifactOnly") and sum(item["size"] for item in inventory.values()) > budget["artifactsBytes"]:
        raise BuildBlocked("artifact copies exceed the planned allowance")
    peak = 0

    def check_disk():
        nonlocal peak
        available = free_bytes(output.parent)
        session = current_operation()
        if session is not None:
            try:
                session.observe(available)
            except DiskBudgetExceeded as error:
                raise BuildBlocked(str(error)) from error
        peak = max(peak, initial - available)
        if available < guard_threshold_bytes(minimum) or peak > budget["additionalBytes"]:
            raise BuildBlocked("combined candidate exceeded the disk forecast or reserve")

    with workspace(output.parent, ".phase41-release-") as (private, _lease):
        target = Path(private) / release_id
        report = stage.execute(Namespace(data_root=root, inputs=payload_path, output=target,
                                        minimum_free_gib=minimum, release_manifest=manifest))
        if report["status"] == "NOOP":
            return report | {"sqliteOperation": "NOOP", "candidateReadiness": "NOT_EVALUATED"}
        peak = max(peak, report["peak_disk_usage"])
        artifact_metrics = None
        if plan.get("artifactOnly"):
            artifact_metrics = assemble_artifact_inventory(
                inspected["release"], packages, target, inventory, contracts, check_disk,
                source_contracts=source_contracts,
            )
        else:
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
            "artifactOnly": bool(plan.get("artifactOnly")),
            "artifactMetrics": artifact_metrics,
            "sqliteChecksums": (report.get("metrics") or {}).get("checksums"),
            "logicalDataSHA256": (report.get("metrics") or {}).get("logicalDataSHA256"),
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
    operation_budget = current_operation()
    return report | {
        "status": "ASSEMBLED_CONSISTENCY_CHECKED",
        "peak_disk_usage": peak,
        "sharedDiskBudget": operation_budget.snapshot() if operation_budget else None,
        "sqliteOperation": report.get("operation"),
        "geometryOperation": geometry_operation,
        "runtimeIndexOperation": runtime_index_operation,
        "candidateReadiness": candidate_readiness,
        "artifactMetrics": artifact_metrics,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("data-root", "inputs", "packages", "inventory", "output"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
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
