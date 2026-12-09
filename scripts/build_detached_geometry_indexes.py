"""Build sealed RouteRecall geometry indexes without activating them.

Run with ``python -m scripts.build_detached_geometry_indexes`` and provide a
RouteRecall checkout, its geometry registry, a directory containing one ZIP
per selected provider, and a new output directory. The script never updates a
``current`` pointer or writes into the RouteRecall checkout.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib
import json
import os
import re
import resource
import shutil
import sys
import tempfile
import threading
import time
import zipfile
from dataclasses import asdict
from pathlib import Path
from typing import Any

from scripts.disk_budget import MINIMUM_FREE_GIB, current_operation, free_bytes, operation_context, run_guarded, supervised_worker
from scripts.incremental_workspace import workspace
from scripts.external_geometry_compatibility import (
    GEOMETRY_EVIDENCE_SCHEMA_VERSION,
    compare,
    geometry_fingerprints,
    inspect_index,
)

MAX_ADDITIONAL_BYTES = 70 * 1024**3
MINIMUM_FREE_BYTES = 25 * 1024**3
IMPORTER_FILES = ("services/routerecall_gtfs_shapes.py",)
ARTIFACT_MANAGER_FILES = ("services/routerecall_geometry_artifacts.py",)
REPOSITORY = Path(__file__).resolve().parents[1]


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_sha256(value: object) -> str:
    return hashlib.sha256(json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")).hexdigest()


def _allocated_bytes(root: Path) -> int:
    total = 0
    seen: set[tuple[int, int]] = set()
    if not root.exists():
        return total
    for path in root.rglob("*"):
        if path.is_file() and not path.is_symlink():
            stat = path.stat()
            identity = (stat.st_dev, stat.st_ino)
            if identity not in seen:
                seen.add(identity)
                total += stat.st_blocks * 512
    return total


def _process_peak_rss_bytes() -> int:
    value = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    return value if sys.platform == "darwin" else value * 1024


class _DiskSampler:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.peak_bytes = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._sample, daemon=True)

    def __enter__(self) -> _DiskSampler:
        self._thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self._stop.set()
        self._thread.join(timeout=2)
        self.peak_bytes = max(self.peak_bytes, _allocated_bytes(self.root))

    def _sample(self) -> None:
        while not self._stop.wait(0.1):
            try:
                self.peak_bytes = max(self.peak_bytes, _allocated_bytes(self.root))
            except OSError:
                continue


def _load_route_recall(route_recall_root: Path) -> tuple[Any, Any, Any, Any, Any]:
    root = route_recall_root.resolve(strict=True)
    if not (root / "services" / "routerecall_gtfs_shapes.py").is_file():
        raise ValueError("RouteRecall checkout does not contain its GTFS importer")
    sys.dont_write_bytecode = True
    root_value = str(root)
    if root_value in sys.path:
        sys.path.remove(root_value)
    sys.path.insert(0, root_value)
    manager_module = importlib.import_module("services.routerecall_geometry_artifacts")
    importer_module = importlib.import_module("services.routerecall_gtfs_shapes")
    return (
        manager_module.GeometryArtifactManager,
        importer_module.GTFSProviderConfig,
        importer_module.GTFSShapesImporter,
        importer_module.COORDINATE_SCALE,
        importer_module,
    )


def _code_fingerprint(root: Path, members: tuple[str, ...]) -> str:
    records = []
    for relative in members:
        path = root / relative
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"RouteRecall dependency is missing or unsafe: {relative}")
        records.append({"path": relative, "sha256": _sha256_file(path)})
    return _canonical_sha256(records)


def _importer_profile(provider: dict[str, Any], coordinate_scale: int) -> dict[str, Any]:
    profile = {
        "busRouteTypes": provider.get("busRouteTypes", [3]),
        "maximumStopDistanceMeters": provider.get("maximumStopDistanceMeters", 150.0),
        "maximumTerminalDistanceMeters": provider.get("maximumTerminalDistanceMeters", 250.0),
        "coordinateScale": provider.get("coordinateScale", coordinate_scale),
    }
    if profile["coordinateScale"] != coordinate_scale:
        raise ValueError("provider coordinateScale differs from the RouteRecall importer")
    if (not isinstance(profile["busRouteTypes"], list)
            or any(type(value) is not int for value in profile["busRouteTypes"])):
        raise ValueError("provider busRouteTypes must be an integer array")
    return profile


def _archive_details(path: Path) -> dict[str, int | str]:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"input archive is missing or is a symlink: {path.name}")
    archive_sha = _sha256_file(path)
    with zipfile.ZipFile(path) as archive:
        uncompressed_bytes = sum(item.file_size for item in archive.infolist() if not item.is_dir())
        corrupt_member = archive.testzip()
    if corrupt_member is not None:
        raise ValueError(f"archive CRC failed for member {corrupt_member}")
    return {
        "archiveSHA256": archive_sha,
        "archiveBytes": path.stat().st_size,
        "uncompressedBytes": uncompressed_bytes,
    }


def _safe_version(feed_version: str, archive_sha: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", feed_version).strip(".-")[:36]
    return f"detached-{slug or 'feed'}-{archive_sha[:12]}"


def _build_detached_indexes_impl(
    *,
    route_recall_root: Path,
    registry_path: Path,
    archive_directory: Path,
    output_root: Path,
    provider_ids: tuple[str, ...],
) -> dict[str, Any]:
    """Build and seal requested enabled registry providers without activation."""
    if os.environ.get("HALTEWECKER_INCREMENTAL_PRODUCTION", "0").strip().lower() in {
        "1", "true", "yes", "on",
    }:
        raise ValueError("detached geometry builder requires production incremental mode to remain disabled")
    rr_root = route_recall_root.resolve(strict=True)
    registry = registry_path.resolve(strict=True)
    archive_dir = archive_directory.resolve(strict=True)
    output = output_root.absolute()
    if output.exists() or output.is_symlink():
        raise ValueError("output root must be a new path; existing data is never overwritten")
    if output.parent.resolve(strict=True).is_relative_to(rr_root):
        raise ValueError("detached output must remain outside the RouteRecall checkout")
    if not registry.is_relative_to(rr_root):
        raise ValueError("geometry registry must come from the supplied RouteRecall checkout")
    if archive_dir.is_relative_to(rr_root):
        raise ValueError("input archives must remain outside the RouteRecall checkout")
    if len(provider_ids) != len(set(provider_ids)) or not provider_ids:
        raise ValueError("select one or more distinct providers")

    registry_raw = registry.read_bytes()
    registry_sha = hashlib.sha256(registry_raw).hexdigest()
    registry_payload = json.loads(registry_raw)
    rows = registry_payload.get("providers") if isinstance(registry_payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("RouteRecall geometry registry has no providers list")
    by_id = {}
    for row in rows:
        provider_id = row.get("providerID") if isinstance(row, dict) else None
        if not isinstance(provider_id, str) or not provider_id or provider_id in by_id:
            raise ValueError("RouteRecall geometry registry contains invalid provider IDs")
        by_id[provider_id] = row
    for provider_id in provider_ids:
        row = by_id.get(provider_id)
        if row is None or row.get("enabled") is not True:
            raise ValueError(f"provider is not enabled in the RouteRecall registry: {provider_id}")

    prepared = []
    total_archive_bytes = 0
    total_archive_allocated_bytes = 0
    total_uncompressed_bytes = 0
    for provider_id in provider_ids:
        row = by_id[provider_id]
        archive_path = archive_dir / f"{provider_id}.zip"
        details = _archive_details(archive_path)
        prepared.append((provider_id, row, archive_path, details))
        total_archive_bytes += int(details["archiveBytes"])
        total_archive_allocated_bytes += archive_path.stat().st_blocks * 512
        total_uncompressed_bytes += int(details["uncompressedBytes"])

    # Reserve room for the source ZIPs, expanded importer working set, SQLite
    # indexes, and transient semantic-sort chunks before writing any artifact.
    estimated_peak_bytes = total_archive_bytes + 2 * total_uncompressed_bytes
    if estimated_peak_bytes > MAX_ADDITIONAL_BYTES:
        raise ValueError("detached geometry estimate exceeds the 70 GiB additional-disk limit")
    output.parent.mkdir(parents=False, exist_ok=True)
    free_before = free_bytes(output.parent)
    if free_before < MINIMUM_FREE_BYTES + estimated_peak_bytes:
        raise ValueError("insufficient disk space for the detached build while keeping 25 GiB free")

    manager_class, provider_config_class, importer_class, coordinate_scale, importer_module = _load_route_recall(rr_root)
    importer_fingerprint = _code_fingerprint(rr_root, IMPORTER_FILES)
    artifact_manager_fingerprint = _code_fingerprint(rr_root, ARTIFACT_MANAGER_FILES)
    output.mkdir()
    completed: list[dict[str, Any]] = []
    peak_output_bytes = 0
    started = time.perf_counter()
    try:
        manager = manager_class(output)
        for provider_id, provider_row, archive_path, archive_details in prepared:
            provider_profile = _importer_profile(provider_row, coordinate_scale)
            fingerprint_config = provider_row | provider_profile
            config = provider_config_class(
                provider_id=provider_id,
                source_url=provider_row["sourceURL"],
                regions=tuple(provider_row.get("regions", ())),
                license_id=provider_row["licenseID"],
                attribution=provider_row["attribution"],
                bus_route_types=tuple(provider_profile["busRouteTypes"]),
            )
            importer = importer_class(
                maximum_stop_distance_meters=provider_profile["maximumStopDistanceMeters"],
                maximum_terminal_distance_meters=provider_profile["maximumTerminalDistanceMeters"],
            )
            fingerprint_started = time.perf_counter()
            with _DiskSampler(output) as fingerprint_sampler:
                evidence = geometry_fingerprints(
                    archive_path,
                    provider_config=fingerprint_config,
                    importer_fingerprint=importer_fingerprint,
                    temporary_root=output,
                )
            fingerprint_seconds = round(time.perf_counter() - fingerprint_started, 3)
            if evidence.get("archiveSHA256") != archive_details["archiveSHA256"]:
                raise ValueError(f"archive changed while fingerprinting: {provider_id}")
            evidence = evidence | {
                "shapesFileSHA256": evidence.get("memberSHA256", {}).get("shapes.txt"),
                "artifactManagerFingerprint": artifact_manager_fingerprint,
            }
            if not evidence["shapesFileSHA256"]:
                raise ValueError(f"geometry evidence lacks shapes.txt checksum: {provider_id}")

            import_started = time.perf_counter()
            with _DiskSampler(output) as sampler:
                def build(database_path: Path) -> dict[str, Any]:
                    imported = importer.import_zip(archive_path, database_path, config)
                    if imported.archive_sha256 != evidence["archiveSHA256"]:
                        raise ValueError(f"importer consumed a different archive: {provider_id}")
                    if imported.shapes_file_sha256 != evidence["shapesFileSHA256"]:
                        raise ValueError(f"imported shapes differ from sealed evidence: {provider_id}")
                    return {
                        "schemaVersion": str(importer_module.GTFS_SHAPES_SCHEMA_VERSION),
                        **asdict(imported),
                        "importerFingerprint": importer_fingerprint,
                        "artifactManagerFingerprint": artifact_manager_fingerprint,
                        "registrySHA256": registry_sha,
                        "providerConfigurationFingerprint": _canonical_sha256(provider_row),
                        "geometryEvidence": evidence,
                    }

                version = _safe_version(
                    str(_feed_version(archive_path) or "feed"), str(archive_details["archiveSHA256"])
                )
                index_path = manager.build_release(provider_id, version, build)
            import_seconds = round(time.perf_counter() - import_started, 3)
            peak_output_bytes = max(
                peak_output_bytes, fingerprint_sampler.peak_bytes, sampler.peak_bytes
            )
            sealed = inspect_index(index_path, provider_id)
            if (not sealed.get("artifactSealVerified")
                    or sealed.get("geometryEvidence", {}).get("geometryFingerprint")
                    != evidence.get("geometryFingerprint")):
                raise ValueError(f"detached geometry artifact seal failed: {provider_id}")
            if manager.provider_root(provider_id).joinpath("current").exists() or manager.provider_root(provider_id).joinpath("current").is_symlink():
                raise ValueError(f"detached builder unexpectedly created a current pointer: {provider_id}")

            planner_started = time.perf_counter()
            self_check = compare(
                index_path,
                archive_path,
                archive_path,
                provider_id=provider_id,
                reference_namespace=provider_id,
                candidate_namespace=provider_id,
                provider_config=fingerprint_config,
                importer_fingerprint=importer_fingerprint,
            )
            planner_seconds = round(time.perf_counter() - planner_started, 3)
            if self_check.get("indexReuseAllowed") is not True:
                raise ValueError(
                    f"sealed detached baseline did not pass its planner self-check: {provider_id}"
                )

            manifest_path = index_path.parent / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            imported_summary = manifest.get("importSummary", {})
            completed.append({
                "providerID": provider_id,
                "artifactVersion": manifest["artifactVersion"],
                "archiveSHA256": archive_details["archiveSHA256"],
                "archiveBytes": archive_details["archiveBytes"],
                "uncompressedBytes": archive_details["uncompressedBytes"],
                "databaseBytes": manifest["databaseSizeBytes"],
                "databaseAllocatedBytes": index_path.stat().st_blocks * 512,
                "databaseSHA256": manifest["databaseSHA256"],
                "shapesFileSHA256": evidence["shapesFileSHA256"],
                "geometryEvidence": evidence,
                "importerFingerprint": importer_fingerprint,
                "artifactManagerFingerprint": artifact_manager_fingerprint,
                "importElapsedSeconds": import_seconds,
                "fingerprintElapsedSeconds": fingerprint_seconds,
                "fingerprintTemporaryPeakBytes": evidence.get("rowCounts", {}).get("peakTemporaryBytes", 0),
                "fingerprintEvidenceBytes": len(json.dumps(evidence, sort_keys=True).encode("utf-8")),
                "processPeakRSSBytesAtImportCompletion": imported_summary.get("peak_rss_bytes", 0),
                "plannerSelfCheckSeconds": planner_seconds,
                "plannerSelfCheck": {
                    "classification": self_check.get("classification"),
                    "geometryReuseAllowed": self_check.get("geometryReuseAllowed"),
                    "indexReuseAllowed": self_check.get("indexReuseAllowed"),
                    "candidateReadiness": self_check.get("candidateReadiness"),
                },
                "detachedPath": str(index_path),
            })

        output_allocated = _allocated_bytes(output)
        archive_and_output_allocated_bytes = total_archive_allocated_bytes + output_allocated
        if archive_and_output_allocated_bytes > MAX_ADDITIONAL_BYTES:
            raise ValueError("actual detached artifacts exceed the 70 GiB additional-disk limit")
        free_after = free_bytes(output)
        if free_after < MINIMUM_FREE_BYTES:
            raise ValueError("detached build crossed the 25 GiB free-space reserve")
        return {
            "schemaVersion": 1,
            "mode": "detached-build-only",
            "activationPerformed": False,
            "routeRecallRoot": str(rr_root),
            "registrySHA256": registry_sha,
            "importerFingerprint": importer_fingerprint,
            "artifactManagerFingerprint": artifact_manager_fingerprint,
            "outputRoot": str(output),
            "providerCount": len(completed),
            "totalElapsedSeconds": round(time.perf_counter() - started, 3),
            "totalInputArchiveBytes": total_archive_bytes,
            "inputArchiveAllocatedBytes": total_archive_allocated_bytes,
            "totalUncompressedInputBytes": total_uncompressed_bytes,
            "estimatedPeakAdditionalBytes": estimated_peak_bytes,
            "actualOutputAllocatedBytes": output_allocated,
            "sampledPeakOutputAllocatedBytes": peak_output_bytes,
            "sampledPeakAdditionalAllocatedBytes": total_archive_allocated_bytes + peak_output_bytes,
            "actualAdditionalAllocatedBytes": archive_and_output_allocated_bytes,
            "processPeakRSSBytes": _process_peak_rss_bytes(),
            "freeBytesBefore": free_before,
            "freeBytesAfter": free_after,
            "minimumFreeBytes": MINIMUM_FREE_BYTES,
            "maximumAdditionalBytes": MAX_ADDITIONAL_BYTES,
            "providers": completed,
        }
    except Exception:
        shutil.rmtree(output)
        raise


def _geometry_worker(job_path: Path) -> int:
    job = json.loads(job_path.read_text(encoding="utf-8"))
    workspace_path = job_path.parent.resolve(strict=True)
    if not workspace_path.name.startswith(".detached-geometry-"):
        raise ValueError("geometry worker job is outside an owned workspace")
    candidate = workspace_path / "candidate"
    os.environ["TMPDIR"] = str(workspace_path)
    os.environ["SQLITE_TMPDIR"] = str(workspace_path)
    with supervised_worker(int(job["supervisorPID"])):
        report = _build_detached_indexes_impl(
            route_recall_root=Path(job["routeRecallRoot"]),
            registry_path=Path(job["registryPath"]),
            archive_directory=Path(job["archiveDirectory"]),
            output_root=candidate,
            provider_ids=tuple(job["providerIDs"]),
        )
    report_path = workspace_path / "worker-report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    return 0


def build_detached_indexes(
    *,
    route_recall_root: Path,
    registry_path: Path,
    archive_directory: Path,
    output_root: Path,
    provider_ids: tuple[str, ...],
) -> dict[str, Any]:
    """Supervise an owned detached worker under the shared disk and pipeline locks."""
    output = output_root.absolute()
    parent = output.parent.resolve(strict=True)
    if output.exists() or output.is_symlink():
        raise ValueError("output root must be a new path; existing data is never overwritten")
    with operation_context(parent, MINIMUM_FREE_GIB) as budget:
        archive_paths = tuple(Path(archive_directory) / f"{provider_id}.zip" for provider_id in provider_ids)
        budget.account_paths(archive_paths)
        with workspace(parent, ".detached-geometry-") as (private, lease_fd):
            candidate = Path(private) / "candidate"
            job_path = Path(private) / "worker-job.json"
            job_path.write_text(json.dumps({
                "supervisorPID": os.getpid(),
                "routeRecallRoot": str(Path(route_recall_root).resolve(strict=True)),
                "registryPath": str(Path(registry_path).resolve(strict=True)),
                "archiveDirectory": str(Path(archive_directory).resolve(strict=True)),
                "providerIDs": list(provider_ids),
            }, sort_keys=True) + "\n", encoding="utf-8")
            worker_code = (
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "from scripts.build_detached_geometry_indexes import _geometry_worker; "
                "raise SystemExit(_geometry_worker(__import__('pathlib').Path(sys.argv[2])))"
            )
            command = [sys.executable, "-B", "-c", worker_code, str(REPOSITORY), str(job_path)]
            status = run_guarded(
                command,
                parent,
                MINIMUM_FREE_GIB,
                interval=0.1,
                pass_fds=(lease_fd,),
            )
            if status:
                raise ValueError(f"detached geometry worker failed under disk guard ({status})")
            report_path = Path(private) / "worker-report.json"
            report = json.loads(report_path.read_text(encoding="utf-8"))
            if not candidate.is_dir() or candidate.is_symlink() or output.exists() or output.is_symlink():
                raise ValueError("detached geometry candidate is incomplete or output changed")
            os.replace(candidate, output)
            report["outputRoot"] = str(output)
            for provider in report.get("providers", []):
                detached = Path(provider["detachedPath"])
                provider["detachedPath"] = str(output / detached.relative_to(candidate))
            report["freeBytesAfter"] = free_bytes(parent)
            report["sharedDiskBudget"] = budget.snapshot()
            return report


def _feed_version(archive_path: Path) -> str | None:
    try:
        with zipfile.ZipFile(archive_path) as archive:
            info = next(
                (item for item in archive.infolist() if Path(item.filename).name == "feed_info.txt"),
                None,
            )
            if info is None:
                return None
            import io

            with archive.open(info) as binary:
                reader = csv.DictReader(io.TextIOWrapper(binary, encoding="utf-8-sig", newline=""))
                row = next(reader, None)
            return str(row.get("feed_version") or "").strip() if row else None
    except (OSError, UnicodeError, zipfile.BadZipFile, csv.Error):
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-job", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--route-recall-root", required=True, type=Path)
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--archive-directory", required=True, type=Path)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--provider", dest="providers", action="append", required=True)
    args = parser.parse_args(argv)
    if args.worker_job is not None:
        try:
            return _geometry_worker(args.worker_job)
        except (OSError, ValueError, RuntimeError, zipfile.BadZipFile) as error:
            print(json.dumps({"status": "FAILED", "reason": str(error)}, sort_keys=True), flush=True)
            return 1
    rr_root = args.route_recall_root.resolve(strict=True)
    registry = args.registry or rr_root / "config" / "routerecall-geometry-providers.json"
    try:
        report = build_detached_indexes(
            route_recall_root=rr_root,
            registry_path=registry,
            archive_directory=args.archive_directory,
            output_root=args.output_root,
            provider_ids=tuple(args.providers),
        )
    except (OSError, ValueError, RuntimeError, zipfile.BadZipFile) as error:
        print(json.dumps({"status": "FAILED", "reason": str(error)}, sort_keys=True))
        return 1
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
