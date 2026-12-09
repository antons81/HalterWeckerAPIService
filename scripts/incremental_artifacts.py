"""Build an experimental, detached set of unified-pipeline GTFS artifacts.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import shutil
import signal
import stat
import sys
import time
import zipfile
from contextlib import closing
from datetime import timedelta
from pathlib import Path

from scripts.artifact_provenance import canonical_content_provenance, file_artifact_provenance
from scripts.disk_budget import (
    MINIMUM_FREE_GIB, current_operation, free_bytes, operation_context, run_guarded, supervised_worker,
)
from scripts.external_gtfs import (
    _service_active,
    _service_calendar,
    build_external_route_index,
    build_external_stop_packages,
    build_external_trip_index,
    load_external_cities,
    load_external_gtfs_sources,
    validate_external_gtfs_source,
)
from scripts.external_staging import NormalizedProviderContext
from scripts.gtfs_source_cache import REQUIRED_GTFS_FILES
from scripts.incremental_build_planner import (
    Manifest,
    Operation,
    build_plan,
    disk_plan,
    identifier,
    load_baseline,
    object_value,
    read_object,
)
from scripts.incremental_workspace import workspace

REPOSITORY = Path(__file__).resolve().parents[1]
RECEIPT = "phase2-artifacts.json"
GENERATORS = (
    "artifact_provenance.py", "build_stop_packages.py", "external_gtfs.py", "external_staging.py",
    "incremental_artifacts.py", "prepare_gtfs_artifacts.py",
)


class BuildBlocked(ValueError):
    """The experiment cannot safely proceed with the available evidence or budget."""


def content_key(value: object, identity: str) -> str:
    return canonical_content_provenance(value, identity=identity)[0]


def regular_file(root: Path, relative: str) -> Path:
    name = Path(relative)
    if name.is_absolute() or not name.parts or ".." in name.parts:
        raise BuildBlocked("invalid artifact path")
    path = root
    for part in name.parts:
        path /= part
        if path.is_symlink():
            raise BuildBlocked("artifact paths cannot contain symlinks")
    if not stat.S_ISREG(path.stat().st_mode):
        raise BuildBlocked("artifact is not a regular file")
    return path


def record(path: Path) -> dict:
    sha, size = file_artifact_provenance(path)
    return {"sha256": sha, "size": size}


def days(window):
    for offset in range((window.end - window.start).days + 1):
        yield (window.start + timedelta(days=offset)).strftime("%Y%m%d")


def archive_inputs(payload: dict, candidate: Manifest, input_dir: Path, configs: dict) -> dict[str, list[tuple[Path, str]]]:
    inputs = {}
    for source_id, source in candidate.sources.items():
        entry = payload["sources"][source_id]
        entries = [(entry, source.archive)]
        if source.components:
            entries = [
                (entry["components"][key], source.components[key]) for key in configs[source_id]["componentIDs"]
            ]
        feeds = []
        calendars = []
        for value, evidence in entries:
            if evidence.status == "unavailable":
                raise BuildBlocked(f"{source_id}: verified archive unavailable")
            local = regular_file(input_dir, str(value.get("path", "")))
            if record(local)["sha256"] != evidence.sha256:
                raise BuildBlocked(f"{source_id}: archive checksum mismatch")
            with zipfile.ZipFile(local) as archive:
                names = archive.namelist()
                if len(set(names)) != len(names) or not REQUIRED_GTFS_FILES <= set(names):
                    raise BuildBlocked(f"{source_id}: invalid GTFS archive layout")
                if source.window:
                    calendars.extend(_service_calendar(archive).values())
            feeds.append((local, evidence.sha256))
        if source.window and not all(
            any(_service_active(service, day) for service in calendars) for day in days(source.window)
        ):
            raise BuildBlocked(f"{source_id}: archive calendars do not cover the required window")
        inputs[source_id] = feeds
    return inputs


def provider_configs(repository: Path, candidate: Manifest) -> dict[str, dict]:
    configured_sources = load_external_gtfs_sources(repository / "config/external-gtfs-sources.json")
    registry = {item["id"]: item for item in configured_sources}
    configs = {}
    for source_id, source in sorted(candidate.sources.items()):
        config = registry.get(source_id)
        unsupported = ("supplementalStopCatalog", "agencyID", "buildRadarTopology")
        if config is None or any(config.get(key) for key in unsupported):
            raise BuildBlocked(f"{source_id}: no independent artifact adapter for this provider")
        group = config.get("mergeGroup")
        expected_members = tuple(sorted(
            str(item["id"]) for item in configured_sources if item.get("mergeGroup") == group
        )) if group else ()
        if source.merge_group != group or source.merge_group_members != expected_members:
            raise BuildBlocked(f"{source_id}: upstream merge-group contract differs from the active registry")
        validate_external_gtfs_source(config, repository)
        bundle_ids = tuple(item["id"] for item in config.get("feedBundle", []))
        if set(bundle_ids) != set(source.components):
            raise BuildBlocked(f"{source_id}: component inventory differs from provider configuration")
        cities = load_external_cities(config, repository)
        key = content_key({
            "config": config,
            "cities": cities,
            "mergeGroupMembers": expected_members,
        }, "phase2-provider-config")
        configs[source_id] = {"config": config, "cities": cities, "fingerprint": key, "componentIDs": bundle_ids}
    return configs


def structural_keys(source, config: dict) -> dict[str, str]:
    dependencies = {key: source.dependencies[key] for key in ("config", "namespace", "ownership")}
    raw = (
        [(key, source.components[key].sha256) for key in config["componentIDs"]]
        if source.components else source.archive.sha256
    )
    normalization = content_key(
        {"raw": raw, "dependencies": dependencies, "config": config["fingerprint"]}, "phase2-normalization",
    )
    return {
        "normalization": normalization,
        "packages": content_key([normalization, source.dependencies["stops"], source.dependencies["indexes"]], "phase2-packages"),
        "geometry": content_key([normalization, source.dependencies["shapes"]], "phase2-geometry"),
    }


def artifact_group(relative: str) -> str:
    if relative == "structural/normalized.sqlite":
        return "normalization"
    if relative.startswith("structural/geometry/"):
        return "geometry"
    return "packages"


def write_json(path: Path, value: object) -> None:
    with path.open("x", encoding="utf-8") as target:
        json.dump(value, target, sort_keys=True, ensure_ascii=False)
        target.write("\n")


def build_structural(archive: Path, output: Path, recipe: dict) -> None:
    config, cities, groups = recipe["config"], recipe["cities"], recipe["groups"]
    namespace = str(config.get("namespace", ""))
    normalized_path = output / "normalized.sqlite"
    with zipfile.ZipFile(archive) as gtfs:
        if "normalization" in groups:
            NormalizedProviderContext.from_archive(gtfs, database_path=normalized_path).close()
        if "packages" in groups:
            with closing(NormalizedProviderContext.from_database(normalized_path)) as normalized:
                entries, _ = build_external_stop_packages(
                    gtfs, cities, output, namespace=namespace, context=normalized,
                    publish_passenger_stop_ids=bool(config.get("publishPassengerStopIDs")),
                    exclusive_city_partition=bool(config.get("exclusiveCityPartition")),
                )
                if not entries:
                    raise BuildBlocked("structural renderer produced no stop packages")
                build_external_route_index(gtfs, cities, output, namespace=namespace, context=normalized)
                if config.get("buildTripIndex"):
                    build_external_trip_index(gtfs, cities, output, namespace=namespace, context=normalized)
                write_json(output / "manifest.json", entries)
        if "geometry" in groups and "shapes.txt" in gtfs.namelist():
            geometry = output / "geometry"
            geometry.mkdir()
            with gtfs.open("shapes.txt") as raw, (geometry / "shapes.txt").open("xb") as target:
                shutil.copyfileobj(raw, target)
            with gtfs.open("trips.txt") as raw, (geometry / "trip-shapes.csv").open("x", newline="") as target:
                trips = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
                writer = csv.writer(target)
                writer.writerow(("trip_id", "shape_id"))
                writer.writerows((trip["trip_id"], trip["shape_id"]) for trip in trips if trip.get("shape_id"))


def build_calendar(normalized: Path, destination: Path, window) -> None:
    if window is None:
        return
    with closing(NormalizedProviderContext.from_database(normalized)) as context:
        calendar = context.service_calendar()
        active = {
            day: sorted(service_id for service_id, service in calendar.items() if _service_active(service, day))
            for day in days(window)
        }
    if not all(active.values()):
        raise BuildBlocked("normalized calendar does not cover the required window")
    write_json(destination, {"activeServices": active})


def verified_files(release: Path, source_id: str, receipt: dict) -> dict[str, Path]:
    verified = {}
    files = object_value(receipt.get("files"), "artifact file inventory")
    if "structural/normalized.sqlite" not in files or "structural/manifest.json" not in files:
        raise BuildBlocked(f"{source_id}: artifact inventory is incomplete")
    for relative, expected in sorted(files.items()):
        name = Path(relative)
        if name.parts[:1] != ("structural",) and relative != "calendar.json":
            raise BuildBlocked(f"{source_id}: artifact path is outside its provider inventory")
        local = regular_file(release, f"phase2-artifacts/{source_id}/{relative}")
        if record(local) != expected:
            raise BuildBlocked(f"{source_id}: stored artifact checksum mismatch")
        verified[relative] = local
    return verified


def measure_disk(available: int, started_free: int, metrics: dict) -> int:
    used = max(0, started_free - available)
    metrics["peak_disk_usage"] = max(metrics["peak_disk_usage"], used)
    return used


def snapshot_available(output_parent: Path, started_free: int, budget: dict, metrics: dict) -> None:
    available = free_bytes(output_parent)
    used = measure_disk(available, started_free, metrics)
    if available < budget["guardThresholdBytes"] or used > budget["artifactStagePeakBytes"]:
        raise BuildBlocked("disk guard or planned peak exceeded")


def copy_artifact(source: Path, destination: Path, expected: dict, check_disk, metrics: dict) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as original, destination.open("xb") as output:
        while block := original.read(1024 * 1024):
            output.write(block)
            check_disk()
    if record(destination) != expected:
        raise BuildBlocked("source artifact changed during copy")
    value = destination.stat()
    if value.st_nlink != 1:
        raise BuildBlocked("experimental artifact must own its inode")
    metrics["artifacts_reused"] += 1
    metrics["bytes_reused"] += value.st_size
    metrics["bytes_written"] += value.st_size
    metrics["bytes_allocated"] += value.st_blocks * 512


def prepare_source(
    source_id: str, source, files: dict[str, Path], old: dict, keys: dict, groups: list[str],
    refresh_calendar: bool, destination: Path, feeds, config: dict, guarded, check_disk, metrics: dict,
) -> dict:
    destination.mkdir()
    structural = destination / "structural"
    structural.mkdir()
    for name, path in files.items():
        rebuild = refresh_calendar if name == "calendar.json" else artifact_group(name) in groups
        if not rebuild:
            copy_artifact(path, destination / name, old["files"][name], check_disk, metrics)
    if groups:
        archive = feeds[0][0]
        worker = [sys.executable, "-B", "-m", "scripts.incremental_artifacts",
                  "--supervisor-pid", str(os.getpid())]
        try:
            if len(feeds) > 1:
                archive = destination / ".bundle.zip"
                merge = [*worker, "--merge", str(archive), *[str(path) for path, _ in feeds]]
                if guarded(merge, destination):
                    raise BuildBlocked(f"{source_id}: GTFS bundle preparation failed")
                check_disk()
            command = [*worker, "--render", str(archive), str(structural), str(destination / ".provider.json")]
            write_json(destination / ".provider.json", config | {"groups": groups})
            if guarded(command, destination):
                raise BuildBlocked(f"{source_id}: structural renderer failed")
            check_disk()
        finally:
            (destination / ".provider.json").unlink(missing_ok=True)
            (destination / ".bundle.zip").unlink(missing_ok=True)
        for path, sha in feeds:
            if record(path)["sha256"] != sha:
                raise BuildBlocked(f"{source_id}: archive changed while rendering")
    if refresh_calendar:
        build_calendar(destination / "structural/normalized.sqlite", destination / "calendar.json", source.window)
    check_disk()
    output = {}
    for path in sorted(destination.rglob("*")):
        if path.is_symlink():
            raise BuildBlocked("renderer created a symlink")
        if not path.is_file():
            continue
        name = path.relative_to(destination).as_posix()
        output[name] = record(path)
        if (refresh_calendar if name == "calendar.json" else artifact_group(name) in groups):
            value = path.stat()
            metrics["artifacts_rebuilt"] += 1
            metrics["bytes_written"] += value.st_size
            metrics["bytes_allocated"] += value.st_blocks * 512
    return {"structuralKeys": keys, "files": output}


def execute(args) -> tuple[dict, int]:
    with operation_context(args.data_root, args.minimum_free_gib):
        return _execute(args)


def _execute(args) -> tuple[dict, int]:
    started = time.monotonic()
    root = args.data_root.resolve(strict=True)
    pointer = root / "current-release"
    release = pointer.resolve(strict=True)
    if not pointer.is_symlink() or release.parent != (root / "releases").resolve(strict=True):
        raise BuildBlocked("active release pointer must resolve to a unified release")
    regular_file(release, "release-metadata.json")
    database = regular_file(release, "departures.sqlite")
    if not database.stat().st_size:
        raise BuildBlocked("active unified database is empty")
    release_id, inventory, baseline = load_baseline(release)
    payload = read_object(args.inputs)
    candidate = Manifest.parse(payload, baseline=False)
    removals = payload.get("removedSources", [])
    if not isinstance(removals, list) or len(set(identifier(value, "removed source ID") for value in removals)) != len(removals):
        raise BuildBlocked("invalid explicit removal inventory")
    plan = build_plan(candidate, baseline, inventory, set(removals))
    if plan["blockers"]:
        raise BuildBlocked(", ".join(plan["blockers"]))
    configs = provider_configs(REPOSITORY, candidate)
    feeds = archive_inputs(payload, candidate, args.inputs.resolve().parent, configs)
    budget_context = current_operation()
    if budget_context is not None:
        budget_context.account_paths(tuple(path for values in feeds.values() for path, _sha in values))
    fingerprint = content_key({
        name: record(REPOSITORY / "scripts" / name)["sha256"] for name in GENERATORS
    }, "phase2-generator-files")
    receipt = read_object(regular_file(release, RECEIPT)) if not args.seed else {}
    global_change = receipt.get("generatorFingerprint") != fingerprint
    if not args.seed and (global_change or plan["operation"] == Operation.FULL_REBUILD):
        raise BuildBlocked("incompatible baseline; explicit detached artifact seed and its budget required")
    old_sources = object_value(receipt.get("sources", {}), "baseline artifact inventory")
    if not args.seed and (receipt.get("schemaVersion") != 1 or set(old_sources) != inventory):
        raise BuildBlocked("baseline artifact inventory does not match the active manifest")
    keys = {key: structural_keys(source, configs[key]) for key, source in candidate.sources.items()}
    work, groups, calendars, reusable = {}, {}, {}, {}
    for key, source in candidate.sources.items():
        previous_keys = old_sources.get(key, {}).get("structuralKeys", {})
        selected = [name for name, value in keys[key].items() if previous_keys.get(name) != value or args.seed]
        groups[key] = selected
        previous = baseline.sources.get(key) if baseline else None
        changed_calendar = previous and (
            source.dependencies["calendar"] != previous.dependencies["calendar"]
            or (source.window and (not previous.window or not previous.window.covers(source.window)))
            or (previous.window and source.window is None)
        )
        calendars[key] = bool(args.seed or "normalization" in selected or changed_calendar)
        if selected:
            operation = Operation.ADD_SOURCE if key not in inventory else Operation.SCOPED_UPDATE
        elif calendars[key]:
            operation = Operation.CALENDAR_ONLY
        else:
            operation = Operation.REUSE
        work[key] = operation
        if len(selected) != len(keys[key]):
            reusable[key] = verified_files(release, key, old_sources[key])
            if not calendars[key]:
                calendar_file = reusable[key].get("calendar.json")
                if (source.window is not None) != (calendar_file is not None):
                    raise BuildBlocked(f"{key}: published calendar artifact is missing or unexpected")
                if calendar_file is not None:
                    active = object_value(read_object(calendar_file).get("activeServices"), "published calendar")
                    if not all(isinstance(active.get(day), list) and active[day] for day in days(source.window)):
                        raise BuildBlocked(f"{key}: published calendar does not cover the required window")
    metrics = dict.fromkeys((
        "artifacts_reused", "artifacts_rebuilt", "bytes_reused", "bytes_written", "bytes_allocated",
        "peak_disk_usage",
    ), 0) | {
        "sources_checked": len(candidate.sources),
        "sources_changed": sum(operation not in (Operation.REUSE, Operation.CALENDAR_ONLY) for operation in work.values())
                           + len(removals),
        "sources_reused": sum(operation in (Operation.REUSE, Operation.CALENDAR_ONLY) for operation in work.values()),
        "sources_preserved_stale": sum(item["operation"] == Operation.PRESERVED_STALE for item in plan["sources"].values()),
        "elapsed_time_by_stage": {"verify_and_plan": time.monotonic() - started},
        "noop_reason": None,
    }
    report = {"stage": "experimental-artifact-reuse", "baselineReleaseID": release_id, "plan": plan,
              "artifactWork": work, "structuralWork": groups, "metrics": metrics}
    if not args.seed and plan["operation"] == Operation.NOOP and all(value == Operation.REUSE for value in work.values()):
        if pointer.resolve(strict=True) != release:
            raise BuildBlocked("active generation changed during planning")
        no_op_files = [path for files in reusable.values() for path in files.values()]
        metrics["artifacts_reused"] = len(no_op_files)
        metrics["bytes_reused"] = sum(path.stat().st_size for path in no_op_files)
        metrics["noop_reason"] = "all verified inputs, generated artifacts and calendar windows match"
        return report, 0

    parent = args.output.parent.resolve(strict=True)
    destination = parent / args.output.name
    if destination.exists() or destination.is_symlink() or destination == root or root in destination.parents:
        raise BuildBlocked("output must be a new path outside the release data root")
    if parent.stat().st_dev != root.stat().st_dev:
        raise BuildBlocked("detached output and data root must use the same filesystem")
    estimates = object_value(payload.get("diskEstimates"), "disk estimates")
    disk_work = {"operation": Operation.FULL_REBUILD if args.seed else Operation.SCOPED_UPDATE}
    started_free = free_bytes(parent)
    budget = disk_plan(disk_work, estimates, database.stat().st_size, started_free, args.minimum_free_gib)
    budget["artifactStagePeakBytes"] = budget["artifactsBytes"] + max(
        budget["beforeCloneWorkspaceBytes"], budget["workspaceBytes"],
    )
    report["disk"] = budget
    if budget["status"] != "PASS":
        raise BuildBlocked(f"disk forecast {budget['status']}")
    copy_bytes = sum(
        path.stat().st_size for key, files in reusable.items() for relative, path in files.items()
        if not (calendars[key] if relative == "calendar.json" else artifact_group(relative) in groups[key])
    )
    if copy_bytes > budget["artifactsBytes"]:
        raise BuildBlocked("disk forecast does not cover independent copies of reused artifacts")

    def check_disk():
        snapshot_available(parent, started_free, budget, metrics)

    lease_fd = None

    def guarded(command, location):
        return run_guarded(
            command, location, args.minimum_free_gib,
            minimum_available_bytes=started_free - budget["artifactStagePeakBytes"],
            observe_free=lambda available: measure_disk(available, started_free, metrics),
            pass_fds=(lease_fd,) if lease_fd is not None else (),
        )

    checked_at = time.monotonic()
    with workspace(parent, ".phase2-artifacts-") as (temporary, lease_fd):
        staging = Path(temporary) / "result"
        artifacts = staging / "phase2-artifacts"
        artifacts.mkdir(parents=True)
        results = {}
        for key, source in sorted(candidate.sources.items()):
            check_disk()
            source_start = time.monotonic()
            results[key] = prepare_source(
                key, source, reusable.get(key, {}), old_sources.get(key, {}), keys[key], groups[key], calendars[key],
                artifacts / key, feeds[key], configs[key], guarded, check_disk, metrics,
            )
            metrics["elapsed_time_by_stage"][f"source:{key}"] = time.monotonic() - source_start
        receipt_path = staging / RECEIPT
        write_json(receipt_path, {"schemaVersion": 1, "generatorFingerprint": fingerprint, "sources": results})
        named_bytes = metrics["bytes_allocated"] + receipt_path.stat().st_blocks * 512
        metrics["peak_disk_usage"] = max(metrics["peak_disk_usage"], named_bytes)
        if named_bytes > budget["artifactStagePeakBytes"]:
            raise BuildBlocked("allocated artifact files exceed the planned stage peak")
        check_disk()
        if pointer.resolve(strict=True) != release or destination.exists() or destination.is_symlink():
            raise BuildBlocked("baseline or detached target changed before handoff")
        # Claim an empty destination, then hand off the complete directory in one rename.
        destination.mkdir()
        try:
            os.replace(staging, destination)
        except BaseException:
            destination.rmdir()
            raise
    metrics["elapsed_time_by_stage"]["prepare_artifacts"] = time.monotonic() - checked_at
    return report, 0



def assert_owned_worker_path(output: Path) -> None:
    if len(output.parents) < 4 or not output.parents[3].name.startswith(".phase2-artifacts-"):
        raise BuildBlocked("artifact worker requires an owned private workspace")
    if output.parent.resolve(strict=True) != output.parent or output.is_symlink():
        raise BuildBlocked("artifact worker output cannot traverse symlinks")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path)
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--seed", action="store_true")
    parser.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
    parser.add_argument("--render", nargs=3, type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--merge", nargs="+", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--supervisor-pid", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.render:
        archive, output, config = args.render
        assert_owned_worker_path(output)
        if output.name != "structural" or config != regular_file(output.parent, ".provider.json"):
            raise BuildBlocked("invalid artifact worker output")
        recipe = read_object(config)
        for path in output.rglob("*"):
            relative = f"structural/{path.relative_to(output).as_posix()}"
            if path.is_symlink() or (path.is_file() and artifact_group(relative) in recipe["groups"]):
                raise BuildBlocked("artifact worker cannot overwrite an existing family")
        os.environ["SQLITE_TMPDIR"] = str(output.parent)
        os.environ["TMPDIR"] = str(output.parent)
        with supervised_worker(args.supervisor_pid):
            build_structural(archive, output, recipe)
        return 0
    if args.merge:
        # The existing bundle builder is also used as a standalone script.
        sys.path.insert(0, str(REPOSITORY / "scripts"))
        from prepare_gtfs_artifacts import merge_gtfs_feed_bundle

        output, *feeds = args.merge
        assert_owned_worker_path(output)
        if output.name != ".bundle.zip" or output.exists():
            raise BuildBlocked("bundle worker requires a fresh output")
        with supervised_worker(args.supervisor_pid):
            merge_gtfs_feed_bundle(feeds, output)
        return 0
    if not all((args.data_root, args.inputs, args.output)):
        parser.error("--data-root, --inputs and --output are required")

    def interrupted(_signum, _frame):
        raise BuildBlocked("artifact preparation interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        report, status = execute(args)
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        print(json.dumps({"stage": "experimental-artifact-reuse", "status": "BLOCKED", "reason": str(error)}))
        return 75
    print(json.dumps(report, sort_keys=True))
    return status


if __name__ == "__main__":
    sys.exit(main())
