"""Prepare registered source artifacts for journaled incremental publication."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

from scripts.artifact_only_operations import (
    output_paths_for_source,
    rnv_dependency_evidence,
    validate_rnv_dependency_evidence,
)
from scripts.native_incremental_transaction import ArtifactReplacement


class ArtifactRebuildError(RuntimeError):
    """A changed artifact could not be rebuilt from verified current inputs."""


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=False, sort_keys=True, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def _source_path(source: dict, work_root: Path) -> Path:
    raw = source.get("path")
    if not isinstance(raw, str) or not raw:
        raise ArtifactRebuildError("verified artifact input path is missing")
    path = Path(raw)
    if path.is_symlink():
        raise ArtifactRebuildError("artifact input path is a symbolic link")
    if not path.is_absolute():
        path = work_root / path
    resolved = path.resolve(strict=True)
    root = work_root.resolve(strict=True)
    if root not in resolved.parents or not resolved.is_file() or resolved.is_symlink():
        raise ArtifactRebuildError("artifact input is outside the owned upstream workspace")
    if source.get("status") != "verified" or source.get("validation") != "passed":
        raise ArtifactRebuildError("artifact rebuild input is not verified")
    expected_size = source.get("rawArtifactSize", source.get("size"))
    if isinstance(expected_size, int) and resolved.stat().st_size != expected_size:
        raise ArtifactRebuildError("verified artifact input size changed after planning")
    return resolved


def _verify_source_identity(source: dict, path: Path) -> str:
    """Verify raw archives by file hash and canonical catalogs by their validated digest."""
    expected_sha = source.get("sha256")
    if not isinstance(expected_sha, str) or len(expected_sha) != 64:
        raise ArtifactRebuildError("verified artifact input checksum is missing")
    if source.get("artifactAdapter") == "kyiv-systems":
        from scripts.kyiv_open_data import validate_kyiv_systems_artifact

        artifact = validate_kyiv_systems_artifact(path)
        provenance = artifact.get("source", {})
        if (provenance.get("contentDigest") != expected_sha
                or provenance.get("contentSize") != source.get("size")):
            raise ArtifactRebuildError("verified Kyiv systems content identity changed after planning")
        raw_sha = source.get("rawArtifactSHA256")
        raw_size = source.get("rawArtifactSize")
        if (isinstance(raw_sha, str) and _file_sha256(path) != raw_sha
                or isinstance(raw_size, int) and path.stat().st_size != raw_size):
            raise ArtifactRebuildError("verified Kyiv systems file identity changed after planning")
        return expected_sha
    if _file_sha256(path) != expected_sha:
        raise ArtifactRebuildError("verified artifact input checksum changed after planning")
    return expected_sha


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _merge_city_manifest(active: Path, staged: Path, entries: list[dict]) -> None:
    current = _read_json(active)
    if not isinstance(current, list):
        raise ArtifactRebuildError("published city manifest is invalid")
    replacements = {str(item.get("id")): item for item in entries}
    if any(not key or key == "None" for key in replacements):
        raise ArtifactRebuildError("rebuilt city manifest contains an invalid city ID")
    merged = [replacements.pop(str(item.get("id")), item) for item in current]
    merged.extend(replacements[key] for key in sorted(replacements))
    merged.sort(key=lambda item: (str(item.get("name", "")).casefold(), str(item.get("id", ""))))
    _write_json(staged, merged)


def _merge_radar(active: Path, staged: Path, incoming: list[dict], adapter: str) -> None:
    current = _read_json(active)
    if not isinstance(current, dict) or not isinstance(current.get("cities"), list):
        raise ArtifactRebuildError("published transit radar manifest is invalid")
    by_id = {str(item.get("appCityID")): item for item in current["cities"]}
    for generated in incoming:
        city_id = str(generated.get("appCityID", ""))
        if not city_id or not isinstance(generated.get("providers"), list):
            raise ArtifactRebuildError("rebuilt radar city is invalid")
        existing = by_id.get(city_id)
        if existing is None:
            by_id[city_id] = generated
            continue
        providers = existing.get("providers")
        if not isinstance(providers, list):
            raise ArtifactRebuildError("published radar providers are invalid")
        if adapter == "netherlands":
            owned = lambda row: str(row.get("providerID", "")).startswith("netherlands-")
        else:
            owned = lambda row: row.get("adapter") == "rnv" or str(
                row.get("providerID", "")
            ).startswith("rnv-")
        existing["providers"] = [row for row in providers if not owned(row)] + [
            row for row in generated["providers"] if owned(row)
        ]
        by_id[city_id] = existing
    result = dict(current)
    result["cities"] = sorted(by_id.values(), key=lambda item: str(item.get("appCityID", "")))
    _write_json(staged, result)


def _merge_manifest_files(release: Path, output_root: Path, entries: list[dict]) -> None:
    if not entries:
        return
    city_manifest = output_root / "cities.json"
    _merge_city_manifest(
        release / "stop-data/cities.json", city_manifest, entries,
    )
    previous = _read_json(release / "stop-data/manifest.json")
    if not isinstance(previous, dict):
        raise ArtifactRebuildError("published stop-data manifest is invalid")
    _write_json(output_root / "manifest.json", {
        **previous,
        "version": date.today().isoformat(),
        "cities": _read_json(city_manifest),
    })


def _write_receipt(release: Path, output_root: Path, updates: dict[str, dict]) -> None:
    current_path = release / "stop-data/provenance/input-artifacts.json"
    current = _read_json(current_path) if current_path.is_file() else {}
    if not isinstance(current, dict):
        raise ArtifactRebuildError("published input artifact receipt is invalid")
    sources = current.setdefault("sources", {})
    if not isinstance(sources, dict):
        raise ArtifactRebuildError("published input artifact source receipts are invalid")
    for source_id, update in updates.items():
        record = dict(sources.get(source_id, {}))
        record.update({
            "sourceID": source_id,
            "sha256": update["sha256"],
            "size": update.get("size", record.get("size")),
            "status": "used",
        })
        for key in ("rawArtifactSHA256", "rawArtifactSize"):
            if key in update:
                record[key] = update[key]
        if "generatedCities" in update:
            record["generatedCities"] = update["generatedCities"]
        if "rnvDependencyEvidence" in update:
            record["rnvDependencyEvidence"] = update["rnvDependencyEvidence"]
        sources[source_id] = record
    _write_json(output_root / "provenance/input-artifacts.json", current)


def _artifact_files(source_output: Path, shared_output: Path, source_id: str,
                    adapter_id: str, repository: Path, release: Path,
                    receipt: dict) -> list[tuple[Path, str]]:
    paths = output_paths_for_source(source_id, adapter_id, repository, release, receipt)
    files: dict[str, Path] = {}
    for target in paths:
        relative = Path(target).relative_to("stop-data")
        generated = None
        for root in (source_output, shared_output):
            candidate = root / relative
            if candidate.is_symlink():
                raise ArtifactRebuildError("rebuilt artifact output is a symlink")
            if candidate.exists():
                generated = candidate
                break
        if generated is not None and generated.is_file():
            files[target] = generated
            continue
        if generated is not None and generated.is_dir():
            members = 0
            for item in sorted(generated.rglob("*")):
                if item.is_symlink():
                    raise ArtifactRebuildError("rebuilt artifact tree contains a symlink")
                if item.is_file():
                    members += 1
                    files[(Path(target) / item.relative_to(generated)).as_posix()] = item
            if members:
                continue
        if generated is None and (release / target).is_file() and not (release / target).is_symlink():
            files[target] = release / target
            continue
        raise ArtifactRebuildError(f"rebuilt output contract is incomplete: {target}")
    return [(path, target) for target, path in sorted(files.items())]


def _rnv_municipalities(repository: Path, work_root: Path, expected: dict,
                        gateway_url: str) -> list[dict]:
    from scripts.build_stop_packages import (
        BKG_MUNICIPALITIES_URL,
        municipalities_from_features,
    )

    cache_name = "municipalities-" + hashlib.sha256(
        BKG_MUNICIPALITIES_URL.encode("utf-8"),
    ).hexdigest() + ".json"
    cached = _read_json(work_root / "cache/bkg" / cache_name)
    if (not isinstance(cached, dict) or cached.get("source") != BKG_MUNICIPALITIES_URL
            or not isinstance(cached.get("features"), list)):
        raise ArtifactRebuildError("verified RNV municipality input is unavailable")
    encoded = json.dumps(cached["features"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if hashlib.sha256(encoded).hexdigest() != cached.get("sha256"):
        raise ArtifactRebuildError("RNV municipality cache checksum is invalid")
    municipalities = municipalities_from_features(cached["features"])
    actual = rnv_dependency_evidence(municipalities, gateway_url)
    if not validate_rnv_dependency_evidence(expected) or actual != expected:
        raise ArtifactRebuildError("RNV rebuild inputs differ from verified dependency evidence")
    return municipalities


def prepare_artifact_rebuilds(
    repository: Path,
    release: Path,
    work_root: Path,
    payload: dict,
    plan: dict,
) -> tuple[list[ArtifactReplacement], dict[str, dict]]:
    """Build only changed registered artifacts and return journal-ready file replacements."""
    from scripts.artifact_only_operations import configured_artifact_adapters
    from scripts.incremental_unified_sqlite import source_registry
    from scripts.build_stop_packages import (
        BKG_MUNICIPALITIES_URL,
        build_city_line_catalogs,
        build_lines_by_stop_id_noncanonical,
        build_nl_departure_index,
        build_nl_route_index,
        build_nl_stop_packages,
        build_rnv_assets,
        build_swiss_stop_packages,
        build_vbb_network_indexes,
        load_cities,
        load_municipalities,
        nl_city_ids,
        swiss_stops,
        transit_radar_manifest,
    )
    from scripts.kyiv_open_data import validate_kyiv_systems_artifact

    rebuilds = {
        source_id: row for source_id, row in plan.get("artifactSources", {}).items()
        if isinstance(row, dict) and row.get("operation") == "ARTIFACT_REBUILD"
    }
    if not rebuilds:
        return [], {}
    configured = configured_artifact_adapters(repository, source_registry(repository))
    sources = payload.get("sources")
    if not isinstance(sources, dict):
        raise ArtifactRebuildError("current verified artifact sources are missing")
    output_root = work_root / "artifact-prepared/stop-data"
    output_root.mkdir(parents=True, exist_ok=True)
    source_updates: dict[str, dict] = {}
    manifest_entries: list[dict] = []
    radar_updates: list[tuple[str, list[dict]]] = []
    receipts: dict[str, dict] = {}

    for source_id in sorted(rebuilds):
        source = sources.get(source_id)
        config = configured.get(source_id)
        if not isinstance(source, dict) or not isinstance(config, dict):
            raise ArtifactRebuildError(f"{source_id}: verified artifact configuration is missing")
        adapter_id = config.get("artifactAdapter")
        if adapter_id not in {
            "netherlands-stop-packages",
            "rnv-network-overlay",
            "swiss-departure-index",
            "vbb-network-index",
            "kyiv-systems",
        }:
            raise ArtifactRebuildError(f"{source_id}: artifact adapter is not executable")
        input_path = _source_path(source, work_root)
        try:
            expected_sha = _verify_source_identity(source, input_path)
        except ArtifactRebuildError as error:
            raise ArtifactRebuildError(f"{source_id}: {error}") from error
        output = work_root / "artifact-prepared" / source_id
        output.mkdir(parents=True, exist_ok=False)
        receipt = {"sha256": expected_sha, "size": source.get("size", input_path.stat().st_size)}
        for key in ("rawArtifactSHA256", "rawArtifactSize"):
            if key in source:
                receipt[key] = source[key]

        if adapter_id == "netherlands-stop-packages":
            cities = load_cities(repository / "config/cities.json")
            nl_cities = [city for city in cities if str(city["id"]) in nl_city_ids(cities)]
            with zipfile.ZipFile(input_path) as archive:
                entries = build_nl_stop_packages(archive, nl_cities, output)
                build_nl_route_index(archive, nl_cities, output)
                build_nl_departure_index(archive, nl_cities, output)
                stop_rows = [row for city in nl_cities for row in _read_json(
                    output / "stops" / f'{city["id"]}.json'
                )]
                stop_ids = {str(row["id"]) for row in stop_rows}
                lines = build_lines_by_stop_id_noncanonical(
                    list(swiss_stops(_iter_gtfs_table(archive, "stops.txt"))),
                    _iter_gtfs_table(archive, "stop_times.txt"),
                    _read_table(archive, "trips.txt"),
                    _read_table(archive, "routes.txt"),
                    included_stop_ids=stop_ids,
                )
            package_stops = {str(city["id"]): _read_json(
                output / "stops" / f'{city["id"]}.json'
            ) for city in nl_cities}
            build_city_line_catalogs(
                output, entries, package_stops, lines, nl_cities,
            )
            radar_updates.append(("netherlands", transit_radar_manifest(
                nl_cities, package_stops_by_city_id=package_stops, lines_by_stop_id=lines,
            )["cities"]))
            manifest_entries.extend(entries)
        elif adapter_id == "swiss-departure-index":
            cities = load_cities(repository / "config/swiss-cities.json")
            with zipfile.ZipFile(input_path) as archive:
                entries = build_swiss_stop_packages(archive, cities, output)
            command = [
                sys.executable, "-B", str(repository / "scripts/build_swiss_departure_index.py"),
                "--gtfs-url", str(input_path), "--cities", str(repository / "config/swiss-cities.json"),
                "--output", str(output / "swiss-static"),
            ]
            previous_receipt_path = release / "stop-data/provenance/input-artifacts.json"
            previous_static = release / "stop-data/swiss-static"
            if (previous_receipt_path.is_file() and not previous_receipt_path.is_symlink()
                    and previous_static.is_dir() and not previous_static.is_symlink()):
                try:
                    previous_sources = _read_json(previous_receipt_path).get("sources", {})
                except (OSError, UnicodeDecodeError, AttributeError, json.JSONDecodeError):
                    previous_sources = {}
                previous_source = previous_sources.get(source_id) if isinstance(previous_sources, dict) else None
                if isinstance(previous_source, dict) and previous_source.get("sha256") == expected_sha:
                    command.extend(("--reuse-from", str(previous_static)))
            subprocess.run(command, cwd=repository, check=True, env=os.environ.copy())
            manifest_entries.extend(entries)
        elif adapter_id == "rnv-network-overlay":
            cities = load_cities(repository / "config/cities.json")
            expected_dependencies = source.get("rnvDependencyEvidence")
            if not isinstance(expected_dependencies, dict):
                expected_dependencies = source.get("semanticFingerprints", {}).get("rnvDependencyEvidence")
            municipalities = _rnv_municipalities(
                repository, work_root, expected_dependencies,
                os.environ.get("RNV_GATEWAY_URL", ""),
            )
            manifest = _read_json(release / "stop-data/cities.json")
            with zipfile.ZipFile(input_path) as archive:
                radar_cities, generated_cities = build_rnv_assets(
                    archive, output, manifest, cities, municipalities,
                    os.environ.get("RNV_GATEWAY_URL", "").strip(),
                )
            radar_updates.append(("rnv", radar_cities))
            receipt["generatedCities"] = sorted(generated_cities)
            receipt["rnvDependencyEvidence"] = expected_dependencies
        elif adapter_id == "vbb-network-index":
            cities = load_cities(repository / "config/cities.json")
            with zipfile.ZipFile(input_path) as archive:
                build_vbb_network_indexes(archive, output, cities)
        else:
            validate_kyiv_systems_artifact(input_path)
            target = output / "transit/kyiv-systems.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(input_path, target)
            validate_kyiv_systems_artifact(target)

        receipts[source_id] = receipt
        source_updates[source_id] = {
            "adapter": adapter_id,
            "inputSHA256": expected_sha,
            "dependencySHA256": source.get("artifactDependencies"),
            "outputPaths": output_paths_for_source(
                source_id, adapter_id, repository, release, receipt,
            ),
            "sourceRecord": source,
        }

    _merge_manifest_files(release, output_root, manifest_entries)
    for adapter, radar_rows in radar_updates:
        radar_target = output_root / "transit-radar-cities.json"
        if radar_target.is_file():
            current = _read_json(radar_target)
            _write_json(work_root / "artifact-prepared/radar-merge-base.json", current)
            base = work_root / "artifact-prepared/radar-merge-base.json"
        else:
            base = release / "stop-data/transit-radar-cities.json"
        merged = output_root / f".radar-{adapter}.json"
        _merge_radar(base, merged, radar_rows, adapter)
        os.replace(merged, radar_target)

    _write_receipt(release, output_root, receipts)
    replacements: dict[str, Path] = {}
    for source_id, update in source_updates.items():
        adapter_id = update["adapter"]
        receipt = receipts[source_id]
        for source_path, target in _artifact_files(
            work_root / "artifact-prepared" / source_id, output_root,
            source_id, adapter_id, repository, release, receipt,
        ):
            previous = replacements.get(target)
            if previous is not None and previous != source_path:
                if previous.read_bytes() != source_path.read_bytes():
                    raise ArtifactRebuildError(f"multiple artifact adapters produced {target}")
            replacements[target] = source_path
    receipt_source = output_root / "provenance/input-artifacts.json"
    if receipts:
        replacements["stop-data/provenance/input-artifacts.json"] = receipt_source
    for source_id, update in source_updates.items():
        update["outputPaths"] = sorted(set(update["outputPaths"]))
    return [ArtifactReplacement(path, target) for target, path in sorted(replacements.items())], source_updates


def _iter_gtfs_table(archive: zipfile.ZipFile, name: str):
    from scripts.gtfs_csv import normalized_dict_reader

    with archive.open(name) as raw:
        yield from normalized_dict_reader((line.decode("utf-8-sig") for line in raw))


def _read_table(archive: zipfile.ZipFile, name: str) -> list[dict[str, str]]:
    from scripts.build_stop_packages import load_table

    return load_table(archive, name)
