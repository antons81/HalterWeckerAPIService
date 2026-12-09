"""Resolve Austrian GTFS inputs from explicit provenance, never from filename year."""

from __future__ import annotations

import json
import re
import warnings
import zipfile
from pathlib import Path
from typing import Iterable, Mapping

try:
    from .gtfs_source_cache import REQUIRED_GTFS_FILES
    from .artifact_provenance import file_artifact_provenance
except ImportError:
    from gtfs_source_cache import REQUIRED_GTFS_FILES
    from artifact_provenance import file_artifact_provenance


def resolve_austrian_artifacts(
    sources: Iterable[Mapping[str, object]],
    directory: Path,
    manifest_path: Path | None = None,
    *, source_ids: set[str] | None = None,
) -> dict[str, Path]:
    components = resolve_austrian_artifact_components(
        sources, directory, manifest_path, source_ids=source_ids,
    )
    result = {}
    for source_id, paths in components.items():
        if len(paths) != 1:
            raise ValueError(
                f"Austrian GTFS source {source_id} has {len(paths)} ambiguous annual components; "
                "the selected archive is not unambiguous; "
                "use resolve_austrian_artifact_components"
            )
        result[source_id] = paths[0]
    return result


def resolve_austrian_artifact_components(
    sources: Iterable[Mapping[str, object]],
    directory: Path,
    manifest_path: Path | None = None,
    *, source_ids: set[str] | None = None,
) -> dict[str, list[Path]]:
    registry = {str(source["id"]): source for source in sources}
    selected = set(registry) if source_ids is None else source_ids
    if not selected.issubset(registry):
        raise ValueError(f"Unknown Austrian GTFS sources: {sorted(selected - set(registry))}")
    automatic_manifest = directory / "artifacts.json"
    if manifest_path is None and (automatic_manifest.exists() or automatic_manifest.is_symlink()):
        manifest_path = automatic_manifest
    if manifest_path is None:
        result = {}
        for source_id in sorted(selected):
            candidates = sorted(directory.glob(f"{source_id}-*.zip"))
            valid = [path for path in candidates if path.is_file()]
            for path in candidates:
                if not path.is_file():
                    warnings.warn(f"Ignoring unavailable Austrian GTFS alias: {path}", RuntimeWarning)
            years = [path.stem.rsplit("-", 1)[-1] for path in valid]
            if (not valid or len(years) != len(set(years))
                    or any(not re.fullmatch(r"\d{4}", year) for year in years)):
                raise ValueError(
                    f"Austrian GTFS source {source_id}: expected unambiguous year-labelled archives, found {len(valid)}; "
                    "refresh MVO inputs or supply --austrian-artifacts manifest"
                )
            result[source_id] = sorted(
                valid, key=lambda path: int(path.stem.rsplit("-", 1)[-1]),
            )
        return result
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"Cannot read Austrian GTFS manifest {manifest_path}: {error}") from error
    if not isinstance(payload, dict) or not isinstance(payload.get("sources"), list):
        raise ValueError(f"Invalid Austrian GTFS manifest: {manifest_path}")
    entries = {}
    for entry in payload["sources"]:
        if not isinstance(entry, dict):
            raise ValueError(f"Invalid Austrian GTFS entry in {manifest_path}")
        source_id = entry.get("source")
        if not isinstance(source_id, str) or source_id not in registry or source_id in entries:
            raise ValueError(f"Unexpected or duplicate Austrian GTFS source {source_id!r} in {manifest_path}")
        entries[source_id] = entry
    if set(entries) != set(registry):
        raise ValueError(f"Incomplete Austrian GTFS manifest {manifest_path}: missing {sorted(set(registry) - set(entries))}")
    result = {}
    for source_id in sorted(selected):
        source = registry[source_id]
        entry = entries[source_id]
        if (entry.get("datasetId") != source["datasetId"]
                or isinstance(entry.get("year"), bool) or not isinstance(entry.get("year"), int)
                or entry["year"] <= 0 or not isinstance(entry.get("sha256"), str)
                or re.fullmatch(r"[0-9a-f]{64}", entry["sha256"]) is None
                or isinstance(entry.get("size"), bool)):
            raise ValueError(f"Invalid Austrian GTFS provenance for source {source_id} in {manifest_path}")
        raw_components = entry.get("componentSources")
        component_entries = raw_components if isinstance(raw_components, list) and raw_components else [entry]
        paths_by_year = {}
        years = set()
        for component in component_entries:
            if not isinstance(component, dict):
                raise ValueError(f"Invalid Austrian GTFS component provenance for source {source_id}")
            if (component.get("source", source_id) != source_id
                    or component.get("datasetId", source["datasetId"]) != source["datasetId"]
                    or isinstance(component.get("year"), bool)
                    or not isinstance(component.get("year"), int)
                    or component["year"] <= 0
                    or component["year"] in years):
                raise ValueError(f"Invalid or duplicate Austrian component identity for source {source_id}")
            years.add(component["year"])
            component_sha = component.get("sha256")
            component_size = component.get("size")
            component_path_value = component.get("immutablePath") or component.get("path")
            if (not isinstance(component_sha, str)
                    or re.fullmatch(r"[0-9a-f]{64}", component_sha) is None
                    or isinstance(component_size, bool) or not isinstance(component_size, int) or component_size <= 0
                    or not isinstance(component_path_value, str) or not component_path_value):
                raise ValueError(f"Incomplete Austrian component provenance for source {source_id}")
            component_path = Path(component_path_value)
            if not component_path.is_absolute():
                component_path = manifest_path.parent / component_path
            try:
                if not component_path.is_file():
                    raise ValueError(f"archive is missing: {component_path}")
                digest, size = file_artifact_provenance(component_path)
                if digest != component_sha or size != component_size:
                    raise ValueError(f"archive checksum/size mismatch: {component_path}")
                with zipfile.ZipFile(component_path) as archive:
                    names = {Path(name).name for name in archive.namelist() if not name.endswith("/")}
                    if not REQUIRED_GTFS_FILES.issubset(names):
                        raise ValueError("archive is missing required GTFS tables")
                    archive.testzip()
            except (OSError, ValueError, zipfile.BadZipFile) as error:
                raise ValueError(f"Austrian GTFS source {source_id} failed input validation: {error}") from error
            paths_by_year[component["year"]] = component_path
        result[source_id] = [paths_by_year[year] for year in sorted(paths_by_year)]
    return result
