"""Verified regional stop package caching for the production entry point."""
from __future__ import annotations

import hashlib
import json
import shutil
import tempfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.artifact_provenance import artifact_provenance
from scripts.build_stop_packages import DirectoryGTFSArchive, TemporaryZipArchive
from scripts.stop_package_cache import GermanStopPackageCache


def regional_package_cache_key(source, archives, cities, configuration, *, include_departures=False):
    """Bind regional outputs to exact inputs and the code that produces them."""
    root = Path(__file__).resolve().parents[1]
    support = ["scripts/build_stop_packages.py", "scripts/gtfs_csv.py",
               "scripts/gtfs_stop_metadata.py"]
    if source == "austria":
        support.extend(("scripts/austrian_rollover.py", "scripts/austrian_sources.py"))
    if include_departures:
        support.append("scripts/gtfs_early_validation.py")
    inputs = []
    for identity, archive in archives:
        if source in {"swiss", "austria"}:
            # These package builders consume only stops.txt; provenance is recorded separately.
            digest = hashlib.sha256()
            size = 0
            with archive.open("stops.txt") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
                    size += len(chunk)
            inputs.append({"identity": identity, "stopsSHA256": digest.hexdigest(), "size": size})
            continue
        if isinstance(archive, DirectoryGTFSArchive):
            path = archive.root
        elif isinstance(archive, TemporaryZipArchive):
            path = archive._temporary_path
        else:
            filename = getattr(archive, "filename", None)
            if not filename:
                raise ValueError("regional archive has no verifiable path")
            path = Path(filename)
        digest, size = artifact_provenance(path)
        inputs.append({"identity": identity, "sha256": digest, "size": size})
    payload = {
        "schemaVersion": 1, "source": source, "inputs": inputs,
        "cities": cities, "configuration": configuration,
        "support": {name: artifact_provenance(root / name)[0] for name in support},
    }
    if include_departures:
        payload["serviceDate"] = datetime.now(ZoneInfo("Europe/Amsterdam")).date().isoformat()
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def cached_regional_packages(source, archives, cities, configuration, output, cache_root, build,
                             *, include_departures=False):
    """Reuse complete, verified regional outputs or build them in an isolated directory."""
    directories = ("stops", "routes", "departures") if include_departures else ("stops",)
    try:
        key = regional_package_cache_key(source, archives, cities, configuration,
                                         include_departures=include_departures)
        cache = GermanStopPackageCache(cache_root, key,
                                       artifact_directories=directories, copy_on_restore=True)
        cached, reason = cache.load(key, output)
    except (OSError, ValueError, TypeError) as error:
        print(f"[RegionalPackageCache] source={source} status=SKIPPED reason={type(error).__name__}", flush=True)
        return build(output)
    if cached is not None:
        print(f"[RegionalPackageCache] source={source} status=HIT key={key}", flush=True)
        return cached[0]
    print(f"[RegionalPackageCache] source={source} status=MISS key={key} reason={reason}", flush=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".regional-packages-", dir=output.parent) as temporary:
        stage = Path(temporary)
        manifest = build(stage)
        package_stops = {
            str(item["id"]): json.loads((stage / str(item["url"])).read_text(encoding="utf-8"))
            for item in manifest
        }
        try:
            stored = cache.store(key, stage, manifest, 0, package_stops)
            print(f"[RegionalPackageCache] source={source} status={stored.upper()} key={key}", flush=True)
        except (OSError, ValueError, TypeError) as error:
            print(f"[RegionalPackageCache] source={source} status=SKIPPED reason={type(error).__name__}", flush=True)
        # Materialize only this branch's outputs without replacing existing city files.
        created = []
        try:
            for directory in directories:
                folder = stage / directory
                if not folder.exists():
                    continue
                target_folder = output / directory
                if target_folder.is_symlink():
                    raise ValueError("unsafe regional output directory")
                target_folder.mkdir(parents=True, exist_ok=True)
                for path in sorted(folder.glob("*.json")):
                    target = target_folder / path.name
                    with path.open("rb") as src, target.open("xb") as dst:
                        created.append(target)
                        shutil.copyfileobj(src, dst)
        except BaseException:
            for target in created:
                target.unlink(missing_ok=True)
            raise
        return manifest
