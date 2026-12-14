"""Deterministic provenance helpers for release input artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path
from typing import Any, Callable


ProgressCallback = Callable[[int, int, int, int], None]


def file_artifact_provenance(
    path: Path, *, progress: ProgressCallback | None = None,
) -> tuple[str, int]:
    digest_builder = hashlib.sha256()
    total_size = path.stat().st_size
    processed_size = 0
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest_builder.update(chunk)
            processed_size += len(chunk)
            if progress is not None:
                progress(processed_size, total_size, 0, 1)
    if progress is not None:
        progress(processed_size, total_size, 1, 1)
    return digest_builder.hexdigest(), total_size


def directory_artifact_provenance(
    path: Path, *, excluded: frozenset[str] = frozenset(),
    legacy_path_order: bool = False,
    progress: ProgressCallback | None = None,
) -> tuple[str, int]:
    digest_builder = hashlib.sha256()
    files = sorted((item for item in path.rglob("*")
                    if item.is_file() and item.relative_to(path).as_posix() not in excluded),
                   key=None if legacy_path_order else lambda item: item.relative_to(path).as_posix())
    if not files:
        raise ValueError(f"Artifact directory is empty: {path}")
    file_sizes = [file_path.stat().st_size for file_path in files]
    total_size = sum(file_sizes)
    processed_size = 0
    for file_index, (file_path, file_size) in enumerate(zip(files, file_sizes), start=1):
        if file_path.stat().st_size != file_size:
            raise ValueError(f"Artifact changed while hashing: {file_path.name}")
        relative_path = file_path.relative_to(path).as_posix().encode("utf-8")
        digest_builder.update(len(relative_path).to_bytes(8, "big"))
        digest_builder.update(relative_path)
        digest_builder.update(file_size.to_bytes(8, "big"))
        with file_path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest_builder.update(chunk)
                processed_size += len(chunk)
                if progress is not None:
                    progress(processed_size, total_size, file_index - 1, len(files))
        if progress is not None:
            progress(processed_size, total_size, file_index, len(files))
    return digest_builder.hexdigest(), total_size


def stop_data_artifact_provenance(
    path: Path, *, legacy_path_order: bool = False, progress: ProgressCallback | None = None,
) -> tuple[str, int]:
    """Hash the build tree while checking the separately refreshed radar manifest."""
    relative = "manifest/transit-radar-cities.json"
    runtime = path / relative
    if runtime.exists() or runtime.is_symlink():
        if runtime.is_symlink() or not runtime.is_file():
            raise ValueError("runtime transit radar manifest is not a regular file")
        try:
            payload = json.loads(runtime.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise ValueError("runtime transit radar manifest is invalid") from error
        if not isinstance(payload, dict) or not isinstance(payload.get("cities"), list):
            raise ValueError("runtime transit radar manifest is invalid")
    return directory_artifact_provenance(path, excluded=frozenset({relative}), legacy_path_order=legacy_path_order, progress=progress)


def artifact_provenance(path: Path, *, progress: ProgressCallback | None = None) -> tuple[str, int]:
    if path.is_dir():
        return directory_artifact_provenance(path, progress=progress)
    if path.is_file():
        return file_artifact_provenance(path, progress=progress)
    raise ValueError(f"Artifact path does not exist: {path}")


def canonical_content_provenance(
    payload: Any,
    *,
    identity: str,
) -> tuple[str, int]:
    encoded = json.dumps(
        {"identity": identity, "payload": payload},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest(), len(encoded)


def immutable_file_path(path: Path, digest: str) -> Path:
    """Return a digest-named hardlink without copying large downloaded files."""
    if not path.is_file():
        return path
    immutable = path.with_name(f"{digest}{path.suffix or '.artifact'}")
    if immutable.resolve() == path.resolve():
        return immutable
    if immutable.exists():
        return immutable
    try:
        os.link(path, immutable)
    except FileExistsError:
        pass
    except OSError:
        # Filesystems without hardlink support still get a deterministic path;
        # the release validator will detect a later content mutation.
        return path
    return immutable


def provenance_record(
    *,
    source_id: str,
    path: str,
    digest: str,
    size: int,
    origin: str,
    status: str = "used",
) -> dict[str, object]:
    return {
        "sourceID": source_id,
        "path": path,
        "sha256": digest,
        "size": size,
        "origin": origin,
        "status": status,
    }


def _unique_json_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate provenance key: {key}")
        result[key] = value
    return result


def update_input_provenance(
    output: Path, *, sources=None, skipped=None, invalidate: str | None = None,
    replace_source_ids: frozenset[str] = frozenset(),
) -> None:
    """Merge receipts within one candidate, with explicit invalidation for fallback."""
    path = output / "provenance/input-artifacts.json"
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        if invalidate is not None:
            return
        mode = None
    if mode is not None and not stat.S_ISREG(mode):
        raise ValueError("input provenance must be a regular file")

    payload = (json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_fields)
               if mode is not None else {})
    if not isinstance(payload, dict):
        raise ValueError("input provenance must be a JSON object")

    for group, incoming in (("sources", sources), ("skipped", skipped)):
        if incoming is None and group not in payload and not (group == "sources" and invalidate):
            continue
        records = payload.setdefault(group, {})
        if not isinstance(records, dict) or any(
            not isinstance(value, dict) or value.get("sourceID", key) != key
            for key, value in records.items()
        ):
            raise ValueError(f"invalid input provenance group: {group}")
        # A scoped build copies its baseline before regenerating selected providers.
        for key in tuple(records):
            if key in replace_source_ids or key.partition(":")[0] in replace_source_ids:
                del records[key]
        for key, value in (incoming or {}).items():
            if key in records and records[key] != value:
                raise ValueError(f"conflicting input provenance for {key}")
            records[key] = value

    if payload.get("sources", {}).keys() & payload.get("skipped", {}).keys():
        raise ValueError("a source has both accepted and skipped input provenance")
    if invalidate is not None and payload["sources"].pop(invalidate, None) is None:
        return

    encoded = json.dumps(payload, ensure_ascii=False, indent=2)
    if mode is not None and path.read_text(encoding="utf-8") == encoded:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".input-artifacts-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            if mode is not None:
                os.fchmod(stream.fileno(), stat.S_IMODE(mode))
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(name).unlink(missing_ok=True)
