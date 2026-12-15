from __future__ import annotations

import gzip
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path

SCHEMA_VERSION = 1
RECEIPT = "cache-receipt.json"
PACKAGE_STOPS = "package-stops.json.gz"
MAX_CACHE_BYTES = 1024**3


def _canonical_digest(stops, cities, municipalities, generator_fingerprint: str) -> str:
    digest = hashlib.sha256()
    digest.update(b"haltewecker-german-stop-packages-v1\\0")
    digest.update(generator_fingerprint.encode("ascii"))
    for label, rows, identity in (
        (b"stops", stops, "id"),
        (b"cities", cities, "id"),
        (b"municipalities", municipalities, "code"),
    ):
        digest.update(label + b"\\0")
        ordered = sorted(rows, key=lambda row: str(row.get(identity, "")))
        previous_identity = None
        previous_row = None
        for row in ordered:
            row_identity = str(row.get(identity, ""))
            if not row_identity:
                raise ValueError(f"{label.decode()} cache input has no identity")
            if row_identity == previous_identity and row != previous_row:
                raise ValueError(f"conflicting duplicate {label.decode()} identity disables package caching")
            digest.update(json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode())
            digest.update(b"\\n")
            previous_identity, previous_row = row_identity, row
    return digest.hexdigest()


class GermanStopPackageCache:
    def __init__(self, root: Path, generator_fingerprint: str, *, artifact_directories=("stops",),
                 copy_on_restore=False) -> None:
        self.root = root / "stop-packages"
        self.copy_on_restore = copy_on_restore
        self.artifact_directories = frozenset(artifact_directories)
        if "stops" not in self.artifact_directories or not self.artifact_directories <= {"stops", "routes", "departures"}:
            raise ValueError("invalid package cache directories")
        if len(generator_fingerprint) != 64:
            raise ValueError("stop package generator fingerprint must be a SHA-256 digest")
        int(generator_fingerprint, 16)
        self.generator_fingerprint = generator_fingerprint
        self.max_cache_bytes = MAX_CACHE_BYTES

    def key(self, stops, cities, municipalities) -> str:
        return _canonical_digest(stops, cities, municipalities, self.generator_fingerprint)

    def _existing_bytes(self) -> int:
        if not self.root.exists():
            return 0
        if self.root.is_symlink() or not self.root.is_dir():
            return self.max_cache_bytes
        total = 0
        for path in self.root.rglob("*"):
            if path.is_symlink():
                return self.max_cache_bytes
            if path.is_file():
                total += path.stat().st_size
                if total >= self.max_cache_bytes:
                    return total
        return total

    @staticmethod
    def _digest(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def load(self, key: str, output: Path):
        entry = self.root / key
        receipt_path = entry / RECEIPT
        package_directory = entry / "stops"
        if (self.root.is_symlink() or entry.is_symlink() or not entry.is_dir()
                or package_directory.is_symlink() or not package_directory.is_dir()
                or receipt_path.is_symlink() or not receipt_path.is_file()):
            return None, "not-found"
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            if receipt.get("schemaVersion") != SCHEMA_VERSION or receipt.get("key") != key:
                return None, "receipt-mismatch"
            files = receipt["files"]
            package_stops_path = entry / PACKAGE_STOPS
            if self._digest(package_stops_path) != receipt["packageStopsSHA256"]:
                return None, "package-stops-checksum"
            package_stops = json.loads(gzip.decompress(package_stops_path.read_bytes()))
            manifest = receipt["manifest"]
            skipped = receipt["skippedStopCount"]
            if (not isinstance(package_stops, dict)
                    or not isinstance(manifest, list)
                    or not all(isinstance(item, dict) for item in manifest)
                    or isinstance(skipped, bool) or not isinstance(skipped, int)
                    or skipped < 0
                    or not all(isinstance(items, list) for items in package_stops.values())):
                return None, "package-stops-invalid"
            manifest_ids = [str(item.get("id", "")) for item in manifest]
            if (not all(manifest_ids)
                    or len(manifest_ids) != len(set(manifest_ids))
                    or set(manifest_ids) != set(package_stops)
                    or not isinstance(files, dict)
                    or not files):
                return None, "receipt-content-invalid"
            for item in manifest:
                relative_url = item.get("url")
                if not isinstance(relative_url, str) or relative_url not in files:
                    return None, "receipt-manifest-mismatch"
            destination = output / "stops"
            if destination.is_symlink():
                return None, "unsafe-output-directory"
            destination.mkdir(parents=True, exist_ok=True)
            linked = []
            for relative, expected in files.items():
                source = entry / relative
                target = output / relative
                parts = Path(relative).parts
                if (len(parts) != 2 or parts[0] not in self.artifact_directories
                        or Path(relative).is_absolute() or ".." in parts or not relative.endswith(".json")):
                    raise ValueError("unsafe stop package path")
                if target.parent.is_symlink():
                    raise ValueError("unsafe package output directory")
                target.parent.mkdir(parents=True, exist_ok=True)
                if source.is_symlink() or not source.is_file() or self._digest(source) != expected:
                    raise ValueError("cached package checksum mismatch")
                if target.exists() or target.is_symlink():
                    raise ValueError("stop package target already exists")
                if self.copy_on_restore:
                    with source.open("rb") as src, target.open("xb") as dst:
                        linked.append(target)
                        shutil.copyfileobj(src, dst)
                else:
                    if source.stat().st_dev != target.parent.stat().st_dev:
                        raise OSError("stop package cache is on another filesystem")
                    os.link(source, target)
                    linked.append(target)
            return (manifest, skipped, package_stops), "hit"
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            for target in locals().get("linked", []):
                target.unlink(missing_ok=True)
            return None, "invalid"

    def store(self, key: str, output: Path, manifest, skipped_stop_count: int, package_stops) -> str:
        self.root.mkdir(parents=True, exist_ok=True)
        if self.root.is_symlink():
            return "unsafe-cache-root"
        entry = self.root / key
        if entry.exists() or entry.is_symlink():
            return "existing-entry"
        package_directory = output / "stops"
        if package_directory.is_symlink() or not package_directory.is_dir():
            return "unsafe-package-directory"
        sources = []
        for directory in sorted(self.artifact_directories):
            folder = output / directory
            if folder.is_symlink():
                return "unsafe-package-directory"
            if folder.is_dir():
                sources.extend(sorted(folder.glob("*.json")))
        if not sources or not any(source.parent == package_directory for source in sources):
            return "empty-package-set"
        if any(source.is_symlink() or not source.is_file() for source in sources):
            return "unsafe-package-file"
        compressed_stops = gzip.compress(json.dumps(
            package_stops, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode(), mtime=0)
        needed_bytes = sum(source.stat().st_size for source in sources) + len(compressed_stops)
        if self._existing_bytes() + needed_bytes > self.max_cache_bytes:
            return "cache-budget-exceeded"
        temporary = Path(tempfile.mkdtemp(prefix=".stop-packages-", dir=self.root))
        try:
            files = {}
            for source in sources:
                if source.is_symlink() or not source.is_file():
                    raise ValueError("generated stop package is not a regular file")
                relative = source.relative_to(output).as_posix()
                target = temporary / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                os.chmod(source, 0o444)
                os.link(source, target)
                files[relative] = self._digest(target)
            if not files:
                raise ValueError("German stop package generation produced no cacheable files")
            package_stops_path = temporary / PACKAGE_STOPS
            with package_stops_path.open("xb") as stream:
                stream.write(compressed_stops)
                stream.flush()
                os.fsync(stream.fileno())
            receipt = {
                "schemaVersion": SCHEMA_VERSION,
                "key": key,
                "files": files,
                "manifest": manifest,
                "skippedStopCount": skipped_stop_count,
                "packageStopsSHA256": self._digest(package_stops_path),
            }
            receipt_path = temporary / RECEIPT
            with receipt_path.open("x", encoding="utf-8") as stream:
                json.dump(receipt, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, entry)
            descriptor = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            return "stored"
        except BaseException:
            shutil.rmtree(temporary)
            raise
