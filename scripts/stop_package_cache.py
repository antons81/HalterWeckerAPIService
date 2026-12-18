from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import shutil
import stat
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

    @staticmethod
    def _cache_stat(path: Path) -> dict[str, int]:
        value = path.stat(follow_symlinks=False)
        if not stat.S_ISREG(value.st_mode):
            raise ValueError("cached package must be a regular file")
        return {
            "device": value.st_dev,
            "inode": value.st_ino,
            "size": value.st_size,
            "mode": stat.S_IMODE(value.st_mode),
            "mtimeNs": value.st_mtime_ns,
        }

    @classmethod
    def _matches_cache_stat(cls, path: Path, expected: object) -> bool:
        if not isinstance(expected, dict):
            return False
        try:
            return cls._cache_stat(path) == expected
        except (OSError, ValueError):
            return False

    @staticmethod
    def _write_receipt(path: Path, receipt: dict) -> None:
        descriptor, name = tempfile.mkstemp(prefix=".cache-receipt-", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                descriptor = -1
                json.dump(receipt, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            temporary.unlink(missing_ok=True)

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
            file_stats = receipt.get("fileStats")
            stats_valid = isinstance(file_stats, dict) and self._matches_cache_stat(
                package_stops_path, file_stats.get(PACKAGE_STOPS),
            )
            if not stats_valid:
                if self._digest(package_stops_path) != receipt["packageStopsSHA256"]:
                    return None, "package-stops-checksum"
                file_stats = dict(file_stats) if isinstance(file_stats, dict) else {}
                file_stats[PACKAGE_STOPS] = self._cache_stat(package_stops_path)
                receipt["fileStats"] = file_stats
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
                if source.is_symlink() or not source.is_file():
                    raise ValueError("cached package is missing or unsafe")
                expected_stat = file_stats.get(relative) if isinstance(file_stats, dict) else None
                if not self._matches_cache_stat(source, expected_stat):
                    if self._digest(source) != expected:
                        raise ValueError("cached package checksum mismatch")
                    file_stats = dict(file_stats) if isinstance(file_stats, dict) else {}
                    file_stats[relative] = self._cache_stat(source)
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
                    if not self._matches_cache_stat(target, file_stats.get(relative)):
                        raise ValueError("linked package differs from the immutable cache entry")
            if receipt.get("fileStats") != file_stats:
                receipt["fileStats"] = file_stats
                self._write_receipt(receipt_path, receipt)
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
            file_stats = {}
            for source in sources:
                if source.is_symlink() or not source.is_file():
                    raise ValueError("generated stop package is not a regular file")
                relative = source.relative_to(output).as_posix()
                target = temporary / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                os.chmod(source, 0o444)
                os.link(source, target)
                files[relative] = self._digest(target)
                file_stats[relative] = self._cache_stat(target)
            if not files:
                raise ValueError("German stop package generation produced no cacheable files")
            package_stops_path = temporary / PACKAGE_STOPS
            with package_stops_path.open("xb") as stream:
                stream.write(compressed_stops)
                stream.flush()
                os.fsync(stream.fileno())
            file_stats[PACKAGE_STOPS] = self._cache_stat(package_stops_path)
            receipt = {
                "schemaVersion": SCHEMA_VERSION,
                "key": key,
                "files": files,
                "fileStats": file_stats,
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

    def route_catalog_key(
        self,
        source_sha256: str,
        included_stop_ids,
        generator_version: int,
    ) -> str:
        if len(source_sha256) != 64:
            raise ValueError("route catalog requires the verified source SHA-256")
        int(source_sha256, 16)
        digest = hashlib.sha256()
        digest.update(b"haltewecker-german-route-catalog-v1\0")
        digest.update(source_sha256.encode("ascii"))
        digest.update(b"\0")
        digest.update(str(generator_version).encode("ascii"))
        for stop_id in sorted({str(value) for value in included_stop_ids}):
            digest.update(b"\n")
            digest.update(stop_id.encode("utf-8"))
        return digest.hexdigest()

    def load_route_catalog(
        self,
        source_sha256: str,
        included_stop_ids,
        generator_version: int,
    ):
        try:
            key = self.route_catalog_key(source_sha256, included_stop_ids, generator_version)
            path = self.root / "route-catalog" / f"{key}.json.gz"
            if path.is_symlink() or not path.is_file():
                return None, "not-found"
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                payload = json.load(stream)
            if (
                not isinstance(payload, dict)
                or payload.get("schemaVersion") != 1
                or payload.get("key") != key
                or payload.get("sourceSHA256") != source_sha256
                or payload.get("generatorVersion") != generator_version
                or not isinstance(payload.get("linesByStopID"), dict)
            ):
                return None, "receipt-mismatch"
            lines = payload["linesByStopID"]
            for stop_id, routes in lines.items():
                if (
                    not isinstance(stop_id, str)
                    or not isinstance(routes, dict)
                    or any(not isinstance(route_id, str) or not isinstance(line, dict)
                           for route_id, line in routes.items())
                ):
                    return None, "catalog-invalid"
            return lines, "hit"
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            return None, "invalid"

    def store_route_catalog(
        self,
        source_sha256: str,
        included_stop_ids,
        generator_version: int,
        lines_by_stop_id,
    ) -> str:
        try:
            key = self.route_catalog_key(source_sha256, included_stop_ids, generator_version)
            directory = self.root / "route-catalog"
            directory.mkdir(parents=True, exist_ok=True)
            if directory.is_symlink():
                return "unsafe-cache-root"
            target = directory / f"{key}.json.gz"
            if target.exists() or target.is_symlink():
                return "existing-entry"
            descriptor, name = tempfile.mkstemp(prefix=f".{key}.", suffix=".tmp", dir=directory)
            temporary = Path(name)
            try:
                with os.fdopen(descriptor, "wb") as raw:
                    descriptor = -1
                    with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed:
                        with io.TextIOWrapper(compressed, encoding="utf-8") as stream:
                            json.dump({
                                "schemaVersion": 1,
                                "key": key,
                                "sourceSHA256": source_sha256,
                                "generatorVersion": generator_version,
                                "linesByStopID": lines_by_stop_id,
                            }, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                    raw.flush()
                    os.fsync(raw.fileno())
                if self._existing_bytes() > self.max_cache_bytes:
                    return "cache-budget-exceeded"
                os.chmod(temporary, 0o444)
                os.replace(temporary, target)
                directory_descriptor = os.open(directory, os.O_RDONLY)
                try:
                    os.fsync(directory_descriptor)
                finally:
                    os.close(directory_descriptor)
                return "stored"
            finally:
                if descriptor >= 0:
                    os.close(descriptor)
                temporary.unlink(missing_ok=True)
        except (OSError, ValueError, TypeError):
            return "cache-write-failed"
