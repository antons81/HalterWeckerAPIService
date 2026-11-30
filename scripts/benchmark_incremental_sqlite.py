"""Measure update costs on disposable synthetic SQLite copies.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing, suppress
from pathlib import Path

MIB = 1024 ** 2
ROWS = {"small": 5_000, "large": 55_000, "other": 30_000}
PROFILES = (
    ("DELETE", "FULL", "FILE"),
    ("WAL", "FULL", "FILE"),
    ("MEMORY", "FULL", "FILE"),
    ("OFF", "FULL", "FILE"),
    ("OFF", "OFF", "FILE"),
    ("OFF", "FULL", "MEMORY"),
)


def readonly(path: Path, *, immutable: bool = False) -> sqlite3.Connection:
    suffix = "&immutable=1" if immutable else ""
    return sqlite3.connect(f"{path.as_uri()}?mode=ro{suffix}", uri=True)


def insert_rows(connection: sqlite3.Connection, provider: str, count: int, generation: int) -> None:
    payload = (f"{provider}:{generation}:" + "x" * 672)[:672]
    connection.executemany(
        "INSERT INTO stop_times VALUES (?, ?, ?, ?)",
        ((provider, f"stop-{number % 1200:05}", number, payload) for number in range(count)),
    )


def create_baseline(path: Path, rows: dict[str, int]) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.executescript("""
            PRAGMA page_size=4096;
            CREATE TABLE stop_times (
                provider TEXT NOT NULL, stop TEXT NOT NULL, trip INTEGER NOT NULL, data TEXT NOT NULL,
                PRIMARY KEY(provider, trip)
            );
            CREATE INDEX board ON stop_times(stop, provider, trip);
        """)
        for provider, count in rows.items():
            insert_rows(connection, provider, count, 0)


def database_state(connection: sqlite3.Connection) -> dict[str, int]:
    return {key: int(connection.execute(f"PRAGMA {key}").fetchone()[0]) for key in ("page_count", "freelist_count")}


def integrity(connection: sqlite3.Connection) -> str:
    return "; ".join(value for (value,) in connection.execute("PRAGMA integrity_check"))


def worker(root: Path, baseline: Path, profile: tuple[str, str, str], provider: str, crash: bool, rows: dict[str, int]) -> None:
    mode, sync, temp = profile
    with closing(readonly(baseline, immutable=True)) as source, closing(sqlite3.connect(root / "stage.sqlite")) as target:
        if mode == "OFF":
            assert target.execute("PRAGMA journal_mode=OFF").fetchone()[0].upper() == "OFF"
            target.execute(f"PRAGMA synchronous={sync}")
        started = time.monotonic()
        source.backup(target, pages=256)
        copy_seconds = time.monotonic() - started
        assert not os.path.samefile(baseline, root / "stage.sqlite")
        assert target.execute(f"PRAGMA journal_mode={mode}").fetchone()[0].upper() == mode
        target.execute(f"PRAGMA synchronous={sync}")
        target.execute(f"PRAGMA temp_store={temp}")
        target.execute("PRAGMA cache_size=-4096")
        if mode == "WAL":
            target.execute("PRAGMA wal_autocheckpoint=0")
        initial = database_state(target)
        cycles = []
        for generation, growth in enumerate((0, 0, 25, 25), 1):
            started = time.monotonic()
            count = rows[provider] * (100 + growth) // 100
            target.execute("BEGIN IMMEDIATE")
            target.execute("DELETE FROM stop_times WHERE provider=?", (provider,))
            deleted = database_state(target)
            if crash:
                print("mutated", flush=True)
                time.sleep(60)
                return
            insert_rows(target, provider, count, generation)
            target.execute("""CREATE TEMP TABLE terminals AS
                SELECT stop, max(data) AS terminal FROM stop_times WHERE provider=? GROUP BY stop
                ORDER BY terminal""", (provider,))
            target.execute("DROP TABLE terminals")
            target.commit()
            if mode == "WAL":
                assert target.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
            cycles.append({"seconds": time.monotonic() - started, "afterDelete": deleted, **database_state(target)})
        if mode == "WAL":
            target.execute("PRAGMA journal_mode=DELETE")
        check = integrity(target)
        assert check == "ok", check
        assert dict(target.execute("SELECT provider, count(*) FROM stop_times GROUP BY provider")) == (
            rows | {provider: count}
        )
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Reopen the candidate without sidecars and check that it is independently readable.
    with closing(readonly(root / "stage.sqlite", immutable=True)) as reopened:
        assert integrity(reopened) == "ok"
    print(json.dumps({"copySeconds": copy_seconds, "rssBytes": rss if sys.platform == "darwin" else rss * 1024,
                      "initial": initial, "cycles": cycles, "integrity": check}))


def run_case(root: Path, baseline: Path, profile: tuple[str, str, str], provider: str, *, scale: int, rows: dict[str, int], crash: bool = False) -> dict:
    root.mkdir()
    command = [sys.executable, "-B", __file__, "--worker", str(root), str(baseline), *profile, provider, "--scale", str(scale)]
    if crash:
        command.append("--crash")
    try:
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
            if crash:
                try:
                    assert process.stdout.readline().strip() == "mutated"
                finally:
                    process.kill()
                    process.wait()
                try:
                    with closing(sqlite3.connect(root / "stage.sqlite")) as connection:
                        check = integrity(connection)
                        matches = dict(connection.execute(
                            "SELECT provider, count(*) FROM stop_times GROUP BY provider"
                        )) == rows
                except sqlite3.DatabaseError:
                    check, matches = "corrupt", False
                return {"integrityAfterKill": check[:140], "originalCountsAfterKill": matches}
            peak = peak_sidecars = 0
            while process.poll() is None:
                blocks = {}
                for file in root.iterdir():
                    with suppress(FileNotFoundError):
                        blocks[file.name] = file.stat().st_blocks * 512
                peak = max(peak, sum(blocks.values()))
                peak_sidecars = max(peak_sidecars, sum(size for name, size in blocks.items() if name != "stage.sqlite"))
                time.sleep(0.005)
            output = process.stdout.read()
            if process.returncode:
                raise RuntimeError(f"benchmark worker failed for {profile}/{provider}: {output}")
            final = (root / "stage.sqlite").stat()
            return json.loads(output) | {
                "peakNamedAllocatedBytes": max(peak, final.st_blocks * 512),
                "peakNamedSidecarBytes": peak_sidecars,
                "finalFileBytes": final.st_size,
            }
    finally:
        for name in ("stage.sqlite", "stage.sqlite-journal", "stage.sqlite-wal", "stage.sqlite-shm"):
            (root / name).unlink(missing_ok=True)
        root.rmdir()


def file_sha(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(MIB), b""):
            checksum.update(block)
    return checksum.hexdigest()



def verify_immutable_reuse(root: Path) -> dict:
    old, new = root / "old-release", root / "new-release"
    old.mkdir()
    new.mkdir()
    old_shapes = old / "shapes.idx"
    old_packages = old / "stops.idx"
    old_shapes.write_bytes(b"immutable shape index" * 4096)
    old_packages.write_bytes(b"original package")
    for source in (old_shapes, old_packages):
        os.link(source, new / source.name)
    new_shapes, new_packages = new / old_shapes.name, new / old_packages.name
    assert os.path.samefile(old_shapes, new_shapes)
    shared_bytes = new_shapes.stat().st_blocks * 512
    original_shape_sha = file_sha(new_shapes)
    replacement = new / "replacement"
    replacement.write_bytes(b"new package")
    os.replace(replacement, new_packages)
    assert not os.path.samefile(old_packages, new_packages)
    assert old_packages.read_bytes() == b"original package"
    # Model removal of precisely the files in the expired fixture release.
    old_shapes.unlink()
    old_packages.unlink()
    old.rmdir()
    assert file_sha(new_shapes) == original_shape_sha
    assert new_shapes.stat().st_nlink == 1
    assert new_packages.read_bytes() == b"new package"
    return {"immutableSharedAllocatedBytes": shared_bytes, "survivesOldReleaseRemoval": True}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, default=Path.cwd())
    parser.add_argument("--scale", type=int, choices=range(1, 5), default=1)
    parser.add_argument("--worker", nargs=6, help=argparse.SUPPRESS)
    parser.add_argument("--crash", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    rows = {provider: count * args.scale for provider, count in ROWS.items()}
    if args.worker:
        root, baseline, mode, sync, temp, provider = args.worker
        worker(Path(root), Path(baseline), (mode, sync, temp), provider, args.crash, rows)
        return

    with tempfile.TemporaryDirectory(prefix=".sqlite-staging-bench-", dir=args.work_dir.resolve()) as workspace:
        root = Path(workspace)
        print(f"workspace={root} sqlite={sqlite3.sqlite_version}", flush=True)
        baseline = root / "baseline.sqlite"
        create_baseline(baseline, rows)
        baseline_size = baseline.stat().st_size
        print(f"baselineBytes={baseline_size}", flush=True)
        before = file_sha(baseline)
        for index, profile in enumerate(PROFILES):
            for provider in ("small", "large"):
                result = run_case(root / f"case-{index}-{provider}", baseline, profile, provider, scale=args.scale, rows=rows)
                print(json.dumps({"profile": profile, "provider": provider, **result}), flush=True)
            if index < 4:
                result = run_case(root / f"kill-{index}", baseline, profile, "large", scale=args.scale, rows=rows, crash=True)
                print(json.dumps({"profile": profile, "crash": result}), flush=True)
        print(json.dumps(verify_immutable_reuse(root)), flush=True)
        assert before == file_sha(baseline), "baseline changed"
        print("baselineSHA256Unchanged=true", flush=True)
    assert not root.exists()
    print("workspaceRemoved=true")


if __name__ == "__main__":
    main()
