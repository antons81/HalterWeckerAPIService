"""Write bounded failure reports independently of candidate cleanup.

Created by Anton on 2026-12-02.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

MAX_REPORTS = 32
MAX_REPORT_BYTES = 16 * 1024
RELEASE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
SHA256 = re.compile(r"[a-f0-9]{64}\Z")
CHECKPOINTS = ("build", "candidate-validation", "static-departures", "handoff-readiness", "commit")


def read_object(path):
    try:
        if path.is_file() and not path.is_symlink() and path.stat().st_size <= MAX_REPORT_BYTES:
            payload = json.loads(path.read_text())
            if isinstance(payload, dict):
                return payload
    except (OSError, ValueError):
        pass
    return {}


def atomic_json(path, payload):
    data = (json.dumps(payload, sort_keys=True, ensure_ascii=True) + "\n").encode()
    if len(data) > MAX_REPORT_BYTES:
        raise ValueError("GTFS failure report exceeds the size limit")
    fd, name = tempfile.mkstemp(prefix=".report-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        Path(name).unlink(missing_ok=True)


def record_source_failure(source_id, *, candidate_sha=None, cache_sha=None,
                          reason, fallback, coverage=None):
    target = os.environ.get("HALTEWECKER_GTFS_FAILURE_EVENT")
    if target:
        atomic_json(Path(target), {
            "providerID": source_id,
            "candidateSHA256": candidate_sha if isinstance(candidate_sha, str) and SHA256.fullmatch(candidate_sha) else None,
            "lastKnownGoodSHA256": cache_sha if isinstance(cache_sha, str) and SHA256.fullmatch(cache_sha) else None,
            "validation": "rejected",
            "reason": reason[:400],
            "fallback": fallback,
            "calendarCoverage": coverage,
        })


def write_report(destination, release, data_root, repository, stage, status, stage_times):
    if not RELEASE_ID.fullmatch(release.name):
        raise ValueError("invalid release ID for failure report")
    checkpoint = read_object(release / "release-state.json").get("completedStage")
    event = read_object(release / ".gtfs-failure-event.json")
    git = subprocess.run(["git", "-C", str(repository), "rev-parse", "HEAD"],
                         capture_output=True, text=True, check=False)
    sha = git.stdout.strip()
    payload = {
        "releaseID": release.name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "gitSHA": sha if re.fullmatch(r"[a-f0-9]{40,64}", sha) else None,
        "stage": stage,
        "exitStatus": int(status),
        "lastPersistedCheckpoint": checkpoint if checkpoint in CHECKPOINTS else None,
        "stageElapsedSeconds": {name: int(seconds)
                                for name, seconds in re.findall(r"([a-z0-9-]+)=(\d+)", stage_times)},
        "freeBytes": shutil.disk_usage(data_root).free,
        "lastGTFSRejection": event or None,
        "skippedSources": read_object(release / ".gtfs-unavailable.json"),
    }
    destination.mkdir(parents=True, exist_ok=True)
    with (destination / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        kind = "outage" if int(status) == 0 else "failure"
        atomic_json(destination / f"{release.name}.{kind}.json", payload)
        reports = sorted(
            (entry for entry in destination.glob("*.json")
             if entry.name.endswith((".failure.json", ".outage.json"))
             and RELEASE_ID.fullmatch(entry.name.rsplit(".", 2)[0])
             and stat.S_ISREG(entry.lstat().st_mode)),
            key=lambda entry: (entry.stat().st_mtime_ns, entry.name),
            reverse=True,
        )
        for path in reports[MAX_REPORTS:]:
            path.unlink()


def _git_sha(repository):
    sha = subprocess.check_output(["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip()
    if not re.fullmatch(r"[a-f0-9]{40,64}", sha):
        raise ValueError("invalid Git SHA for GTFS checkpoint")
    return sha


def _window_dates(repository, timestamp):
    registry = json.loads((repository / "config/external-gtfs-sources.json").read_text())
    zones = {"Europe/Berlin", "Europe/Vienna", "Europe/Zurich", "Europe/Amsterdam"}
    zones.update(str(source["timezone"]) for source in registry if source.get("timezone"))
    return {zone: datetime.fromtimestamp(timestamp, ZoneInfo(zone)).date().isoformat()
            for zone in sorted(zones)}


def write_preflight_checkpoint(release, repository, timestamp):
    atomic_json(release / "gtfs-early-validation.json", {
        "gitSHA": _git_sha(repository),
        "localBuildDates": _window_dates(repository, timestamp),
    })


def verify_preflight_checkpoint(release, repository):
    path = release / "gtfs-early-validation.json"
    if not path.exists() and not path.is_symlink():
        return
    receipt = read_object(path)
    if receipt.get("gitSHA") != _git_sha(repository):
        raise ValueError("GTFS preflight Git SHA mismatch")
    now = datetime.now(timezone.utc).timestamp()
    if receipt.get("localBuildDates") != _window_dates(repository, now):
        raise ValueError("GTFS preflight calendar window changed")


if __name__ == "__main__":
    if sys.argv[1] == "checkpoint":
        release, repository, timestamp = sys.argv[2:]
        write_preflight_checkpoint(Path(release), Path(repository), int(timestamp))
    else:
        output, release, data, repository, stage, status, times = sys.argv[1:]
        write_report(Path(output), Path(release), Path(data), Path(repository), stage, status, times)
