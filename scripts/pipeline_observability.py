#!/usr/bin/env python3
"""Structured progress events shared by long-running pipeline operations.

Created by Anton on 2026-12-11.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
from contextlib import AbstractContextManager
from typing import Any, Callable


HEARTBEAT_INTERVAL_SECONDS = 45.0


def safe_error_detail(error: Exception) -> str:
    detail = str(error).replace("\r", " ").replace("\n", " ")
    detail = re.sub(r"https?://[^\s,;'\"<>]+", "<url>", detail)
    detail = re.sub(
        r"(?i)\b(authorization|proxy-authorization)\b\s*[:=]\s*(?:bearer\s+)?[^,\s;&'\"]+",
        r"\1=<redacted>",
        detail,
    )
    detail = re.sub(
        r"(?i)\b(authorization|proxy-authorization|x-api-key|api[_-]?key|token|password|secret|signature|sig)\b\s*[:=]\s*['\"]?[^,\s;&'\"]+",
        r"\1=<redacted>",
        detail,
    )
    return detail[:240] or "<empty>"


def emit_event(
    event: str,
    *,
    operation: str,
    stage: str | None = None,
    release_id: str | None = None,
    provider_id: str | None = None,
    elapsed_seconds: float | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    """Write one compact JSON event and flush it for systemd journal readers."""
    payload: dict[str, Any] = {
        "event": event,
        "operation": operation,
    }
    resolved_release = release_id or os.environ.get("HALTEWECKER_PIPELINE_RELEASE_ID")
    resolved_stage = stage or os.environ.get("HALTEWECKER_PIPELINE_STAGE")
    resolved_provider = provider_id or os.environ.get("HALTEWECKER_PIPELINE_PROVIDER_ID")
    if resolved_release:
        payload["releaseID"] = resolved_release
    if resolved_stage:
        payload["stage"] = resolved_stage
    if resolved_provider:
        payload["providerID"] = resolved_provider
    if elapsed_seconds is not None:
        payload["elapsedSeconds"] = round(max(0.0, elapsed_seconds), 3)
    if details:
        payload.update(details)
    print("[Pipeline] " + json.dumps(payload, sort_keys=True, separators=(",", ":")),
          file=sys.stderr, flush=True)


class OperationMonitor(AbstractContextManager):
    """Emit START, HEARTBEAT, then PASS or FAIL for a synchronous operation."""

    def __init__(
        self,
        operation: str,
        *,
        stage: str | None = None,
        release_id: str | None = None,
        provider_id: str | None = None,
        interval_seconds: float = HEARTBEAT_INTERVAL_SECONDS,
    ) -> None:
        self.operation = operation
        self.stage = stage
        self.release_id = release_id
        self.provider_id = provider_id
        self.interval_seconds = max(0.1, interval_seconds)
        self.started_at = 0.0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> OperationMonitor:
        self.started_at = time.monotonic()
        emit_event("START", operation=self.operation, stage=self.stage,
                   release_id=self.release_id, provider_id=self.provider_id,
                   elapsed_seconds=0)
        self._thread = threading.Thread(target=self._heartbeat, name="pipeline-heartbeat", daemon=True)
        self._thread.start()
        return self

    def _heartbeat(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            emit_event("HEARTBEAT", operation=self.operation, stage=self.stage,
                       release_id=self.release_id, provider_id=self.provider_id,
                       elapsed_seconds=time.monotonic() - self.started_at,
                       details={"state": "running"})

    def __exit__(self, exception_type, exception, _traceback) -> bool:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        details = {"state": "completed"} if exception_type is None else {
            "state": "failed",
            "errorType": exception_type.__name__,
            "errorDetail": safe_error_detail(exception),
        }
        emit_event("PASS" if exception_type is None else "FAIL",
                   operation=self.operation, stage=self.stage,
                   release_id=self.release_id, provider_id=self.provider_id,
                   elapsed_seconds=time.monotonic() - self.started_at,
                   details=details)
        return False


class ProgressReporter:
    """Report byte progress only when a total is known and activity is observed."""

    def __init__(
        self,
        operation: str,
        *,
        stage: str | None = None,
        release_id: str | None = None,
        provider_id: str | None = None,
        artifact: str | None = None,
        interval_seconds: float = HEARTBEAT_INTERVAL_SECONDS,
    ) -> None:
        self.operation = operation
        self.stage = stage
        self.release_id = release_id
        self.provider_id = provider_id
        self.artifact = artifact
        self.interval_seconds = max(0.1, interval_seconds)
        self.started_at = time.monotonic()
        self.last_report = self.started_at

    def __call__(
        self,
        processed_bytes: int,
        total_bytes: int,
        processed_files: int,
        total_files: int,
    ) -> None:
        now = time.monotonic()
        complete = (processed_bytes >= total_bytes and total_files > 0
                    and processed_files >= total_files)
        if not complete and now - self.last_report < self.interval_seconds:
            return
        elapsed = max(now - self.started_at, 0.001)
        rate = processed_bytes / elapsed
        details: dict[str, Any] = {
            "processedBytes": processed_bytes,
            "totalBytes": total_bytes,
            "processedFiles": processed_files,
            "totalFiles": total_files,
            "bytesPerSecond": round(rate, 1),
        }
        if total_bytes > 0:
            details["percent"] = round(min(100.0, processed_bytes * 100 / total_bytes), 2)
        if rate > 0 and total_bytes > processed_bytes:
            details["etaSeconds"] = round((total_bytes - processed_bytes) / rate, 1)
        if self.artifact:
            details["artifact"] = self.artifact
        emit_event("PROGRESS", operation=self.operation, stage=self.stage,
                   release_id=self.release_id, provider_id=self.provider_id,
                   elapsed_seconds=elapsed, details=details)
        self.last_report = now


ProgressCallback = Callable[[int, int, int, int], None]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", choices=("START", "PROGRESS", "HEARTBEAT", "PASS", "FAIL"), required=True)
    parser.add_argument("--operation", required=True)
    parser.add_argument("--stage")
    parser.add_argument("--release-id")
    parser.add_argument("--provider-id")
    parser.add_argument("--elapsed-seconds", type=float)
    parser.add_argument("--details-json", default="{}")
    parser.add_argument("--heartbeat-interval", type=float)
    parser.add_argument("--free-path")
    arguments = parser.parse_args()
    try:
        details = json.loads(arguments.details_json)
    except json.JSONDecodeError as error:
        parser.error(f"invalid details JSON: {type(error).__name__}")
    if not isinstance(details, dict):
        parser.error("details JSON must be an object")

    started_at = time.monotonic()
    if arguments.heartbeat_interval is None:
        emit_event(
            arguments.event,
            operation=arguments.operation,
            stage=arguments.stage,
            release_id=arguments.release_id,
            provider_id=arguments.provider_id,
            elapsed_seconds=arguments.elapsed_seconds,
            details=details,
        )
        return

    interval = max(1.0, arguments.heartbeat_interval)
    while True:
        time.sleep(interval)
        heartbeat_details = dict(details)
        if arguments.free_path:
            filesystem = os.statvfs(arguments.free_path)
            heartbeat_details["freeBytes"] = filesystem.f_bavail * filesystem.f_frsize
        emit_event(
            "HEARTBEAT",
            operation=arguments.operation,
            stage=arguments.stage,
            release_id=arguments.release_id,
            provider_id=arguments.provider_id,
            elapsed_seconds=time.monotonic() - started_at,
            details=heartbeat_details,
        )


if __name__ == "__main__":
    main()
