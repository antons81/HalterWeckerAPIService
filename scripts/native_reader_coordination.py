"""Verify live consumers before allowing an in-place transit update."""

from __future__ import annotations

import ast
import json
import os
import subprocess
from pathlib import Path


class ReaderCoordinationError(RuntimeError):
    """The running reader topology cannot be proven safe."""


_PROBE = r'''
import ast, fcntl, os, sys
root, device, inode, kind = sys.argv[1:]
assert os.environ.get("HALTEWECKER_NATIVE_UPDATE_DATA_ROOT") == root
lock = os.path.join(root, ".native-incremental-update.lock")
fd = os.open(lock, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
try:
    st = os.fstat(fd)
    assert (st.st_dev, st.st_ino) == (int(device), int(inode)) and st.st_nlink == 1
    fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
finally:
    os.close(fd)
required_states = {"PUBLISHING", "RESEALING", "ROLLING_BACK", "RECOVERY_REQUIRED"}
if kind == "static":
    from native_incremental_transaction import BLOCKING_READER_STATES
    assert required_states <= BLOCKING_READER_STATES
    path, required = "/app/static_departures_api.py", {"do_GET": "_database_reader_lease", "do_POST": "_database_reader_lease", "_database_reader_lease": "reader_lease"}
else:
    sys.path.insert(0, "/app/services")
    from routerecall_reader_lock import BLOCKING_STATES
    assert required_states <= BLOCKING_STATES
    assert os.environ.get("ROUTERECALL_PROVIDER_RUNTIME", "0") == "0"
    path, required = "/app/services/routerecall_api.py", {"do_GET": "_native_reader", "_native_reader": "reader_lease"}
tree = ast.parse(open(path, encoding="utf-8").read())
functions = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))]
for name, call in required.items():
    assert any(node.name == name and any(isinstance(c, ast.Call) and
        (getattr(c.func, "id", None) == call or getattr(c.func, "attr", None) == call)
        for c in ast.walk(node)) for node in functions)
'''


def _command(*args: str) -> str:
    try:
        return subprocess.check_output(args, text=True, stderr=subprocess.PIPE, timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise ReaderCoordinationError("reader coordination probe failed") from error


def verify_native_readers(root: Path) -> None:
    """Fail closed if a live container can read the database without the shared lease."""
    root = root.resolve(strict=True)
    lock = root / ".native-incremental-update.lock"
    if lock.is_symlink() or not lock.is_file():
        raise ReaderCoordinationError("shared reader lock is missing")
    identity = lock.stat()
    database = (root / "current-release/departures.sqlite").resolve(strict=True)
    ids = _command("docker", "ps", "-q").split()
    if not ids:
        raise ReaderCoordinationError("no running containers found")
    try:
        containers = json.loads(_command("docker", "inspect", *ids))
    except (ValueError, TypeError) as error:
        raise ReaderCoordinationError("container inventory is invalid") from error
    static_name = os.environ.get("HALTEWECKER_STATIC_CONTAINER_NAME", "static-departures-api")
    route_name = os.environ.get("HALTEWECKER_ROUTERECALL_CONTAINER_NAME", "routerecall-api")
    if (root.is_relative_to(Path("/srv/haltewecker")) or root.is_relative_to(Path("/data"))) and (
            static_name != "static-departures-api" or route_name != "routerecall-api"):
        raise ReaderCoordinationError("consumer name overrides are forbidden for production")
    found = set()
    for container in containers:
        name = container["Name"].lstrip("/")
        mounts = []
        for mount in container.get("Mounts", []):
            if not mount.get("Source"):
                continue
            try:
                source = Path(mount["Source"]).resolve()
            except (OSError, RuntimeError) as error:
                raise ReaderCoordinationError(f"{name}: unresolved mount") from error
            if source == database or source in database.parents or source == lock or source in lock.parents:
                mounts.append((mount, source))
        if not mounts:
            continue
        image = container.get("Config", {}).get("Image", "")
        infrastructure = (name == "data-api" and image.startswith("nginx:")) or (
            name == "netdata" and image.startswith("netdata/netdata:")
        )
        if infrastructure:
            if any(mount.get("RW") for mount, _source in mounts):
                raise ReaderCoordinationError(f"{name}: writable infrastructure mount")
            continue
        kind = "static" if name == static_name else "route" if (
            name == route_name or name.startswith("routerecall-geometry-")) else None
        if kind is None or len(mounts) != 1 or mounts[0][1] != root:
            raise ReaderCoordinationError(f"{name}: unverified database mount")
        destination = mounts[0][0]["Destination"]
        _command("docker", "exec", name, "python3", "-B", "-c", _PROBE,
                 destination, str(identity.st_dev), str(identity.st_ino), kind)
        found.add(name)
    if not {static_name, route_name} <= found:
        raise ReaderCoordinationError("required API readers are missing")
    updater = Path("/srv/routerecall/gtfs-updater/scripts/update_routerecall_gtfs_geometry.py")
    try:
        source = updater.read_text(encoding="utf-8")
    except OSError as error:
        raise ReaderCoordinationError("geometry updater coordination is unverified") from error
    if "with reader_lease(" not in source or "with pipeline_operation_lease(" not in source:
        raise ReaderCoordinationError("geometry updater lacks the shared lease")
    try:
        tree = ast.parse(updater.parent.parent.joinpath("services/routerecall_reader_lock.py").read_text())
        states = next(
            ast.literal_eval(node.value.args[0])
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "BLOCKING_STATES"
                    for target in node.targets)
            and isinstance(node.value, ast.Call) and node.value.args
        )
        if not {"PUBLISHING", "RESEALING", "ROLLING_BACK", "RECOVERY_REQUIRED"} <= states:
            raise ValueError("incomplete reader states")
    except (OSError, ValueError, SyntaxError, StopIteration, TypeError) as error:
        raise ReaderCoordinationError("geometry updater recovery gate is unverified") from error
