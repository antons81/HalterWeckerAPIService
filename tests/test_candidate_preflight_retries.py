"""Fault injection for candidate consumer requests.

Created by Anton on 2026-12-10.
"""

import io
import json
from urllib.error import HTTPError, URLError
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from scripts import validate_shared_release_consumers as consumer


def response(payload):
    body = io.BytesIO(payload)
    body.status = 200
    return body


def test_search_retries_timeout_and_succeeds():
    attempts = []
    with patch.object(consumer, "urlopen", side_effect=[TimeoutError(), response(b'{"lines": []}')]) as request, \
         patch.object(consumer.time, "sleep") as pause:
        payload, result = consumer.probe_json("http://127.0.0.1/lines/search?city=berlin&line=100", attempts)
    assert payload == {"lines": []}
    assert [row["outcome"] for row in attempts] == ["timeout", "ok"]
    assert result["parameters"] == {"city": "berlin", "line": "100"}
    assert result["attempt"] == 2 and result["status"] == 200
    assert [call.kwargs["timeout"] for call in request.call_args_list] == [60, 60]
    pause.assert_called_once_with(5)


def test_search_stops_after_three_timeouts():
    attempts = []
    with patch.object(consumer, "urlopen", side_effect=TimeoutError) as request, \
         patch.object(consumer.time, "sleep") as pause:
        with pytest.raises(TimeoutError):
            consumer.probe_json("http://127.0.0.1/lines/search", attempts)
    assert request.call_count == len(attempts) == 3
    assert pause.call_count == 2
    assert all(row["status"] is None and row["outcome"] == "timeout" for row in attempts)


def test_http_error_is_not_retried():
    error = HTTPError("http://127.0.0.1/lines/search", 503, "unavailable", {}, io.BytesIO())
    attempts = []
    with patch.object(consumer, "urlopen", side_effect=error) as request:
        with pytest.raises(HTTPError):
            consumer.probe_json("http://127.0.0.1/lines/search", attempts)
    request.assert_called_once()
    assert attempts[0]["status"] == 503


def test_startup_retries_connection_refused_within_existing_wait():
    failure = URLError(ConnectionRefusedError(consumer.errno.ECONNREFUSED, "connection refused"))
    attempts = []
    with patch.object(consumer, "urlopen", side_effect=[failure, response(b"{}")]), \
         patch.object(consumer.time, "sleep") as pause:
        consumer.probe_json("http://127.0.0.1/cities", attempts, startup=True)
    pause.assert_called_once_with(1)
    assert [row["outcome"] for row in attempts] == ["econnrefused", "ok"]


@pytest.mark.parametrize("body,error", [
    (b'{"database": {"releaseID": "stale"}}', ValueError),
    (b'not-json', json.JSONDecodeError),
    (None, TimeoutError),
])
def test_preflight_saves_diagnostic_before_cleanup_and_keeps_active_release(tmp_path, body, error):
    candidate = tmp_path / "releases" / "candidate"
    active = candidate.with_name("active")
    candidate.mkdir(parents=True)
    active.mkdir()
    (candidate / "departures.sqlite").touch()
    (candidate / "release-metadata.json").write_text('{"releaseID": "candidate"}')
    pointer = tmp_path / "current-release"
    pointer.symlink_to(active)
    (tmp_path / "staging").mkdir()
    osm = tmp_path / "osm"
    geometry = osm / "current/de/geometry.sqlite"
    geometry.parent.mkdir(parents=True)
    geometry.touch()
    directory = tmp_path / "pipeline-diagnostics/consumer-preflight"
    actions = []

    def docker(command, **_kwargs):
        action = command[1]
        actions.append(action)
        if action == "logs":
            return Mock(stdout=b"TimeoutError: private value\n", stderr=b"", returncode=0)
        if action == "stop":
            assert len(list(directory.glob("*.json"))) == 1
        return Mock(returncode=0)

    binding = {"Image": "sha256:image", "NetworkSettings": {"Ports": {
        "8080/tcp": [{"HostPort": "8080"}],
        "8091/tcp": [{"HostPort": "8091"}],
    }}}
    replies = [response(body)] if body else [
        response(b'{"database": {"releaseID": "candidate"}}'),
        response(b"[1]"), response(b"[1]"), response(b"{}"),
        TimeoutError(), TimeoutError(), TimeoutError(),
    ]
    with patch.object(consumer, "validate_city_coverage", return_value={"cities": []}), \
         patch.object(consumer, "candidate_control_cities", return_value=[]), \
         patch.object(consumer, "image_runtime_contract", return_value={}), \
         patch.object(consumer, "docker_json", return_value=[binding | {"State": {"Status": "running"}}]), \
         patch.object(consumer, "Path", side_effect=lambda path: osm if path == "/srv/routerecall/data/osm" else Path(path)), \
         patch.object(consumer, "parse_probe_result", return_value={}), \
         patch.object(consumer, "route_consumer_configuration", return_value=({}, [])), \
         patch.object(consumer.subprocess, "check_output", return_value=""), \
         patch.object(consumer.subprocess, "run", side_effect=docker), \
         patch.object(consumer.time, "sleep"), \
         patch.object(consumer, "urlopen", side_effect=replies) as request:
        with pytest.raises(error):
            consumer.preflight(candidate, (), (), "static", "route")
    assert request.call_count == len(replies)
    assert pointer.resolve() == active.resolve()
    expected = ["run", "logs", "stop", "rm"] if body else [
        "run", "run", "logs", "logs", "stop", "rm", "stop", "rm",
    ]
    assert actions == expected
    report = next(directory.glob("*.json")).read_text()
    assert "private value" not in report
    assert json.loads(report)["containers"][0]["logEvents"] == ["timeout"]
    assert not list((tmp_path / "staging").iterdir())
