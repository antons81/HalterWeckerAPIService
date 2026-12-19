import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import json

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import build_fingerprint
import build_stop_packages as stop_package_builder
from kyiv_open_data import KyivOpenDataError


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
PIPELINE = REPOSITORY_ROOT / "scripts" / "run_stop_data_pipeline.sh"
NIGHTLY_WRAPPER = REPOSITORY_ROOT / "scripts" / "update_stop_data_wrapper.sh"
NIGHTLY_SERVICE = REPOSITORY_ROOT / "deploy" / "systemd" / "haltewecker-stop-data.service"
NIGHTLY_TIMER = REPOSITORY_ROOT / "deploy" / "systemd" / "haltewecker-stop-data.timer"
INCREMENTAL_PROVIDERS = (
    "ttc-surface,ttc-subway,norway,sweden,poland-warsaw,poland-wkd,"
    "511-bay-area,australia-translink-seq,australia-transport-nsw,cta-chicago,"
    "mbta-boston,stm-montreal"
)
TRANSFORMED_CACHE_PROVIDERS = (
    INCREMENTAL_PROVIDERS
    + ",finland-hsl,king-county-metro,mta-ny-nyct-bus,translink,wmata-bus"
)
BUILD_PROVIDERS = INCREMENTAL_PROVIDERS + ",germany"


class ActivationReadinessPurposeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="haltewecker-readiness-roles-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.previous = self.root / "old"
        self.candidate = self.root / "candidate"
        for root in (self.previous, self.candidate):
            (root / "stop-data").mkdir(parents=True)
        (self.previous / "release.json").write_text(json.dumps({"releaseID": "old-release"}))
        (self.root / "current-release").symlink_to(self.previous, target_is_directory=True)

    @staticmethod
    def function(name):
        text = PIPELINE.read_text()
        start = text.index(name + "() {")
        return text[start:text.index("\n}\n", start) + 3]

    def run_gate(self, caller, expected_purpose):
        environment = dict(os.environ)
        environment.update({"TEST_REPO": str(REPOSITORY_ROOT), "TEST_DATA_ROOT": str(self.root),
                            "TEST_PYTHON": sys.executable, "TEST_EXPECTED_PURPOSE": expected_purpose})
        setup = r'''
set -eu
REPO="$TEST_REPO"
DATA_ROOT="$TEST_DATA_ROOT"
CURRENT_RELEASE="$DATA_ROOT/current-release"
CURRENT="$CURRENT_RELEASE/stop-data"
RELEASE_DIR="$DATA_ROOT/candidate"
RELEASE_ID=candidate-release
DEPARTURES_CURRENT="$DATA_ROOT/departures-current"
VALIDATED_STATIC_IMAGE=sha256:static
VALIDATED_ROUTE_IMAGE=sha256:route
ROUTERECALL_ACTIVATION_IMAGE=sha256:route
ROUTERECALL_ACTIVATION_CONTAINER_ID=old-route
ROUTERECALL_ORIGINAL_SHARED_DATABASE=1
ROUTERECALL_ACTIVATION_RELOAD=0
PREVIOUS_STATIC_RUNTIME_MODE=legacy
PREVIOUS_DEPARTURES_POINTER_PRESENT=0
PREVIOUS_ROLLBACK_POINTER_PRESENT=0
HALTEWECKER_ACTIVATION_DRY_RUN=0
python3() {
  if [[ "$1" == "$REPO/scripts/active_release_readiness.py" ]]; then
    if [[ "$2" == haltewecker ]]; then
      printf 'probe: %s\n' "$*"
      [[ " $* " == *" --purpose $TEST_EXPECTED_PURPOSE "* ]] || return 77
    elif [[ "$2" == stop-data-root ]]; then
      printf '%s/stop-data\n' "$CURRENT_RELEASE"
    elif [[ "$2" != restore-route ]]; then
      return 78
    fi
  else
    "$TEST_PYTHON" "$@"
  fi
}
docker() {
  case "$*" in
    *Config.Env*) echo HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE=legacy ;;
    *.Image*) echo sha256:static ;;
    *) return 1 ;;
  esac
}
capture_route_recall_state() { return 0; }
route_recall_activation() { return 0; }
activation_disk_preflight() { return 0; }
replace_link() { ln -sfn "$2" "$1"; }
'''
        script = setup + self.function("haltewecker_activation_readiness") + "\n"
        if caller == "capture_full_sqlite_activation_state":
            script += self.function(caller) + "\n" + caller
        elif caller == "rollback_incremental_consumers":
            script += self.function(caller) + '\nrollback_incremental_consumers "$DATA_ROOT/old" old-release'
        else:
            script += caller
        return subprocess.run(["bash", "-c", script], env=environment, text=True, capture_output=True)

    def test_pre_activation_checks_old_release_as_baseline_before_pointer_change(self):
        result = self.run_gate("capture_full_sqlite_activation_state", "baseline")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--release-id old-release", result.stdout)
        self.assertIn("--purpose baseline", result.stdout)
        self.assertEqual((self.root / "current-release").resolve(), self.previous.resolve())

    def test_rollback_checks_restored_release_with_rollback_purpose(self):
        (self.root / "current-release").unlink()
        (self.root / "current-release").symlink_to(self.candidate, target_is_directory=True)
        result = self.run_gate("rollback_incremental_consumers", "rollback")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--release-id old-release", result.stdout)
        self.assertIn("--purpose rollback", result.stdout)
        self.assertEqual((self.root / "current-release").resolve(), self.previous.resolve())

    def test_readiness_wrapper_defaults_to_strict_candidate_role(self):
        result = self.run_gate('haltewecker_activation_readiness candidate-release legacy', "candidate")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--purpose candidate", result.stdout)

    def test_full_and_incremental_candidate_checks_remain_explicitly_strict(self):
        text = PIPELINE.read_text()
        self.assertEqual(text.count('haltewecker_activation_readiness "$RELEASE_ID" "legacy" "candidate"'), 2)
        self.assertIn('haltewecker_activation_readiness "$old_release" "$PREVIOUS_STATIC_RUNTIME_MODE" "baseline"', text)


class StopDataPipelineTests(unittest.TestCase):
    def test_incremental_orchestrator_uses_package_entrypoint(self):
        source = PIPELINE.read_text(encoding="utf-8")
        self.assertIn("python3 -B -m scripts.incremental_pipeline_orchestrator", source)
        self.assertNotIn(
            'python3 -B "$REPO/scripts/incremental_pipeline_orchestrator.py"',
            source,
        )
        early_args = source.split("early_args=(", 1)[1].split("\n  )", 1)[0]
        self.assertNotIn("HALTEWECKER_STATIC_WINDOW_DAYS", early_args)

        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        completed = subprocess.run(
            [sys.executable, "-B", "-m", "scripts.incremental_pipeline_orchestrator", "--help"],
            cwd=REPOSITORY_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn("--release-id", completed.stdout)

    def test_incremental_preflight_fallback_stops_without_starting_full_build(self):
        source = PIPELINE.read_text(encoding="utf-8")
        start = source.index("    FULL_FALLBACK)", source.index('case "$early_status" in'))
        end = source.index("    NOOP)", start)
        branch = source[start:end]
        self.assertIn("fullBuild=NOT_RUN", branch)
        self.assertIn("exit 75", branch)
        self.assertNotIn("INCREMENTAL_PRODUCTION=0", branch)
        self.assertNotIn("proof_disk_preflight", branch)

    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.data_root = self.root / "data"
        self.data_root.mkdir()
        (self.root / "tmp").mkdir()
        (self.data_root / "current").mkdir()
        (self.data_root / "current" / "release-marker").write_text("old", encoding="utf-8")
        self.environment_file = self.root / "stop-data.env"
        self.environment_file.write_text("", encoding="utf-8")
        self.route_compose_file = self.root / "routerecall-api.compose.yml"
        self.route_compose_file.write_text(
            "services:\n  routerecall-api:\n    image: ${ROUTERECALL_IMAGE_REF:-routerecall-api:local}\n"
            "    environment:\n      ROUTERECALL_DATABASE: ${ROUTERECALL_DATABASE:-/data/haltewecker/current-release/departures.sqlite}\n"
            "      ROUTERECALL_PROVIDER_RUNTIME: ${ROUTERECALL_PROVIDER_RUNTIME:-1}\n",
            encoding="utf-8",
        )
        self.bin_directory = self.root / "bin"
        self.bin_directory.mkdir()
        self.systemctl_log = self.root / "systemctl.log"
        self.write_mock("sudo", """#!/usr/bin/env bash
if [ "${1:-}" = "-n" ]; then
  shift
fi
exec \"$@\"
""")
        self.write_mock("flock", """#!/usr/bin/env bash
[ "${FLOCK_FAIL:-0}" != "1" ] || exit 1
exit 0
""")
        self.write_mock("docker", """#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "inspect" ]; then
  if [[ "$*" == *routerecall-api* ]]; then
    printf '%s\\n' 'sha256:test-route-image'
  else
    printf '%s\\n' 'sha256:test-static-image'
  fi
  exit 0
fi
echo "unexpected docker invocation: $*" >&2
exit 64
""")
        self.write_mock("df", """#!/usr/bin/env bash
if [ -n "${DF_FREE_KB:-}" ]; then
  printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on'
  printf 'mock 1 %s %s 0%% %s\n' "$((DF_FREE_KB + 1))" "$DF_FREE_KB" "$PWD"
else
  exec /bin/df "$@"
fi
""")
        self.write_mock("ln", """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$LINK_CALLS_LOG"
exec /bin/ln "$@"
""")
        self.write_mock("python3", """#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" == "-B" && "${2:-}" == */gtfs_failure_report.py ]]; then
  exec "$REAL_PYTHON" "$@"
fi

if [ "${1:-}" = "-m" ] && [ "${2:-}" = "scripts.run_incremental_provider_pipeline" ]; then
  printf 'module=%s cwd=%s pythonpath=%s\n' "$2" "$PWD" "${PYTHONPATH:-}" >> "$INCREMENTAL_MODULE_CALLS_LOG"
  shift 2
  set -- "$REPO/scripts/run_incremental_provider_pipeline.py" "$@"
fi

case \"${1:-}\" in
  -c)
    exec \"$REAL_PYTHON\" \"$@\"
    ;;
  *estimate_provider_disk.py)
    printf '%s\\n' "${FORECAST_KB:-0}"
    ;;
  *estimate_full_sqlite_disk.py)
    printf '{"candidateStopDataKiB":0}\\n'
    ;;
  *validate_shared_release_consumers.py)
    printf '%s\\n' "$*" >> "$CONSUMER_PREFLIGHT_CALLS_LOG"
    [ "${CONSUMER_PREFLIGHT_FAIL:-0}" != "1" ] || exit 1
    printf '{"status":"PASS","candidate":{"staticImage":"sha256:test-static-image","routeImage":"sha256:test-route-image"}}\\n'
    exit 0
    ;;
  *deduplicate_stop_data.py)
    exec \"$REAL_PYTHON\" \"$@\"
    ;;
  *disk_budget.py)
    while [[ \"$1\" != -- ]]; do shift; done
    shift
    exec \"$@\"
    ;;
  *release_state.py)
    stage=\"\"
    previous=\"\"
    for argument in \"$@\"; do
      if [ \"$previous\" = \"--completed-stage\" ]; then
        stage=\"$argument\"
        break
      fi
      previous=\"$argument\"
    done
    if [ \"${2:-}\" = \"write-state\" ]; then
      printf '%s\\n' \"$*\" >> \"$STATE_WRITE_CALLS_LOG\"
    fi
    if [ \"${CRASH_BEFORE_COMMIT:-0}\" = \"1\" ] && [ \"$stage\" = \"commit\" ]; then
      exit 99
    fi
    \"$REAL_PYTHON\" \"$@\"
    if [ \"${CRASH_AFTER_STATE:-}\" = \"1\" ] && [ \"$stage\" = \"${CRASH_AFTER_STAGE:-}\" ]; then
      exit 99
    fi
    exit 0
    ;;
  *run_incremental_provider_pipeline.py)
    printf '%s\n' "$*" >> "$INCREMENTAL_CALLS_LOG"
    if [ -n "${INCREMENTAL_ENV_CALLS_LOG:-}" ]; then
      {
        printf 'HALTEWECKER_EXTERNAL_BUILD_CACHE=%s\n' "${HALTEWECKER_EXTERNAL_BUILD_CACHE:-}"
        printf 'HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT=%s\n' "${HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT:-}"
        printf 'HALTEWECKER_PROVIDER_ARTIFACT_ROOT=%s\n' "${HALTEWECKER_PROVIDER_ARTIFACT_ROOT:-}"
        printf 'HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT=%s\n' "${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-}"
        printf 'HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT=%s\n' "${HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT:-}"
      } >> "$INCREMENTAL_ENV_CALLS_LOG"
    fi
    release_root=""
    release_id=""
    stop_data=""
    result_json=""
    previous=""
    for argument in "$@"; do
      if [ "$previous" = "--releases-root" ]; then
        release_root="$argument"
      elif [ "$previous" = "--release-id" ]; then
        release_id="$argument"
      elif [ "$previous" = "--stop-data" ]; then
        stop_data="$argument"
      elif [ "$previous" = "--result-json" ]; then
        result_json="$argument"
      fi
      previous="$argument"
    done
    if [ -n "$result_json" ] || [ "${REUSE_STOP_DATA:-0}" = "1" ] || [ "${INCREMENTAL_FAIL:-0}" = "1" ] || [ "${INCREMENTAL_PUBLISHED:-0}" = "1" ]; then
      mkdir -p "$release_root/$release_id"
    fi
    if [ -n "$result_json" ]; then
      printf '{"releaseID":"%s","releaseDirectory":"%s","stopData":{"releaseID":"%s","path":"%s","buildFingerprint":"test-build-fingerprint"},"providers":{}}\n' \
        "$release_id" "$release_root/$release_id" "$release_id" "$stop_data" > "$result_json"
      if [ "${INCREMENTAL_FAIL:-0}" != "1" ] && [ "${INCREMENTAL_READINESS_FAIL:-0}" != "1" ]; then
        provider_json='{"germany":{}}'
        if [ "${INCREMENTAL_CANDIDATE_INVALID:-0}" = "1" ]; then provider_json='{}'; fi
        if [ "${INCREMENTAL_CANDIDATE_WITHOUT_GERMANY:-0}" = "1" ]; then
          provider_json=$("$REAL_PYTHON" -c 'import json,sys; value=json.loads(sys.argv[1]); value.pop("germany",None); print(json.dumps(value))' "$provider_json")
        fi
        printf '{"releaseID":"%s","providers":%s}\n' "$release_id" "$provider_json" > "$release_root/$release_id/release.json"
      fi
    fi
    if [ -n "$result_json" ] || [ "${REUSE_STOP_DATA:-0}" = "1" ]; then
      ln -s "$stop_data" "$release_root/$release_id/stop-data"
    fi
    if [ "${INCREMENTAL_FAIL:-0}" = "1" ] || [ "${INCREMENTAL_READINESS_FAIL:-0}" = "1" ]; then
      if [ "${INCREMENTAL_PUBLISHED:-0}" = "1" ]; then
        printf '{"releaseID":"%s"}\n' "$release_id" > "$release_root/$release_id/release.json"
      fi
      exit 1
    fi
    exit 0
    ;;
  *prepare_gtfs_artifacts.py)
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$(dirname \"$output\")\"
    \"$REAL_PYTHON\" - \"$output\" <<'PY'
import hashlib
import json
import os
import sys
from pathlib import Path
output = Path(sys.argv[1])
root = output.parent
if os.environ.get("EARLY_GTFS_FAIL") == "1":
    sys.path.insert(0, os.environ["REPO"] + "/scripts")
    from gtfs_failure_report import record_source_failure
    assert os.environ["HALTEWECKER_GTFS_EARLY_VALIDATION"] == "1"
    record_source_failure("poland-pila", reason="no usable rows in stops.txt", fallback="unavailable")
    raise SystemExit(17)
def artifact(source_id):
    if source_id == "ireland":
        sys.path.insert(0, os.environ["REPO"] + "/scripts")
        from artifact_provenance import artifact_provenance
        path = root / "external-artifacts" / "ireland"
        path.mkdir(parents=True, exist_ok=True)
        (path / "stops.txt").write_text("stop_id,stop_name\\nA,Alpha\\n", encoding="utf-8")
        digest, size = artifact_provenance(path)
        return {"path": str(path), "sha256": digest, "size": size}
    path = root / f\"{source_id}.zip\"
    path.write_bytes(source_id.encode(\"utf-8\"))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {\"path\": str(path), \"sha256\": digest, \"size\": path.stat().st_size}
registry = json.loads(
    (Path(os.environ[\"REPO\"]) / \"config\" / \"external-gtfs-sources.json\").read_text(
        encoding=\"utf-8\"
    )
)
source_ids = [
    str(source[\"id\"])
    for source in registry
    if str(source.get(\"classification\", \"required\")) == \"required\"
    or source.get(\"importIntoStaticDepartures\") is True
]
sources = {\"germany\": artifact(\"germany\"), \"swiss\": artifact(\"swiss\")}
external = {
    source_id: artifact(source_id)
    for source_id in source_ids
    if source_id != os.environ.get("OMIT_EXTERNAL_SOURCE")
}
if os.environ.get("EARLY_GTFS_SKIP") == "1":
    external["poland-pila"] = {
        "status": "skipped-unavailable", "classification": "optional", "reason": "empty stops.txt",
    }
output.write_text(json.dumps({\"sources\": sources, \"external\": external, \"nlFailure\": None}), encoding=\"utf-8\")
PY
    exit 0
    ;;
  *build_fingerprint.py)
    printf 'test-build-fingerprint\\n'
    ;;
  *build_stop_packages.py)
    printf 'build\\n' >> \"$BUILD_CALLS_LOG\"
    if [ \"${BUILD_FAIL:-0}\" = \"1\" ]; then
      exit 1
    fi
    if [ -n \"${BUILD_ARGS_LOG:-}\" ]; then
      printf '%s\\n' \"$*\" > \"$BUILD_ARGS_LOG\"
    fi
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$output/swiss-static\"
    mkdir -p \"$output/stops\" \"$output/routes\" \"$output/departures\" \"$output/trips\" \"$output/transit\" \"$output/radar\"
    mkdir -p "$output/provenance"
    if [[ "${EARLY_GTFS_SKIP:-0}" == "1" ]]; then
      printf '%s\n' '{"sources":{},"skipped":{"poland-pila":{"status":"skipped-unavailable","classification":"optional","reason":"empty stops.txt"}}}' > "$output/provenance/input-artifacts.json"
    else
      printf '{"sources":{}}' > "$output/provenance/input-artifacts.json"
    fi
    \"$REAL_PYTHON\" - \"$output\" \"${BUILD_INVALID:-0}\" <<'PY'
import json
import sys
from pathlib import Path
output = Path(sys.argv[1])
invalid = sys.argv[2] == \"1\"
cities = [{\"id\": \"test-city\", \"name\": \"Test City\", \"url\": \"stops/test-city.json\"}]
if not invalid:
    cities.extend({\"id\": city_id, \"name\": city_id, \"url\": f\"stops/{city_id}.json\"} for city_id in (\"san-francisco\", \"oakland\", \"berkeley\", \"san-jose\"))
    cities.extend({\"id\": city_id, \"name\": city_id, \"url\": f\"stops/{city_id}.json\"} for city_id in (\"dublin\", \"cork\", \"galway\", \"limerick\", \"waterford\"))
(output / \"manifest.json\").write_text(json.dumps({\"version\": \"2026-07-30\", \"cities\": cities}), encoding=\"utf-8\")
for city in cities:
    package_path = output / city[\"url\"]
    package_path.parent.mkdir(parents=True, exist_ok=True)
    package_path.write_text(\"{}\", encoding=\"utf-8\")
for city_id in (\"dublin\", \"cork\", \"galway\", \"limerick\", \"waterford\"):
    for directory in (\"routes\", \"departures\"):
        package_path = output / directory / f\"{city_id}.json\"
        package_path.write_text(\"{}\", encoding=\"utf-8\")
if not invalid:
    (output / \"transit-radar-cities.json\").write_text(
        json.dumps({\"cities\": [{\"appCityID\": city_id} for city_id in (\"dublin\", \"cork\", \"galway\", \"limerick\", \"waterford\")]}),
        encoding=\"utf-8\",
    )
(output / \"swiss-static\" / \"manifest.json\").write_text(\"{}\", encoding=\"utf-8\")
PY
    printf 'new' > \"$output/release-marker\"
    exit 0
    ;;
  *prepare_gtfs_artifacts.py)
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$(dirname \"$output\")\"
    printf '{\"sources\":{\"germany\":{\"path\":\"/tmp/germany.zip\",\"sha256\":\"germany\",\"size\":10},\"swiss\":{\"path\":\"/tmp/swiss.zip\",\"sha256\":\"swiss\",\"size\":10}},\"external\":{},\"nlFailure\":null}' > \"$output\"
    ;;
  *prepare_custom_gtfs_artifacts.py)
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$(dirname \"$output\")\"
    \"$REAL_PYTHON\" - \"$output\" <<'PY'
import hashlib
import json
import sys
from pathlib import Path
output = Path(sys.argv[1])
root = output.parent
sources = {}
for source_id in (\"vbb\", \"rnv\"):
    path = root / f\"{source_id}.zip\"
    path.write_bytes(source_id.encode(\"utf-8\"))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    sources[source_id] = {\"sourceID\": source_id, \"path\": str(path), \"sha256\": digest, \"size\": path.stat().st_size}
output.write_text(json.dumps({\"sources\": sources}), encoding=\"utf-8\")
PY
    exit 0
    ;;
  *prepare_custom_gtfs_artifacts.py)
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$(dirname \"$output\")\"
    printf '{\"sources\":{\"vbb\":{\"sourceID\":\"vbb\",\"path\":\"/tmp/vbb.zip\",\"sha256\":\"vbb\",\"size\":10},\"rnv\":{\"sourceID\":\"rnv\",\"path\":\"/tmp/rnv.zip\",\"sha256\":\"rnv\",\"size\":10}}}' > \"$output\"
    ;;
  *build_stop_packages.py)
    printf 'build\\n' >> "$BUILD_CALLS_LOG"
    if [ \"${BUILD_FAIL:-0}\" = \"1\" ]; then
      exit 1
    fi
    if [ -n \"${BUILD_ARGS_LOG:-}\" ]; then
      printf '%s\\n' \"$*\" > \"$BUILD_ARGS_LOG\"
    fi
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$output/swiss-static\"
    if [ \"${BUILD_INVALID:-0}\" = \"1\" ]; then
      printf '{\"version\":\"2026-07-30\",\"cities\":[{\"id\":\"test-city\",\"name\":\"Test City\",\"url\":\"stops/test-city.json\"}]}' > \"$output/manifest.json\"
    else
      printf '{\"version\":\"2026-07-30\",\"cities\":[{\"id\":\"test-city\",\"name\":\"Test City\",\"url\":\"stops/test-city.json\"}]}' > \"$output/manifest.json\"
      : > \"$output/transit-radar-cities.json\"
    fi
    printf 'new' > \"$output/release-marker\"
    ;;
  *build_swiss_departure_index.py)
    output=\"\"
    while [ \"$#\" -gt 0 ]; do
      if [ \"$1\" = \"--output\" ]; then
        output=\"$2\"
        break
      fi
      shift
    done
    mkdir -p \"$output\"
    printf '{}' > \"$output/manifest.json\"
    ;;
  *validate_release_consistency.py)
    exit 0
    ;;
  -)
    exec "$REAL_PYTHON" "$@"
    ;;
  *)
    echo \"unexpected python3 invocation: $*\" >&2
    exit 64
    ;;
esac
""")

        self.write_mock("systemctl", """#!/usr/bin/env bash
set -euo pipefail

printf '%s\\n' \"$*\" >> \"$SYSTEMCTL_LOG\"

if [ \"${1:-}\" = \"start\" ] && [ \"${2:-}\" = \"--help\" ]; then
  if [ \"${SYSTEMCTL_SUPPORTS_WAIT:-1}\" = \"1\" ]; then
    printf '%s\\n' '  --wait'
  fi
  exit 0
fi

if [ \"${1:-}\" = \"start\" ]; then
  current_marker=\"$(cat \"$DATA_ROOT/current/release-marker\" 2>/dev/null || true)\"
  printf 'start-current=%s\\n' \"$current_marker\" >> \"$SYSTEMCTL_LOG\"
  [ \"$current_marker\" = \"new\" ] || exit 70
  [ \"${SYSTEMCTL_START_FAIL:-0}\" != \"1\" ] || exit 1
  exit 0
fi

if [ \"${1:-}\" = \"show\" ]; then
  printf 'Result=%s\\n' \"${SYSTEMCTL_RESULT:-success}\"
  printf 'ExecMainStatus=%s\\n' \"${SYSTEMCTL_EXEC_MAIN_STATUS:-0}\"
  exit 0
fi

echo \"unexpected systemctl invocation: $*\" >&2
exit 64
""")
        self.write_mock("static-departures-pipeline", """#!/usr/bin/env bash
set -euo pipefail

printf '%s\\n' "${READINESS_ONLY:-0}" >> "$STATIC_CALLS_LOG"
printf '%s\\n' "${HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS:-}" >> "$RUNTIME_PROVIDER_CALLS_LOG"
printf '%s|%s\\n' "${NEXT_DATABASE_PATH:-}" "${STATIC_FALLBACK_SHARD_PROVIDER_IDS:-}" >> "$STATIC_IMPORT_SETTINGS_LOG"
if [ "${READINESS_ONLY:-0}" = "1" ]; then
  [ "${READINESS_FAIL:-0}" != "1" ] || exit 1
  exit 0
fi
[ "${STATIC_IMPORT_FAIL:-0}" != "1" ] || exit 1
printf '%s\\n' "${STOP_DATA_PATH}" > "${STAGED_STOP_DATA_LOG}"
mkdir -p "$(dirname "$NEXT_DATABASE_PATH")"
"$REAL_PYTHON" - "$NEXT_DATABASE_PATH" "$RELEASE_ID" <<'PY'
import sqlite3
import sys
from pathlib import Path

database_path = Path(sys.argv[1])
release_id = sys.argv[2]
connection = sqlite3.connect(database_path)
connection.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
connection.executemany(
    "INSERT INTO metadata VALUES (?, ?)",
    [
        ("releaseID", release_id),
        ("stopDataReleaseID", release_id),
        ("stopDataManifestVersion", "2026-07-30"),
    ],
)
connection.commit()
connection.close()
PY
""")

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def test_service_keeps_only_cache_providers_and_shared_sqlite_runtime(self) -> None:
        service = NIGHTLY_SERVICE.read_text(encoding="utf-8")

        self.assertIn(
            f"Environment=HALTEWECKER_INCREMENTAL_PROVIDER_IDS={INCREMENTAL_PROVIDERS}",
            service,
        )
        self.assertIn("Environment=HALTEWECKER_RUNTIME_PROVIDER_IDS=", service)
        self.assertIn("Environment=HALTEWECKER_INCREMENTAL_MIN_FREE_GB=20", service)

    def test_stop_data_fingerprint_is_deterministic_and_exposes_components(self) -> None:
        first = build_fingerprint.compute(REPOSITORY_ROOT)
        second = build_fingerprint.compute(REPOSITORY_ROOT)
        manifest = build_fingerprint.component_manifest(REPOSITORY_ROOT)

        self.assertEqual(first, second)
        self.assertEqual(manifest["version"], 2)
        self.assertEqual(manifest["orchestrationVersion"], 1)
        self.assertTrue(manifest["components"])
        self.assertTrue(
            all("path" in item and "sha256" in item for item in manifest["components"])
        )

    def test_unrelated_validator_change_does_not_change_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "builder.py").write_text("builder-v1", encoding="utf-8")
            validator = root / "run_incremental_provider_pipeline.py"
            validator.write_text("validator-v1", encoding="utf-8")

            first = build_fingerprint.compute(root, ("builder.py",))
            validator.write_text("validator-v2", encoding="utf-8")
            second = build_fingerprint.compute(root, ("builder.py",))

            self.assertEqual(first, second)
            self.assertNotIn(
                "scripts/run_incremental_provider_pipeline.py",
                build_fingerprint.STOP_DATA_INPUTS,
            )

    def test_git_head_change_does_not_change_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "--quiet"], cwd=root, check=True)
            (root / "builder.py").write_text("builder-v1", encoding="utf-8")
            unrelated = root / "validator.py"
            unrelated.write_text("validator-v1", encoding="utf-8")
            subprocess.run(["git", "add", "builder.py", "validator.py"], cwd=root, check=True)
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "--quiet",
                    "-m",
                    "first",
                ],
                cwd=root,
                check=True,
            )
            first_revision = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=root, text=True
            ).strip()
            first = build_fingerprint.compute(root, ("builder.py",))

            unrelated.write_text("validator-v2", encoding="utf-8")
            subprocess.run(["git", "add", "validator.py"], cwd=root, check=True)
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "--quiet",
                    "-m",
                    "unrelated",
                ],
                cwd=root,
                check=True,
            )
            second_revision = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=root, text=True
            ).strip()
            second = build_fingerprint.compute(root, ("builder.py",))

            self.assertNotEqual(first_revision, second_revision)
            self.assertEqual(first, second)

    def test_relevant_builder_and_config_changes_change_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = root / "builder.py"
            config = root / "config.json"
            builder.write_text("builder-v1", encoding="utf-8")
            config.write_text("config-v1", encoding="utf-8")
            inputs = ("builder.py", "config.json")

            baseline = build_fingerprint.compute(root, inputs)
            builder.write_text("builder-v2", encoding="utf-8")
            builder_changed = build_fingerprint.compute(root, inputs)
            config.write_text("config-v2", encoding="utf-8")
            config_changed = build_fingerprint.compute(root, inputs)

            self.assertNotEqual(baseline, builder_changed)
            self.assertNotEqual(builder_changed, config_changed)

    def test_fingerprint_algorithm_version_changes_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "builder.py").write_text("builder", encoding="utf-8")

            version_one = build_fingerprint.compute(root, ("builder.py",), version=1)
            version_two = build_fingerprint.compute(root, ("builder.py",), version=2)

            self.assertNotEqual(version_one, version_two)

    def write_mock(self, name: str, content: str) -> None:
        path = self.bin_directory / name
        path.write_text(content, encoding="utf-8")
        path.chmod(0o755)

    def run_pipeline(self, *arguments: str, **extra_environment: str) -> subprocess.CompletedProcess[str]:
        use_default_production_mode = extra_environment.pop("USE_DEFAULT_PRODUCTION", "0") == "1"
        explicit_modes = {"--resume", "--incremental", "--legacy-full", "--stop-data-only", "--incremental-no-activate", "--no-activate"}
        if not use_default_production_mode and (not arguments or arguments[0] not in explicit_modes):
            arguments = ("--legacy-full", *arguments)
        environment = os.environ.copy()
        environment.update({
            "REPO": str(REPOSITORY_ROOT),
            "DATA_ROOT": str(self.data_root),
            "TMPDIR": str(self.root / "tmp"),
            "STOP_DATA_LOCK": str(self.root / "stop-data.lock"),
            "STATIC_DEPARTURES_LOCK": str(self.root / "static-departures.lock"),
            "STOP_DATA_ENV_FILE": str(self.environment_file),
            "ROUTERECALL_COMPOSE_FILE": str(self.route_compose_file),
            "SYSTEMCTL_LOG": str(self.systemctl_log),
            "BUILD_ARGS_LOG": str(self.root / "build-args.log"),
            "BUILD_CALLS_LOG": str(self.root / "build-calls.log"),
            "LINK_CALLS_LOG": str(self.root / "link-calls.log"),
            "STATE_WRITE_CALLS_LOG": str(self.root / "state-write-calls.log"),
            "INCREMENTAL_CALLS_LOG": str(self.root / "incremental-calls.log"),
            "INCREMENTAL_MODULE_CALLS_LOG": str(self.root / "incremental-module-calls.log"),
            "INCREMENTAL_ENV_CALLS_LOG": str(self.root / "incremental-env-calls.log"),
            "STATIC_CALLS_LOG": str(self.root / "static-calls.log"),
            "STATIC_IMPORT_SETTINGS_LOG": str(self.root / "static-import-settings.log"),
            "CONSUMER_PREFLIGHT_CALLS_LOG": str(self.root / "consumer-preflight-calls.log"),
            "RUNTIME_PROVIDER_CALLS_LOG": str(self.root / "runtime-provider-calls.log"),
            "STAGED_STOP_DATA_LOG": str(self.root / "staged-stop-data.log"),
            "STATIC_DEPARTURES_PIPELINE": str(self.bin_directory / "static-departures-pipeline"),
            "HALTEWECKER_DIAGNOSTICS_DISABLE_TEE": "1",
            "HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB": "20",
            "REAL_PYTHON": sys.executable,
            "GTFS_URL": "https://example.invalid/german.zip",
            "SWISS_GTFS_URL": "https://example.invalid/swiss.zip",
            "AUSTRIAN_GTFS_URL": "https://example.invalid/austria.zip",
            "NL_GTFS_URL": "https://example.invalid/netherlands.zip",
            "PATH": f"{self.bin_directory}:{environment['PATH']}"
        })
        environment.update(extra_environment)
        return subprocess.run(
            ["bash", str(PIPELINE), *arguments],
            cwd=REPOSITORY_ROOT,
            env=environment,
            text=True,
            capture_output=True,
            check=False
        )

    def systemctl_calls(self) -> list[str]:
        if not self.systemctl_log.exists():
            return []
        return self.systemctl_log.read_text(encoding="utf-8").splitlines()

    def test_new_release_id_uses_berlin_day_and_explicit_seasonal_timezone(self) -> None:
        self.write_mock("date", """#!/usr/bin/env bash
if [ "$#" = 1 ] && [ "$1" = "+%Y%m%dT%H%M%S%Z" ]; then
  exec "$REAL_PYTHON" - "$TZ" "$TEST_RELEASE_INSTANT" <<'PY_DATE'
from datetime import datetime
from zoneinfo import ZoneInfo
import sys

assert sys.argv[1] == "Europe/Berlin"
instant = datetime.fromisoformat(sys.argv[2])
print(instant.astimezone(ZoneInfo(sys.argv[1])).strftime("%Y%m%dT%H%M%S%Z"))
PY_DATE
fi
exec /bin/date "$@"
""")
        for instant, expected in (
            ("2026-11-11T23:35:00+00:00", "20261112T003500CET"),
            ("2026-06-11T22:35:00+00:00", "20260612T003500CEST"),
            ("2026-12-31T23:35:00+00:00", "20270101T003500CET"),
            ("2026-10-25T00:35:00+00:00", "20261025T023500CEST"),
            ("2026-10-25T01:35:00+00:00", "20261025T023500CET"),
        ):
            with self.subTest(instant=instant):
                result = self.run_pipeline("--stop-data-only", TZ="UTC", TEST_RELEASE_INSTANT=instant)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertRegex(result.stdout, rf"release={expected}-[0-9]+")
                self.assertTrue(any(
                    path.name.startswith(expected + "-")
                    for path in (self.data_root / "releases").iterdir()
                ))

    def test_nightly_systemd_path_is_explicit_incremental_and_non_legacy(self) -> None:
        wrapper = NIGHTLY_WRAPPER.read_text(encoding="utf-8")
        service = NIGHTLY_SERVICE.read_text(encoding="utf-8")

        self.assertIn(
            'exec "$REPO/scripts/run_stop_data_pipeline.sh" --incremental',
            wrapper,
        )
        self.assertNotIn("--legacy-full", wrapper)
        self.assertIn(
            "/srv/haltewecker/pipeline/HalterWeckerAPIService/scripts/update_stop_data_wrapper.sh",
            service,
        )
        self.assertIn(
            "ExecStart=/srv/haltewecker/pipeline/HalterWeckerAPIService/scripts/update_stop_data_wrapper.sh",
            service,
        )
        self.assertNotIn("flock -n", service)
        self.assertIn(
            f"Environment=HALTEWECKER_INCREMENTAL_PROVIDER_IDS={INCREMENTAL_PROVIDERS}",
            service,
        )
        self.assertNotIn("EnvironmentFile=", service)
        self.assertNotIn("update_stop_data.sh", service)

    def test_activation_validation_uses_package_runtime_without_pythonpath(self) -> None:
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        script = f"""
import sys
from pathlib import Path
repository = Path({str(REPOSITORY_ROOT)!r})
sys.path.insert(0, str(repository))
from services.static_departures_runtime import load_release_manifest
from services.validation_receipt import validate_validation_receipt
assert callable(load_release_manifest)
assert callable(validate_validation_receipt)
"""
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=self.root,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

        source = PIPELINE.read_text(encoding="utf-8")
        self.assertIn("sys.path.insert(0, str(repository))", source)
        self.assertIn("from services.static_departures_runtime import load_release_manifest", source)
        self.assertIn("from services.validation_receipt import (", source)

    def test_nightly_timer_is_non_persistent(self) -> None:
        timer = NIGHTLY_TIMER.read_text(encoding="utf-8")

        self.assertIn("OnCalendar=*-*-* 00:35:00 Europe/Berlin", timer)
        self.assertIn("Persistent=false", timer)
        self.assertIn("Unit=haltewecker-stop-data.service", timer)

    def configure_resume_pointer_layout(self) -> None:
        old_release = self.data_root / "releases" / "old"
        old_stop_data = old_release / "stop-data"
        old_stop_data.mkdir(parents=True)
        (old_stop_data / "release-marker").write_text("old", encoding="utf-8")
        (old_release / "departures.sqlite").write_bytes(b"old")
        (old_release / "release.json").write_text(
            json.dumps({"releaseID": "old", "stopData": {"path": "stop-data"}}),
            encoding="utf-8",
        )
        current = self.data_root / "current"
        (current / "release-marker").unlink()
        current.rmdir()
        self._link(self.data_root / "current-release", old_release)
        self._link(current, old_stop_data)
        self._link(self.data_root / "departures-current.sqlite", old_release / "departures.sqlite")

    def _link(self, path: Path, target: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(os.path.relpath(target, path.parent))

    def candidate_release_id(self) -> str:
        releases = [
            path
            for path in (self.data_root / "releases").iterdir()
            if path.is_dir() and path.name not in {"old", "incremental"}
        ]
        self.assertEqual(
            len(releases),
            1,
            f"expected one candidate release; found {[path.name for path in releases]}",
        )
        return releases[0].name

    def prepare_reusable_current_release(self) -> tuple[Path, str]:
        initial = self.run_pipeline()
        self.assertEqual(initial.returncode, 0, initial.stderr)
        current_target = Path(os.path.realpath(self.data_root / "current"))
        release_id = current_target.parent.name
        self.assertEqual(
            json.loads((current_target / "manifest.json").read_text(encoding="utf-8"))["releaseID"],
            release_id,
        )
        return current_target, release_id

    def test_successful_publication_waits_for_static_departures_service(self) -> None:
        result = self.run_pipeline()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(encoding="utf-8"), "new")
        self.assertFalse(os.path.lexists(self.data_root / "previous" / "stop-data"))
        legacy_release = next(
            path for path in (self.data_root / "releases").glob("legacy-*")
        )
        self.assertEqual((legacy_release / "stop-data" / "release-marker").read_text(encoding="utf-8"), "old")
        self.assertRegex(result.stdout, r"release=.* stage=commit duration=")
        self.assertIn("static departures synchronized", result.stdout)
        self.assertEqual(self.systemctl_calls(), [])
        staged_path = (self.root / "staged-stop-data.log").read_text().strip()
        self.assertIn("/releases/", staged_path)
        self.assertTrue(staged_path.endswith("/stop-data"))
        with sqlite3.connect(self.data_root / "departures-current.sqlite") as database:
            metadata = dict(database.execute("SELECT key, value FROM metadata"))
        published_release = next(
            path
            for path in (self.data_root / "releases").iterdir()
            if not path.name.startswith("legacy-")
        )
        self.assertEqual(metadata["releaseID"], published_release.name)
        state = json.loads((published_release / "release-state.json").read_text(encoding="utf-8"))
        self.assertEqual(state["completedStage"], "commit")
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(),
            "new",
        )

    def test_default_invocation_uses_full_incremental_activation_in_dry_run(self) -> None:
        self.configure_resume_pointer_layout()
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "stage=cache-policy mode=full-sqlite "
            f"incrementalProviders={INCREMENTAL_PROVIDERS} "
            "runtimeProviders=none duplicateDepartureCache=disabled",
            result.stdout,
        )
        self.assertIn(f"cacheProviders={TRANSFORMED_CACHE_PROVIDERS}", result.stdout)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)
        self.assertIn("stage=incremental-candidate-validation status=PASS", result.stdout)
        self.assertIn("stage=activation status=PASS mode=DRY_RUN pointerSwitch=NOT_RUN", result.stdout)
        self.assertTrue((self.data_root / "current-release").is_symlink())
        self.assertEqual(os.readlink(self.data_root / "current"), "releases/old/stop-data")
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(), "old",
        )
        rollback_pointer = self.data_root / "rollback"
        self.assertFalse(os.path.lexists(rollback_pointer))
        self.assertTrue((self.root / "static-calls.log").is_file())
        self.assertEqual(
            (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(),
            ["0"],
        )
        consumer_preflight = (self.root / "consumer-preflight-calls.log").read_text(encoding="utf-8")
        self.assertIn("--build-providers  --runtime-providers", consumer_preflight)
        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        settings = (self.root / "static-import-settings.log").read_text(encoding="utf-8").splitlines()
        self.assertEqual(settings, [f"{release_dir}/departures-next.sqlite|"])
        self.assertTrue((release_dir / "departures.sqlite").is_file())
        self.assertFalse((release_dir / "departures-next.sqlite").exists())
        self.assertNotIn("incrementalBuild", json.loads((release_dir / "release-metadata.json").read_text()))

    def test_early_gtfs_rejection_blocks_build_and_persists_report_after_cleanup(self):
        result = self.run_pipeline(USE_DEFAULT_PRODUCTION="1", EARLY_GTFS_FAIL="1")
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())
        self.assertFalse((self.root / "static-calls.log").exists())
        reports = list((self.data_root / "pipeline-diagnostics" / "failures").glob("*.failure.json"))
        self.assertEqual(len(reports), 1)
        payload = json.loads(reports[0].read_text())
        self.assertEqual(payload["stage"], "early-gtfs-validation")
        self.assertEqual(payload["lastGTFSRejection"]["providerID"], "poland-pila")
        self.assertIsNone(payload["lastPersistedCheckpoint"])
        self.assertFalse((self.data_root / "releases" / payload["releaseID"]).exists())

    def test_optional_outage_preserves_manifest_provenance_and_bootstrap(self):
        self.configure_resume_pointer_layout()
        old = self.data_root / "releases" / "old" / "gtfs-artifacts.json"
        old.write_text(json.dumps({"external": {"poland-pila": {"path": "previous.zip"}}}))
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", EARLY_GTFS_SKIP="1",
            HALTEWECKER_INCREMENTAL_BASELINE_BOOTSTRAP="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        release = self.data_root / "releases" / self.candidate_release_id()
        metadata = json.loads((release / "release-metadata.json").read_text())
        self.assertNotIn("poland-pila", metadata["sourceArtifacts"])
        self.assertEqual(metadata["skippedSources"]["poland-pila"]["status"], "skipped-unavailable")
        self.assertNotIn("incrementalBuild", metadata)
        self.assertIn("stage=activation status=PASS mode=DRY_RUN", result.stdout)

    def test_legacy_bootstrap_flag_does_not_add_a_full_scan_stage(self) -> None:
        self.configure_resume_pointer_layout()
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_INCREMENTAL_BASELINE_BOOTSTRAP="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        release = self.data_root / "releases" / self.candidate_release_id()
        metadata = json.loads((release / "release-metadata.json").read_text())
        self.assertNotIn("incrementalBuild", metadata)
        state = json.loads((release / "release-state.json").read_text())
        self.assertEqual(state["completedStage"], "handoff-readiness")
        self.assertIn("baseline-bootstrap=skipped", result.stdout)
        self.assertIn("stage=incremental-candidate-validation status=PASS", result.stdout)
        self.assertIn("stage=activation status=PASS mode=DRY_RUN", result.stdout)
        self.assertEqual(os.readlink(self.data_root / "current-release"), "releases/old")

    def test_legacy_bootstrap_flag_cannot_block_publication_checks(self) -> None:
        self.configure_resume_pointer_layout()
        mock = self.bin_directory / "python3"
        source = mock.read_text()
        marker = '  *release_state.py)'
        mock.write_text(source.replace(marker, marker + """
    if [[ "$*" == *--bootstrap-repository* ]]; then
      exit 47
    fi""", 1))
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_INCREMENTAL_BASELINE_BOOTSTRAP="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)
        self.assertIn("stage=activation status=PASS mode=DRY_RUN", result.stdout)
        self.assertTrue((self.root / "consumer-preflight-calls.log").exists())
        self.assertEqual(os.readlink(self.data_root / "current-release"), "releases/old")

    def test_consumer_preflight_failure_does_not_switch_published_pointers(self) -> None:
        self.configure_resume_pointer_layout()
        old_release = os.readlink(self.data_root / "current-release")
        old_stops = os.readlink(self.data_root / "current")
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            CONSUMER_PREFLIGHT_FAIL="1",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(os.readlink(self.data_root / "current-release"), old_release)
        self.assertEqual(os.readlink(self.data_root / "current"), old_stops)
        release_id = self.candidate_release_id()
        state_path = self.data_root / "releases" / release_id / "release-state.json"
        state = json.loads(state_path.read_text(encoding="utf-8"))
        self.assertEqual(state["completedStage"], "static-departures")

        resumed = self.run_pipeline(
            "--resume",
            release_id,
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            CONSUMER_PREFLIGHT_FAIL="0",
        )

        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(
            (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(),
            ["0"],
        )
        self.assertEqual(os.readlink(self.data_root / "current-release"), old_release)
        self.assertEqual(os.readlink(self.data_root / "current"), old_stops)

    def test_incremental_cache_allowlist_rejects_unapproved_provider(self) -> None:
        self.configure_resume_pointer_layout()
        previous_release = os.readlink(self.data_root / "current-release")
        previous_stops = os.readlink(self.data_root / "current")
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_INCREMENTAL_PROVIDER_IDS=INCREMENTAL_PROVIDERS + ",germany",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("allowlist must match the 12 approved providers", result.stderr)
        self.assertEqual(os.readlink(self.data_root / "current-release"), previous_release)
        self.assertEqual(os.readlink(self.data_root / "current"), previous_stops)

    def test_previous_installed_allowlist_excludes_retired_provider_from_build(self) -> None:
        self.configure_resume_pointer_layout()
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_INCREMENTAL_PROVIDER_IDS="israel-mot," + INCREMENTAL_PROVIDERS,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"incrementalProviders={INCREMENTAL_PROVIDERS} ", result.stdout)
        self.assertNotIn("incrementalProviders=israel-mot,", result.stdout)

    def test_incremental_cache_providers_are_not_runtime_shards(self) -> None:
        self.configure_resume_pointer_layout()
        result = self.run_pipeline(USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("runtimeProviders=none duplicateDepartureCache=disabled", result.stdout)
        self.assertFalse((self.root / "incremental-calls.log").exists())
        preflight = (self.root / "consumer-preflight-calls.log").read_text(encoding="utf-8")
        self.assertIn("--build-providers  --runtime-providers", preflight)

    def test_stale_runtime_provider_setting_is_ignored_for_full_sqlite(self) -> None:
        self.configure_resume_pointer_layout()
        previous = os.readlink(self.data_root / "current-release")
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_RUNTIME_PROVIDER_IDS="unconfigured-provider",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("runtimeProviders=none", result.stdout)
        self.assertEqual(os.readlink(self.data_root / "current-release"), previous)

    def test_germany_remains_a_standard_full_sqlite_import(self) -> None:
        self.configure_resume_pointer_layout()
        previous = os.readlink(self.data_root / "current-release")
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_RUNTIME_PROVIDER_IDS=INCREMENTAL_PROVIDERS,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode=full-sqlite", result.stdout)
        self.assertTrue((self.root / "build-calls.log").is_file())
        self.assertEqual(os.readlink(self.data_root / "current-release"), previous)

    def test_dry_run_preserves_retained_rollback_pointer(self) -> None:
        self.configure_resume_pointer_layout()
        rollback = self.data_root / "rollback"
        rollback.symlink_to(os.readlink(self.data_root / "current-release"))
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(os.readlink(rollback), os.readlink(self.data_root / "current-release"))

    def test_failed_incremental_activation_preserves_current_and_existing_rollback(self) -> None:
        self.configure_resume_pointer_layout()
        current = self.data_root / "current-release"
        previous_target = os.readlink(current)
        rollback = self.data_root / "rollback"
        rollback.symlink_to(previous_target)
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1",
            STATIC_IMPORT_FAIL="1",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(os.readlink(current), previous_target)
        self.assertEqual(os.readlink(rollback), previous_target)

    def test_incremental_floor_is_configurable_and_defaults_to_20(self) -> None:
        self.configure_resume_pointer_layout()
        migration = self.run_pipeline(
            "--incremental",
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_PROOF_ESTIMATE_MARGIN_GB="0",
            DF_FREE_KB=str(50 * 1024 * 1024),
        )

        self.assertEqual(migration.returncode, 0, migration.stderr)
        self.assertIn("mode=full-sqlite-production", migration.stdout)
        self.assertIn("minimum_free_gb=20", migration.stdout)
        self.assertIn("pointerSwitch=NOT_RUN", migration.stdout)

        scheduled = self.run_pipeline(
            "--incremental",
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_PROOF_ESTIMATE_MARGIN_GB="0",
            DF_FREE_KB=str(39 * 1024 * 1024),
        )

        self.assertNotEqual(scheduled.returncode, 0)
        self.assertIn("mode=full-sqlite-production", scheduled.stdout)
        self.assertIn("minimum_free_gb=20", scheduled.stdout)
        self.assertIn("insufficient disk for full-sqlite-production", scheduled.stderr)

        lowered = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_INCREMENTAL_MIN_FREE_GB="15",
            HALTEWECKER_PROOF_ESTIMATE_MARGIN_GB="0",
            DF_FREE_KB=str(38 * 1024 * 1024),
        )
        self.assertNotEqual(lowered.returncode, 0)
        self.assertIn("must be an integer of at least 20", lowered.stderr)

    def test_incremental_floor_rejects_values_below_20_before_build(self) -> None:
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_INCREMENTAL_MIN_FREE_GB="19",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be an integer of at least 20", result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())

    def test_unified_sqlite_cache_policy_overrides_stale_env_allowlist(self) -> None:
        self.environment_file.write_text(
            "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS=cta-chicago\n",
            encoding="utf-8",
        )

        result = self.run_pipeline(
            "--incremental",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            HALTEWECKER_MIN_FREE_GB="35",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "stage=cache-policy mode=full-sqlite "
            f"incrementalProviders={INCREMENTAL_PROVIDERS} "
            "runtimeProviders=none duplicateDepartureCache=disabled",
            result.stdout,
        )
        self.assertIn(f"cacheProviders={TRANSFORMED_CACHE_PROVIDERS}", result.stdout)

    def test_incremental_production_failure_keeps_current_release_unchanged(self) -> None:
        self.configure_resume_pointer_layout()
        old_target = os.readlink(self.data_root / "current-release")
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            STATIC_IMPORT_FAIL="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(os.readlink(self.data_root / "current-release"), old_target)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )

    def test_stop_data_only_persists_validated_source_without_downstream_stages(self) -> None:
        result = self.run_pipeline("--stop-data-only")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stage=stop-data-only status=PASS", result.stdout)
        self.assertIn("stage=legacy-import status=SKIPPED", result.stdout)
        self.assertNotIn("stage=incremental-provider", result.stdout)
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )
        self.assertFalse((self.root / "static-calls.log").exists())
        self.assertFalse((self.root / "incremental-calls.log").exists())
        self.assertFalse((self.data_root / "current-release").exists())
        self.assertFalse((self.data_root / "departures-current.sqlite").exists())

        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        manifest = json.loads((release_dir / "stop-data" / "manifest.json").read_text(encoding="utf-8"))
        metadata = json.loads((release_dir / "release-metadata.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["releaseID"], release_id)
        self.assertEqual(metadata["releaseID"], release_id)
        self.assertEqual(metadata["buildFingerprint"], "test-build-fingerprint")
        self.assertEqual(
            json.loads((release_dir / "release-state.json").read_text(encoding="utf-8"))["completedStage"],
            "candidate-validation",
        )
        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 1)
        report_path = reports[0]
        report = report_path.read_text(encoding="utf-8")
        self.assertIn("status=PASS", report)
        self.assertIn("run_id=stop-data-only-", report)
        self.assertIn("fingerprint_version=2", report)
        self.assertIn("build_fingerprint=test-build-fingerprint", report)
        self.assertIn(f"release_id={release_id}", report)
        self.assertTrue(report_path.with_suffix(".log").is_file())
        self.assertTrue(report_path.with_suffix(".stderr.log").is_file())

    def test_production_shaped_incremental_mode_is_fresh_and_non_activating(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_MIN_FREE_GB="35",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode=production-shaped-no-activate", result.stdout)
        self.assertIn("minimum_free_gb=25", result.stdout)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)
        self.assertIn("activation=NOT_RUN", result.stdout)
        self.assertIn("stage=incremental-candidate-validation status=PASS", result.stdout)
        self.assertIn("mode=full-sqlite-no-activate", result.stdout)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )
        self.assertFalse((self.data_root / "current-release").exists())
        self.assertFalse((self.data_root / "departures-current.sqlite").exists())
        self.assertEqual((self.root / "static-calls.log").read_text().splitlines(), ["0"])

        self.assertFalse((self.root / "incremental-calls.log").exists())
        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        self.assertTrue((release_dir / "departures.sqlite").is_file())
        self.assertFalse((release_dir / "departures-next.sqlite").exists())

        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 1)
        report = reports[0].read_text(encoding="utf-8")
        self.assertIn("run_kind=incremental-no-activate", report)
        self.assertIn(f"release_id={release_id}", report)

    def test_current_austrian_manifest_reaches_stop_and_departure_builds(self) -> None:
        import hashlib
        import zipfile

        archive = self.root / "current-austrian.zip"
        with zipfile.ZipFile(archive, "w") as feed:
            for table in ("stops.txt", "routes.txt", "trips.txt", "stop_times.txt"):
                feed.writestr(table, "fixture\n")
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        registry = json.loads((REPOSITORY_ROOT / "config/austrian-sources.json").read_text())
        fixture = self.root / "austrian-fixture.json"
        fixture.write_text(json.dumps({"sources": [
            {"source": source["id"], "datasetId": source["datasetId"], "year": 2027,
             "path": str(archive), "immutablePath": str(archive), "sha256": digest, "size": archive.stat().st_size}
            for source in registry
        ]}))
        python_mock = self.bin_directory / "python3"
        code = python_mock.read_text()
        marker = 'case "${1:-}" in\n'
        self.assertIn(marker, code)
        download_case = """  *validate_austrian_stop_packages.py) exit 0 ;;
  *download_austrian_gtfs.py)
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --window-start|--window-through)
          printf '%s=%s\n' "${1#--window-}" "$2" >> "$AUSTRIAN_WINDOW_ARGS_LOG"; shift 2 ;;
        --output-json) cp "$AUSTRIAN_MANIFEST_FIXTURE" "$2"; shift 2 ;;
        --output) mkdir -p "$2"; cp "$AUSTRIAN_MANIFEST_FIXTURE" "$2/artifacts.json"; shift 2 ;;
        *) shift ;;
      esac
    done
    ;;
"""
        python_mock.write_text(code.replace(marker, marker + download_case, 1))
        static_mock = self.bin_directory / "static-departures-pipeline"
        static_mock.write_text(static_mock.read_text().replace(
            'set -euo pipefail\n',
            'set -euo pipefail\nprintf "%s\\n" "${AUSTRIAN_GTFS_ARTIFACTS_JSON:-}" >> "$AUSTRIAN_STATIC_LOG"\n'
            'printf "window-start=%s\\nwindow-through=%s\\n" '
            '"${HALTEWECKER_AUSTRIAN_WINDOW_START:-}" "${HALTEWECKER_AUSTRIAN_WINDOW_THROUGH:-}" '
            '>> "$AUSTRIAN_STATIC_LOG"\n', 1))
        env_file = self.root / "custom-mvo.env"
        env_file.write_text("")
        austria = self.root / "austrian-inputs"
        result = self.run_pipeline(
            MVO_ENV_FILE=str(env_file), AUSTRIAN_DATA_ROOT=str(austria), AUSTRIAN_GTFS_URL="",
            AUSTRIAN_MANIFEST_FIXTURE=str(fixture), AUSTRIAN_STATIC_LOG=str(self.root / "austrian-static.log"),
            AUSTRIAN_WINDOW_ARGS_LOG=str(self.root / "austrian-window-args.log"))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        import shlex
        arguments = shlex.split((self.root / "build-args.log").read_text())
        expected = Path(arguments[arguments.index("--output") + 1]).parent / "austrian-artifacts.json"
        self.assertEqual(arguments[arguments.index("--austrian-artifacts") + 1], str(expected))
        self.assertTrue(expected.is_file())
        static_lines = (self.root / "austrian-static.log").read_text().splitlines()
        self.assertIn(str(expected), static_lines)
        download_window = dict(line.split("=", 1) for line in (self.root / "austrian-window-args.log").read_text().splitlines())
        self.assertEqual(download_window["start"], static_lines[1].removeprefix("window-start="))
        self.assertEqual(download_window["through"], static_lines[2].removeprefix("window-through="))
        from datetime import date
        self.assertEqual(
            (date.fromisoformat(download_window["through"]) - date.fromisoformat(download_window["start"])).days,
            14,
        )
        self.assertFalse((austria / ".env").exists())

    def test_incremental_prebuild_reports_missing_austrian_sources_before_build(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            AUSTRIAN_GTFS_URL="",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Austria feeds were not refreshed", result.stderr)
        self.assertIn("MVO credentials are missing", result.stderr)
        self.assertIn("required sources=vor,steiermark,salzburg,kaernten,ooevv,tirol,vorarlberg,linz-ag", result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())

    def test_manual_incremental_proof_override_is_explicit_and_scoped(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE="1",
            HALTEWECKER_MIN_FREE_GB="45",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode=manual-production-shaped-proof", result.stdout)
        self.assertIn("warning_free_gb=40", result.stdout)
        self.assertIn("minimum_free_gb=35", result.stdout)
    def test_manual_incremental_proof_floor_can_be_lowered_to_30_explicitly(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE="1",
            HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB="30",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("warning_free_gb=35", result.stdout)
        self.assertIn("minimum_free_gb=30", result.stdout)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)

    def test_manual_incremental_proof_floor_can_be_set_to_twenty_five(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE="1",
            HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB="25",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("warning_free_gb=30", result.stdout)
        self.assertIn("minimum_free_gb=25", result.stdout)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)

    def test_manual_incremental_proof_floor_cannot_be_lowered_below_twenty_five(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE="1",
            HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB="24",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("between 25 and 45", result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())

    def test_manual_floor_does_not_lower_production_shaped_guard_without_override(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB="20",
            DF_FREE_KB=str(110 * 1024 * 1024),
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode=production-shaped-no-activate", result.stdout)
        self.assertIn("minimum_free_gb=25", result.stdout)
        self.assertNotIn("minimum_free_gb=15", result.stdout)

    def test_frozen_contract_is_forwarded_through_real_wrapper_without_provider_build(self) -> None:
        fingerprint = "f" * 64
        trusted_common_stop_data = self.root / "trusted-common-stop-data"
        for relative in (
            "stops",
            "routes",
            "departures",
            "trips",
            "transit",
            "radar",
            "swiss-static",
            "provenance",
        ):
            (trusted_common_stop_data / relative).mkdir(parents=True, exist_ok=True)
        (trusted_common_stop_data / "manifest.json").write_text(
            json.dumps({"releaseID": "frozen", "stopDataFingerprint": fingerprint, "cities": []}),
            encoding="utf-8",
        )
        (trusted_common_stop_data / "transit-radar-cities.json").write_text("{}", encoding="utf-8")
        (trusted_common_stop_data / "swiss-static" / "manifest.json").write_text("{}", encoding="utf-8")
        (trusted_common_stop_data / "provenance" / "input-artifacts.json").write_text("{}", encoding="utf-8")
        raw_manifest = self.root / "raw-manifest.json"
        raw_manifest.write_text(json.dumps({"schemaVersion": 1, "providers": {}}), encoding="utf-8")
        cache_root = self.data_root / "cache" / "gtfs"
        provider_artifact_root = self.data_root / "provider-artifacts"

        result = self.run_pipeline(
            "--incremental-no-activate",
            "--raw-snapshot-manifest",
            str(raw_manifest),
            "--common-snapshot-fingerprint",
            fingerprint,
            "--trusted-common-stop-data",
            str(trusted_common_stop_data),
            HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE="1",
            HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB="25",
            HALTEWECKER_PROOF_ESTIMATE_MARGIN_GB="0",
            DF_FREE_KB=str(80 * 1024 * 1024),
            GTFS_CACHE_ROOT=str(cache_root),
            HALTEWECKER_PROVIDER_ARTIFACT_ROOT=str(provider_artifact_root),
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("minimum_free_gb=25", result.stdout)
        self.assertIn("stage=stop-data-build status=SKIPPED", result.stdout)
        self.assertIn("reason=trusted-common-stop-data", result.stdout)
        self.assertIn("stage=trusted-common-stop-data status=PASS", result.stdout)
        self.assertIn("stage=nightly-complete status=PASS", result.stdout)
        self.assertIn("activation=NOT_RUN", result.stdout)
        self.assertFalse((self.root / "build-calls.log").exists())
        self.assertFalse((self.root / "incremental-calls.log").exists())
        self.assertIn(
            "stage=cache-policy mode=full-sqlite",
            result.stdout,
        )
        self.assertTrue((self.data_root / "releases" / self.candidate_release_id() / "departures.sqlite").is_file())
        self.assertEqual((self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(), ["0"])
        self.assertFalse((self.root / "systemctl.log").exists())

    def test_production_shaped_incremental_failure_cleans_candidate_and_keeps_pointers(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            STATIC_IMPORT_FAIL="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )
        self.assertFalse((self.data_root / "current-release").exists())
        self.assertFalse((self.data_root / "departures-current.sqlite").exists())
        self.assertFalse(
            list((self.data_root / "releases" / "incremental").glob("**/release.json"))
        )
        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 1)
        report = reports[0].read_text(encoding="utf-8")
        self.assertIn("status=FAIL", report)
        self.assertIn("run_kind=incremental-no-activate", report)

    def test_production_shaped_readiness_failure_keeps_pointers_unchanged(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            CONSUMER_PREFLIGHT_FAIL="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )
        self.assertFalse((self.data_root / "current-release").exists())
        self.assertFalse((self.data_root / "departures-current.sqlite").exists())
        report = next((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertIn("status=FAIL", report.read_text(encoding="utf-8"))

    def run_disk_stage(self, stage: str, free_gib: int, *, stop_gib: int = 17,
                       artifact_miss_gib: int = 0, fallback_gib: int = 37,
                       estimate_gib: int = 20, has_fallback: bool = True,
                       active_release_fallback_gib: int | None = None,
                       unified_sqlite: bool = False) -> subprocess.CompletedProcess[str]:
        fallback_database = self.data_root / "fallback-estimate.sqlite"
        if has_fallback:
            with fallback_database.open("wb") as stream:
                stream.truncate(fallback_gib * 1024 * 1024 * 1024)
        current_release = self.data_root / "current-release"
        if active_release_fallback_gib is not None:
            active_release = self.data_root / "releases" / f"active-{free_gib}"
            active_release.mkdir(parents=True)
            with (active_release / "departures.sqlite").open("wb") as stream:
                stream.truncate(active_release_fallback_gib * 1024 * 1024 * 1024)
            current_release.symlink_to(active_release, target_is_directory=True)
        text = PIPELINE.read_text()
        function = text[text.index("proof_disk_preflight() {"):text.index(
            '\nif [[ "$RUN_MODE" == "normal"', text.index("proof_disk_preflight() {"))]
        setup = "\n".join((
            'diagnostics_set_stage() { :; }',
            'log_disk_state() { :; }',
            f'disk_free_kb() {{ echo {free_gib * 1024 * 1024}; }}',
            'temporary_workspace_kb() { echo 0; }',
            'HALTEWECKER_ADDITIONAL_WORKSPACE_KB=2097152',
            f'du() {{ echo {stop_gib * 1024 * 1024}; }}',
            f'CURRENT="{self.data_root / "current"}"',
            f'CURRENT_RELEASE="{current_release}"',
            f'DEPARTURES_CURRENT="{fallback_database}"',
            'FROZEN_COMMON_STOP_DATA=0', 'REUSE_STOP_DATA=0',
            f'INCREMENTAL_PRODUCTION={0 if unified_sqlite else 1}',
            f'UNIFIED_SQLITE_PIPELINE={1 if unified_sqlite else 0}',
            'INCREMENTAL_NO_ACTIVATE=0',
            'INCREMENTAL_MIGRATION=0',
            f'HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB={estimate_gib}',
            f'HALTEWECKER_EXPECTED_ARTIFACT_MISS_KB={artifact_miss_gib * 1024 * 1024}',
            'HALTEWECKER_INCREMENTAL_MIN_FREE_GB=20',
        ))
        return subprocess.run(['bash', '-c', setup + '\n' + function +
                               f'\nproof_disk_preflight {stage}'],
                              text=True, capture_output=True)

    def test_activation_rechecks_reserve_after_successful_consumer_gates(self) -> None:
        text = PIPELINE.read_text()
        function = text[text.index('activation_disk_preflight() {'):text.index(
            '\nactivate_incremental_production() {')]
        with tempfile.TemporaryDirectory() as directory:
            for minimum_gib, free_gib, incremental, expected in (
                (20, 24, 0, 1), (20, 25, 0, 0), (19, 100, 0, 1),
                (20, 29, 1, 1), (20, 30, 1, 0),
            ):
                script = ('DATA_ROOT="' + directory + '"\n' +
                          'HALTEWECKER_INCREMENTAL_MIN_FREE_GB="' + str(minimum_gib) + '"\n' +
                          'INCREMENTAL_PRODUCTION="' + str(incremental) + '"\n' +
                          'df() { printf "header\\nmock 0 0 ' + str(free_gib * 1024 * 1024) +
                          ' 0%% /\\n"; }\n' + function + '\nactivation_disk_preflight')
                result = subprocess.run(['bash', '-c', script], text=True, capture_output=True)
                self.assertEqual(result.returncode, expected, result.stderr)
        body = text[text.index('activate_incremental_production() {'):text.index('\ncd "$REPO"')]
        self.assertLess(body.index('validate_incremental_consumers || return 1'),
                        body.index('activation_disk_preflight || return 1'))
        self.assertLess(body.rindex('activation_disk_preflight || return 1'),
                        body.index('replace_link "$CURRENT"'))

    def test_initial_budget_includes_fallback_before_expensive_build(self) -> None:
        rejected = self.run_disk_stage('stop-data', 80)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn('fallback_database_kb=38797312', rejected.stdout)
        accepted = self.run_disk_stage('stop-data', 86)
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        later = self.run_disk_stage('fallback', 48)
        self.assertNotEqual(later.returncode, 0)
        self.assertIn('unavoidable_stop_data_kb=0', later.stdout)

    def test_incremental_reserve_clamps_legacy_twenty_gib_setting_to_twenty_five(self) -> None:
        rejected = self.run_disk_stage('stop-data', 82)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn('effective_minimum_free_gb=25', rejected.stdout)
        self.assertIn('minimum_free_gb=25', rejected.stdout)
        accepted = self.run_disk_stage('stop-data', 86)
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        self.assertIn('minimum_free_gb=25', accepted.stdout)

    def test_disk_preflight_fails_closed_without_fallback_size_evidence(self) -> None:
        result = self.run_disk_stage(
            'stop-data', 100, estimate_gib=0, has_fallback=False
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('cannot estimate candidate fallback SQLite', result.stderr)

    def test_initial_budget_uses_active_release_sqlite_when_legacy_pointer_is_missing(self) -> None:
        result = self.run_disk_stage(
            'stop-data', 86, estimate_gib=0, has_fallback=False,
            active_release_fallback_gib=37,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('fallback_database_kb=38797312', result.stdout)

    def test_initial_budget_still_rejects_active_release_peak_above_available_disk(self) -> None:
        result = self.run_disk_stage(
            'stop-data', 79, estimate_gib=0, has_fallback=False,
            active_release_fallback_gib=37,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('fallback_database_kb=38797312', result.stdout)
        self.assertIn('insufficient disk for incremental-production', result.stderr)

    def test_fallback_rechecks_actual_free_space_after_a_cache_miss(self) -> None:
        fallback = self.run_disk_stage('fallback', 44)
        self.assertNotEqual(fallback.returncode, 0)
        self.assertIn('insufficient disk', fallback.stderr)

    def test_unified_sqlite_resume_uses_database_growth_headroom_and_keeps_20_gib_floor(self) -> None:
        accepted = self.run_disk_stage(
            'fallback', 72, active_release_fallback_gib=37, unified_sqlite=True,
        )
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        self.assertIn('full_sqlite_candidate_kb=', accepted.stdout)
        self.assertIn('estimate_margin_kb=0', accepted.stdout)
        self.assertIn('minimum_free_gb=20', accepted.stdout)

    def test_unified_sqlite_resume_still_rejects_space_below_20_gib_floor(self) -> None:
        rejected = self.run_disk_stage(
            'fallback', 67, active_release_fallback_gib=37, unified_sqlite=True,
        )
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn('minimum_free_gb=20', rejected.stdout)
        self.assertIn('insufficient disk for full-sqlite-production', rejected.stderr)

    def test_stop_data_stage_rejects_insufficient_build_space(self) -> None:
        result = self.run_disk_stage('stop-data', 41)
        self.assertNotEqual(result.returncode, 0)

    def test_provider_artifact_miss_budget_is_not_ignored(self) -> None:
        result = self.run_disk_stage('provider-artifacts', 29, artifact_miss_gib=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('expected_artifact_miss_kb=5242880', result.stdout)

    def test_production_shaped_mode_uses_production_disk_floor(self) -> None:
        result = self.run_pipeline(
            "--incremental-no-activate",
            HALTEWECKER_MIN_FREE_GB="35",
            DF_FREE_KB=str(39 * 1024 * 1024),
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("minimum_free_gb=25", result.stdout)
        self.assertIn("insufficient disk for production-shaped-no-activate", result.stderr)
        self.assertIn("stage=stop-data", result.stdout)
        self.assertNotIn("stage=fallback", result.stdout)
        self.assertFalse((self.root / "build-calls.log").exists())
        self.assertFalse((self.root / "incremental-calls.log").exists())

    def test_explicit_stop_data_generation_can_be_reused_without_current_pointer(self) -> None:
        fresh = self.run_pipeline("--stop-data-only")
        self.assertEqual(fresh.returncode, 0, fresh.stderr)
        release_id = self.candidate_release_id()
        source = self.data_root / "releases" / release_id / "stop-data"
        source_manifest = (source / "manifest.json").read_bytes()
        source_metadata = (source.parent / "release-metadata.json").read_bytes()

        reused = self.run_pipeline(
            "--no-activate",
            "--reuse-stop-data",
            release_id,
            REUSE_STOP_DATA="1",
        )

        self.assertEqual(reused.returncode, 0, reused.stderr)
        self.assertIn(f"stage=stop-data-reuse status=PASS release={release_id}", reused.stdout)
        self.assertIn("stage=stop-data-build status=SKIPPED", reused.stdout)
        self.assertIn("stage=legacy-import status=PASS", reused.stdout)
        self.assertFalse((self.root / "incremental-calls.log").exists())
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )
        self.assertEqual((source / "manifest.json").read_bytes(), source_manifest)
        self.assertEqual((source.parent / "release-metadata.json").read_bytes(), source_metadata)
        self.assertFalse((self.data_root / "current").is_symlink())
        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 2)
        self.assertNotEqual(reports[0].stem, reports[1].stem)
        self.assertTrue(all("run_id=" in report.read_text(encoding="utf-8") for report in reports))

    def test_invalid_forecast_stops_before_expensive_build(self) -> None:
        result = self.run_pipeline("--incremental-no-activate", FORECAST_KB="invalid")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("invalid provider disk forecast", result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())
        self.assertEqual((self.data_root / "current/release-marker").read_text(), "old")

    def test_failed_full_sqlite_candidate_is_cleaned_without_touching_current_release(self) -> None:
        result = self.run_pipeline(
            "--no-activate",
            STATIC_IMPORT_FAIL="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(), "old")
        self.assertFalse((self.data_root / "current-release").exists())
        self.assertFalse((self.data_root / "departures-current.sqlite").exists())
        self.assertEqual(list((self.data_root / "releases").iterdir()), [])
        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 1)
        self.assertIn("cleanup_actions=removed release_dir=", reports[0].read_text(encoding="utf-8"))

    def test_stop_data_only_failure_cleans_new_generation_only(self) -> None:
        result = self.run_pipeline("--stop-data-only", BUILD_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stage=cleanup status=PASS", result.stderr)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )
        self.assertEqual(list((self.data_root / "releases").iterdir()), [])
        reports = sorted((self.data_root / "pipeline-diagnostics").glob("*.report"))
        self.assertEqual(len(reports), 1)
        report = reports[0].read_text(encoding="utf-8")
        self.assertIn("status=FAIL", report)
        self.assertIn("exit_code=1", report)
        self.assertIn("fingerprint_version=2", report)
        self.assertIn("current_stage=stop-data-build", report)
        self.assertIn("cleanup_actions=removed release_dir=", report)
        stderr_log = next((self.data_root / "pipeline-diagnostics").glob("*.stderr.log"))
        self.assertIn("stage=cleanup status=PASS", stderr_log.read_text(encoding="utf-8"))

    def test_no_activate_builds_and_validates_full_sqlite_candidate_without_activation(self) -> None:
        result = self.run_pipeline("--no-activate")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)
        self.assertIn("mode=full-sqlite-no-activate", result.stdout)
        self.assertIn("disk phase=before", result.stdout)
        self.assertIn("disk phase=after", result.stdout)
        self.assertIn("disk phase=peak", result.stdout)
        self.assertTrue((self.root / "static-calls.log").is_file())
        self.assertFalse((self.root / "incremental-calls.log").exists())
        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        self.assertTrue((release_dir / "departures.sqlite").is_file())
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(),
            "old",
        )
        self.assertFalse((self.data_root / "current-release").exists())

    def test_no_activate_import_failure_cleans_full_candidate_generation(self) -> None:
        result = self.run_pipeline("--no-activate", STATIC_IMPORT_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stage=legacy-import status=started", result.stdout)
        releases_root = self.data_root / "releases"
        self.assertFalse(list(releases_root.iterdir()))
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(),
            "old",
        )

    def test_external_sources_do_not_require_a_norway_cli_override(self) -> None:
        result = self.run_pipeline()

        self.assertEqual(result.returncode, 0, result.stderr)
        build_args = (self.root / "build-args.log").read_text(encoding="utf-8")
        self.assertIn(
            f"--external-gtfs-sources {REPOSITORY_ROOT / 'config' / 'external-gtfs-sources.json'}",
            build_args,
        )
        self.assertIn(f"--kyiv-cache-root {self.data_root / 'kyiv-open-data-cache'}", build_args)
        self.assertIn(f"--gtfs-cache-root {self.data_root / 'cache' / 'gtfs'}", build_args)
        self.assertIn(f"--previous-stop-data {self.data_root / 'current'}", build_args)
        self.assertIn("511-bay-area=", build_args)
        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "new",
        )

    def test_failed_static_departures_result_fails_after_publication(self) -> None:
        result = self.run_pipeline(READINESS_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(encoding="utf-8"), "old")
        self.assertIn("runtime readiness failed", result.stderr)

    def test_build_failure_does_not_trigger_static_departures(self) -> None:
        result = self.run_pipeline(BUILD_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(encoding="utf-8"), "old")
        self.assertEqual(self.systemctl_calls(), [])
        self.assertEqual((self.root / "build-calls.log").read_text().splitlines(), ["build"])
        self.assertNotIn("Dutch", result.stdout)
        self.assertFalse([path for path in (self.data_root / "releases").iterdir()
                          if path.is_dir() and path.name not in {"old", "incremental"}])

    def test_kyiv_without_any_fallback_fails_candidate_after_other_stages(self) -> None:
        output = self.root / "candidate"
        kyiv_city = json.loads(
            (REPOSITORY_ROOT / "config" / "kyiv-cities.json").read_text(encoding="utf-8")
        )[0]
        manifest_entry = {
            "id": "kyiv",
            "name": "Kyiv",
            "aliases": [],
            "stopCount": 1,
            "url": "stops/kyiv.json",
            "country": "UA",
            "_source": "test external source",
        }

        captured_external_kwargs: dict[str, object] = {}

        def fake_external_sources(**_kwargs):
            captured_external_kwargs.update(_kwargs)
            return [manifest_entry], [kyiv_city], {"kyiv": []}, {}

        with mock.patch(
            "external_gtfs.process_external_gtfs_sources",
            side_effect=fake_external_sources,
        ), mock.patch(
            "external_gtfs.validate_external_stop_packages",
        ), mock.patch(
            "kyiv_open_data.build_kyiv_systems_artifact",
            side_effect=KyivOpenDataError("simulated Kyiv outage"),
        ), mock.patch.dict(
            os.environ,
            {"HALTEWECKER_EXTERNAL_BUILD_CACHE_EXACT_ONLY": "1"},
            clear=False,
        ):
            with self.assertRaises(KyivOpenDataError):
                stop_package_builder.main([
                    "--skip-german",
                    "--external-gtfs-url",
                    "kyiv=https://data.kyivcity.gov.ua/gtfs.zip",
                    "--external-gtfs-sources",
                    str(REPOSITORY_ROOT / "config" / "external-gtfs-sources.json"),
                    "--output",
                    str(output),
                    "--kyiv-cache-root",
                    str(self.root / "missing-kyiv-cache"),
                    "--gtfs-cache-root",
                    str(self.root / "missing-gtfs-cache"),
                    "--previous-stop-data",
                    str(self.data_root / "current"),
                ])

        forwarded_environment = captured_external_kwargs["environ"]
        self.assertIsInstance(forwarded_environment, dict)
        self.assertEqual(
            forwarded_environment["HALTEWECKER_EXTERNAL_BUILD_CACHE_EXACT_ONLY"],
            "1",
        )

        self.assertEqual(
            (self.data_root / "current" / "release-marker").read_text(encoding="utf-8"),
            "old",
        )
        self.assertIn("kyiv", json.loads((output / "manifest.json").read_text())["cities"][0]["id"])
        self.assertTrue((output / "transit" / "city-lines" / "kyiv.json").is_file())

    def test_reuse_stop_data_skips_rebuild_and_imports_full_database_without_mutating_source(self) -> None:
        source, release_id = self.prepare_reusable_current_release()
        source_manifest = (source / "manifest.json").read_bytes()
        source_metadata = (source.parent / "release-metadata.json").read_bytes()
        static_calls_before = (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines()

        result = self.run_pipeline(
            "--no-activate",
            "--reuse-stop-data",
            REUSE_STOP_DATA="1",
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stage=stop-data-build status=SKIPPED", result.stdout)
        self.assertIn("stage=validation status=PASS", result.stdout)
        self.assertIn("stage=legacy-import status=PASS", result.stdout)
        self.assertIn("stage=stop-data-reuse status=UNCHANGED", result.stdout)
        self.assertIn("reuse_stop_data=1", result.stdout)
        self.assertFalse((self.root / "incremental-calls.log").exists())
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )
        self.assertEqual(
            (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(),
            static_calls_before + ["0"],
        )
        self.assertEqual((source / "manifest.json").read_bytes(), source_manifest)
        self.assertEqual((source.parent / "release-metadata.json").read_bytes(), source_metadata)
        self.assertEqual(os.path.realpath(self.data_root / "current"), str(source))

        reuse_candidates = [
            path for path in (self.data_root / "releases").iterdir()
            if path.name.startswith(".no-activate-")
        ]
        self.assertEqual(len(reuse_candidates), 1)
        self.assertTrue((reuse_candidates[0] / "departures.sqlite").is_file())

    def test_reuse_stop_data_requires_explicit_published_current_symlink(self) -> None:
        current = self.data_root / "current"
        current_marker = current / "release-marker"
        current_marker.unlink()
        current.rmdir()
        current.symlink_to(self.data_root / "releases" / "missing" / "stop-data")

        result = self.run_pipeline("--no-activate", "--reuse-stop-data", REUSE_STOP_DATA="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("reuse source is missing or broken", result.stderr)

    def test_reuse_stop_data_rejects_incompatible_source(self) -> None:
        source, _ = self.prepare_reusable_current_release()
        metadata_path = source.parent / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["buildFingerprint"] = "stale-build"
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

        result = self.run_pipeline("--no-activate", "--reuse-stop-data")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("build fingerprint is incompatible", result.stderr)
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )

    def test_reuse_failure_does_not_delete_reused_source(self) -> None:
        source, _ = self.prepare_reusable_current_release()
        source_manifest = (source / "manifest.json").read_bytes()
        result = self.run_pipeline(
            "--no-activate",
            "--reuse-stop-data",
            STATIC_IMPORT_FAIL="1",
            REUSE_STOP_DATA="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stage=cleanup status=PASS", result.stderr)
        self.assertTrue(source.is_dir())
        self.assertEqual((source / "manifest.json").read_bytes(), source_manifest)
        self.assertEqual(os.path.realpath(self.data_root / "current"), str(source))
        self.assertFalse(list((self.data_root / "releases").glob(".no-activate-*")))

    def test_source_continuity_allows_any_external_feed_retired_from_registry(self) -> None:
        self.configure_resume_pointer_layout()
        old_release = self.data_root / "releases" / "old"
        (old_release / "gtfs-artifacts.json").write_text(json.dumps({
            "sources": {"germany": {"path": "old-germany.zip"}},
            "external": {
                "israel-mot": {"path": "old-israel.zip"},
                "retired-external-fixture": {"path": "old-retired.zip"},
                "sweden": {"path": "old-sweden.zip"},
            },
        }), encoding="utf-8")

        result = self.run_pipeline(USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("retiredExternalSources=israel-mot,retired-external-fixture", result.stdout)
        self.assertIn("stage=validation status=PASS", result.stdout)

    def test_source_continuity_still_rejects_missing_primary_feed(self) -> None:
        self.configure_resume_pointer_layout()
        old_release = self.data_root / "releases" / "old"
        (old_release / "gtfs-artifacts.json").write_text(json.dumps({
            "sources": {"missing-primary": {"path": "old-primary.zip"}},
            "external": {"missing-primary": {"path": "old-external.zip"}},
        }), encoding="utf-8")

        result = self.run_pipeline(USE_DEFAULT_PRODUCTION="1", HALTEWECKER_ACTIVATION_DRY_RUN="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Candidate lost sources from active release: missing-primary", result.stderr)
        self.assertFalse((self.root / "static-calls.log").exists())

    def test_source_validation_still_rejects_missing_registered_external_feed(self) -> None:
        self.configure_resume_pointer_layout()
        result = self.run_pipeline(
            USE_DEFAULT_PRODUCTION="1",
            HALTEWECKER_ACTIVATION_DRY_RUN="1",
            OMIT_EXTERNAL_SOURCE="sweden",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Static-enabled source is missing from import plan: sweden", result.stderr)
        self.assertFalse((self.root / "static-calls.log").exists())

    def test_validation_failure_does_not_trigger_static_departures(self) -> None:
        result = self.run_pipeline(BUILD_INVALID="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(encoding="utf-8"), "old")
        self.assertEqual(self.systemctl_calls(), [])

    def test_readiness_success_commits_without_systemd_rebuild(self) -> None:
        result = self.run_pipeline(SYSTEMCTL_SUPPORTS_WAIT="0")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.systemctl_calls(), [])

    def test_static_import_failure_keeps_previous_pair(self) -> None:
        result = self.run_pipeline(STATIC_IMPORT_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(), "old")
        self.assertFalse((self.data_root / "current-release").exists())

    def test_readiness_failure_keeps_previous_pair(self) -> None:
        result = self.run_pipeline(READINESS_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(), "old")
        self.assertFalse((self.data_root / "current-release").exists())

    def test_overlapping_stop_data_publication_is_rejected_before_rebuild(self) -> None:
        result = self.run_pipeline(FLOCK_FAIL="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.data_root / "current" / "release-marker").read_text(encoding="utf-8"), "old")
        self.assertIn("another stop-data publication is already running", result.stderr)
        self.assertEqual(self.systemctl_calls(), [])

    def test_resume_requires_an_existing_explicit_release(self) -> None:
        result = self.run_pipeline("--resume", "missing-release")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("release directory is missing", result.stderr)
        self.assertFalse((self.root / "build-calls.log").exists())

    def test_resume_rejects_unsafe_release_id(self) -> None:
        result = self.run_pipeline("--resume", "../candidate")

        self.assertEqual(result.returncode, 64)
        self.assertIn("invalid release ID", result.stderr)

    def test_resume_rejects_mutated_candidate_without_running_downstream_stages(self) -> None:
        interrupted = self.run_pipeline(
            CRASH_AFTER_STATE="1",
            CRASH_AFTER_STAGE="candidate-validation",
        )
        self.assertEqual(interrupted.returncode, 99, interrupted.stderr)
        release_id = self.candidate_release_id()
        manifest_path = self.data_root / "releases" / release_id / "stop-data" / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["cities"][0]["name"] = "Changed after validation"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

        resumed = self.run_pipeline("--resume", release_id)

        self.assertNotEqual(resumed.returncode, 0)
        self.assertIn("candidate integrity", resumed.stderr)
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )
        self.assertFalse((self.root / "static-calls.log").exists())
        self.assertFalse((self.root / "systemctl.log").exists())
        self.assertFalse((self.root / "link-calls.log").exists())

    def test_resume_rejects_fifo_candidate_without_running_downstream_stages(self) -> None:
        interrupted = self.run_pipeline(
            CRASH_AFTER_STATE="1",
            CRASH_AFTER_STAGE="candidate-validation",
        )
        self.assertEqual(interrupted.returncode, 99, interrupted.stderr)
        release_id = self.candidate_release_id()
        fifo_path = self.data_root / "releases" / release_id / "stop-data" / "routes" / "unsupported.fifo"
        os.mkfifo(fifo_path)

        resumed = self.run_pipeline("--resume", release_id)

        self.assertNotEqual(resumed.returncode, 0)
        self.assertIn("FIFO", resumed.stderr)
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            ["build"],
        )
        self.assertFalse((self.root / "static-calls.log").exists())
        self.assertFalse((self.root / "systemctl.log").exists())
        self.assertFalse((self.root / "link-calls.log").exists())

    def test_resume_after_each_persisted_stage_skips_heavy_build(self) -> None:
        for stage in (
            "build",
            "candidate-validation",
            "static-departures",
            "handoff-readiness",
        ):
            with self.subTest(stage=stage):
                if stage != "build":
                    self.tearDown()
                    self.setUp()
                self.configure_resume_pointer_layout()
                interrupted = self.run_pipeline(
                    USE_DEFAULT_PRODUCTION="1",
                    HALTEWECKER_ACTIVATION_DRY_RUN="1",
                    CRASH_AFTER_STATE="1",
                    CRASH_AFTER_STAGE=stage,
                )

                self.assertEqual(interrupted.returncode, 99, interrupted.stderr)
                self.assertTrue(
                    any(
                        path.is_dir() and path.name not in {"old", "incremental"}
                        for path in (self.data_root / "releases").iterdir()
                    ),
                    interrupted.stdout + interrupted.stderr,
                )
                release_id = self.candidate_release_id()
                state = json.loads(
                    (self.data_root / "releases" / release_id / "release-state.json").read_text()
                )
                self.assertEqual(state["completedStage"], stage)

                resumed = self.run_pipeline(
                    "--resume",
                    release_id,
                    USE_DEFAULT_PRODUCTION="1",
                    HALTEWECKER_ACTIVATION_DRY_RUN="1",
                )

                self.assertEqual(resumed.returncode, 0, resumed.stderr)
                self.assertEqual(
                    (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
                    ["build"],
                )
                final_state = json.loads(
                    (self.data_root / "releases" / release_id / "release-state.json").read_text()
                )
                self.assertEqual(final_state["completedStage"], "handoff-readiness")
                self.assertEqual(os.readlink(self.data_root / "current-release"), "releases/old")

    def test_crash_after_activation_reconciles_state_without_activation(self) -> None:
        self.configure_resume_pointer_layout()
        interrupted = self.run_pipeline(CRASH_BEFORE_COMMIT="1")

        self.assertEqual(interrupted.returncode, 99, interrupted.stderr)
        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        state = json.loads((release_dir / "release-state.json").read_text(encoding="utf-8"))
        self.assertEqual(state["completedStage"], "handoff-readiness")

        build_calls = (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines()
        static_calls = (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines()
        systemctl_calls = self.systemctl_calls()
        link_calls = (self.root / "link-calls.log").read_text(encoding="utf-8").splitlines()
        self.assertFalse(os.path.lexists(self.data_root / "previous" / "stop-data"))
        self.assertFalse(os.path.lexists(self.data_root / "rollback"))

        resumed = self.run_pipeline("--resume", release_id)

        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn("already-active", resumed.stdout)
        self.assertIn("state reconciled without activation", resumed.stdout)
        self.assertNotIn("activating canonical runtime", resumed.stdout)
        final_state = json.loads((release_dir / "release-state.json").read_text(encoding="utf-8"))
        self.assertEqual(final_state["completedStage"], "commit")
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            build_calls,
        )
        self.assertEqual(
            (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(),
            static_calls,
        )
        self.assertEqual(self.systemctl_calls(), systemctl_calls)
        self.assertEqual(
            (self.root / "link-calls.log").read_text(encoding="utf-8").splitlines(),
            link_calls,
        )
        self.assertFalse(os.path.lexists(self.data_root / "previous" / "stop-data"))
        self.assertFalse(os.path.lexists(self.data_root / "rollback"))
        self.assertFalse(list(release_dir.glob(".release-state-*.tmp")))

    def test_already_committed_resume_does_not_rewrite_state(self) -> None:
        self.configure_resume_pointer_layout()
        successful = self.run_pipeline()

        self.assertEqual(successful.returncode, 0, successful.stderr)
        release_id = self.candidate_release_id()
        release_dir = self.data_root / "releases" / release_id
        state_path = release_dir / "release-state.json"
        state_bytes = state_path.read_bytes()
        state_payload = json.loads(state_bytes)
        state_mtime_ns = state_path.stat().st_mtime_ns
        state_write_calls = (self.root / "state-write-calls.log").read_text(encoding="utf-8").splitlines()
        build_calls = (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines()
        static_calls = (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines()
        systemctl_calls = self.systemctl_calls()
        link_calls = (self.root / "link-calls.log").read_text(encoding="utf-8").splitlines()
        previous_path = self.data_root / "previous" / "stop-data"
        self.assertFalse(os.path.lexists(previous_path))
        self.assertFalse(os.path.lexists(self.data_root / "rollback"))

        resumed = self.run_pipeline("--resume", release_id)

        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn("already-active", resumed.stdout)
        self.assertNotIn("activating canonical runtime", resumed.stdout)
        self.assertEqual(state_path.read_bytes(), state_bytes)
        self.assertEqual(json.loads(state_path.read_bytes())["updatedAt"], state_payload["updatedAt"])
        self.assertEqual(state_path.stat().st_mtime_ns, state_mtime_ns)
        self.assertEqual(
            (self.root / "state-write-calls.log").read_text(encoding="utf-8").splitlines(),
            state_write_calls,
        )
        self.assertEqual(
            (self.root / "build-calls.log").read_text(encoding="utf-8").splitlines(),
            build_calls,
        )
        self.assertEqual(
            (self.root / "static-calls.log").read_text(encoding="utf-8").splitlines(),
            static_calls,
        )
        self.assertEqual(self.systemctl_calls(), systemctl_calls)
        self.assertEqual(
            (self.root / "link-calls.log").read_text(encoding="utf-8").splitlines(),
            link_calls,
        )
        self.assertFalse(os.path.lexists(previous_path))
        self.assertFalse(os.path.lexists(self.data_root / "rollback"))


if __name__ == "__main__":
    unittest.main()
