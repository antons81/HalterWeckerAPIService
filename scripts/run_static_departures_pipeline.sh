#!/usr/bin/env bash
set -euo pipefail
export PYTHONUNBUFFERED="${PYTHONUNBUFFERED:-1}"

# Preserve the exact runtime contract supplied by the validated activator.
activation_keys=()
activation_values=()
if [[ "${READINESS_ONLY:-0}" == "1" && -n "${STATIC_DEPARTURES_IMAGE:-}" ]]; then
  for key in STATIC_DEPARTURES_IMAGE STATIC_DEPARTURES_EXPECTED_IMAGE HALTEWECKER_RUNTIME_PROVIDER_IDS \
    HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RUNTIME \
    HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME HALTEWECKER_STATIC_DEPARTURES_HYBRID_PROVIDERS \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RELEASE_POINTER HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RELEASE_POINTER DEPARTURES_DATABASE STATIC_DATA_ROOT; do
    if [[ ${!key+x} == x ]]; then
      activation_keys+=("$key")
      activation_values+=("${!key}")
    fi
  done
fi

REPO="${REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
STOP_DATA_ENV_FILE="${STOP_DATA_ENV_FILE:-/etc/haltewecker-stop-data.env}"
if [[ -f "$STOP_DATA_ENV_FILE" ]]; then
  set -a
  source "$STOP_DATA_ENV_FILE"
  set +a
fi

WMATA_ENV_FILE="${WMATA_SECRET_FILE:-${WMATA_ENV_FILE:-/srv/haltewecker/secrets/wmata/.env}}"
if [[ ! -f "$WMATA_ENV_FILE" ]]; then
  WMATA_ENV_FILE="/srv/haltewecker/secrets/wmata/.env"
fi
if [[ -f "$WMATA_ENV_FILE" ]]; then
  set -a
  source "$WMATA_ENV_FILE"
  set +a
fi
: "${WMATA_API_KEY:?WMATA_API_KEY is required after loading WMATA secret}"
WMATA_OPERATOR_API_KEY="$WMATA_API_KEY"
export WMATA_OPERATOR_API_KEY
STM_SECRET_FILE="${STM_SECRET_FILE:-/srv/haltewecker/secrets/stm-montreal/.env}"
if [[ -f "$STM_SECRET_FILE" ]]; then
  STM_API_KEY="$(sed -n 's/^STM_API_KEY=//p' "$STM_SECRET_FILE" | head -n 1)"
  export STM_API_KEY
fi
FINLAND_ENV_FILE="${FINLAND_ENV_FILE:-/srv/haltewecker/secrets/finland/.env}"
if [[ -f "$FINLAND_ENV_FILE" ]]; then
  set -a
  source "$FINLAND_ENV_FILE"
  set +a
fi

AUSTRALIA_ENV_FILE="${AUSTRALIA_ENV_FILE:-/srv/haltewecker/secrets/australia/.env}"
if [[ -f "$AUSTRALIA_ENV_FILE" ]]; then
  set -a
  source "$AUSTRALIA_ENV_FILE"
  set +a
fi

for ((index=0; index<${#activation_keys[@]}; index++)); do
  printf -v "${activation_keys[index]}" '%s' "${activation_values[index]}"
  export "${activation_keys[index]}"
done

DATA_ROOT="${DATA_ROOT:-/srv/haltewecker/data}"
if [[ ${HALTEWECKER_RUNTIME_PROVIDER_IDS+x} == x ]]; then
  # The activator's consumer list is independent of the release build list.
  export HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS="$HALTEWECKER_RUNTIME_PROVIDER_IDS"
fi
GTFS_URL="${GTFS_URL:?GTFS_URL is required}"
STOP_DATA_PATH="${STOP_DATA_PATH:-$DATA_ROOT/current}"
NEXT_DATABASE_PATH="${NEXT_DATABASE_PATH:-$DATA_ROOT/staging/departures-next.sqlite}"
RELEASE_ID="${RELEASE_ID:-}"
AUSTRIAN_GTFS_PATH="${AUSTRIAN_GTFS_PATH:-}"
AUSTRIAN_GTFS_DIR="${AUSTRIAN_GTFS_DIR:-$DATA_ROOT/austria}"
LOG_PREFIX="[StaticDepartures]"
CONTAINER_NAME="${STATIC_DEPARTURES_CONTAINER_NAME:-static-departures-api}"
ACTIVE_RELEASE_DIR=""
STATIC_DEPARTURES_RELEASE="${STATIC_DEPARTURES_RELEASE:-$DATA_ROOT/static-departures-release}"
PRESERVED_CONTAINER_NAME=""
PRESERVED_CONTAINER_RENAMED=0
DEPLOYMENT_ROLLBACK_NEEDED=0

rollback_previous_container() {
  local status="$?"
  trap - EXIT
  if [[ "$DEPLOYMENT_ROLLBACK_NEEDED" == "1" && "$PRESERVED_CONTAINER_RENAMED" == "1" ]]; then
    echo "$LOG_PREFIX restoring previous container name=$CONTAINER_NAME rollback=$PRESERVED_CONTAINER_NAME" >&2
    if docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
      docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
    if docker inspect "$PRESERVED_CONTAINER_NAME" >/dev/null 2>&1; then
      docker rename "$PRESERVED_CONTAINER_NAME" "$CONTAINER_NAME" >/dev/null 2>&1 || true
      docker start "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
  fi
  exit "$status"
}

preserve_existing_container() {
  if ! docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
    return 0
  fi
  local suffix="${RELEASE_ID:-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
  suffix="${suffix//[^a-zA-Z0-9_.-]/-}"
  PRESERVED_CONTAINER_NAME="${CONTAINER_NAME}-rollback-${suffix}"
  PRESERVED_CONTAINER_NAME="${PRESERVED_CONTAINER_NAME:0:63}"
  if docker inspect "$PRESERVED_CONTAINER_NAME" >/dev/null 2>&1; then
    echo "$LOG_PREFIX ERROR: rollback container name already exists: $PRESERVED_CONTAINER_NAME" >&2
    return 1
  fi
  DEPLOYMENT_ROLLBACK_NEEDED=1
  trap rollback_previous_container EXIT
  echo "$LOG_PREFIX preserving existing container=$CONTAINER_NAME as=$PRESERVED_CONTAINER_NAME"
  docker rename "$CONTAINER_NAME" "$PRESERVED_CONTAINER_NAME"
  PRESERVED_CONTAINER_RENAMED=1
  docker stop --time "${STATIC_DEPARTURES_STOP_TIMEOUT_SECONDS:-30}" "$PRESERVED_CONTAINER_NAME" >/dev/null
}

if [[ "${READINESS_ONLY:-0}" == "1" && -n "${STATIC_DEPARTURES_IMAGE:-}" ]]; then
  if [[ "$CONTAINER_NAME" != "static-departures-api" ]]; then
    echo "$LOG_PREFIX ERROR: production reconfiguration must target static-departures-api" >&2
    exit 1
  fi
  if [[ -z "$RELEASE_ID" ]]; then
    echo "$LOG_PREFIX ERROR: production reconfiguration requires a release ID" >&2
    exit 1
  fi
  expected_image="${STATIC_DEPARTURES_EXPECTED_IMAGE:-}"
  if [[ -z "$expected_image" ]]; then
    expected_image="$(docker image inspect --format '{{.Id}}' "$STATIC_DEPARTURES_IMAGE")"
  fi
  if [[ "$(docker image inspect --format '{{.Id}}' "$STATIC_DEPARTURES_IMAGE")" != "$expected_image" ]]; then
    echo "$LOG_PREFIX ERROR: static API image reference differs from the preflight image" >&2
    exit 1
  fi
  preserve_existing_container
  pinned_project="$(printf '%s' "haltewecker-static-${RELEASE_ID//[^a-zA-Z0-9_-]/-}" | tr '[:upper:]' '[:lower:]')"
  docker compose -p "$pinned_project" -f "$REPO/deploy/static-departures.compose.yml" up -d \
    --no-build --pull never --no-deps --force-recreate static-departures-api
  actual_image="$(docker inspect --format '{{.Image}}' "$CONTAINER_NAME")"
  if [[ "$actual_image" != "$expected_image" ]]; then
    echo "$LOG_PREFIX ERROR: activated image differs from preflight image" >&2
    exit 1
  fi
  docker exec "$CONTAINER_NAME" python3 - "$RELEASE_ID" <<'PY'
import json
import os
import sys
import urllib.request

with urllib.request.urlopen(
    "http://127.0.0.1:8080/static-departures/health", timeout=5
) as response:
    payload = json.load(response)
if response.status != 200:
    raise SystemExit("static departures health endpoint did not return HTTP 200")
database = payload.get("database", {})
if database.get("releaseID") != sys.argv[1]:
    raise SystemExit("static departures activated a different release")
if database.get("runtimeMode") in {"provider", "hybrid"} or database.get("fallbackReleaseID"):
    raise SystemExit("static departures is still using a provider or hybrid runtime")
if os.environ.get("DEPARTURES_DATABASE") != "/data/current-release/departures.sqlite":
    raise SystemExit("static departures is not configured for the shared SQLite")
for key in (
    "HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS",
    "HALTEWECKER_STATIC_DEPARTURES_HYBRID_PROVIDERS",
):
    if os.environ.get(key, ""):
        raise SystemExit(f"static departures has unexpected runtime providers in {key}")
PY
  DEPLOYMENT_ROLLBACK_NEEDED=0
  trap - EXIT
  echo "$LOG_PREFIX release=$RELEASE_ID stage=readiness status=PASS mode=shared-sqlite image=$actual_image"
  exit 0
fi

if [[ -z "$RELEASE_ID" ]]; then
  if [[ ! -L "$STATIC_DEPARTURES_RELEASE" ]]; then
    echo "$LOG_PREFIX ERROR: no successful stop-data handoff for standalone release-scoped import" >&2
    exit 1
  fi
  if [[ -L "$DATA_ROOT/current-release" ]] && \
     [[ "$(readlink -f "$STATIC_DEPARTURES_RELEASE")" != "$(readlink -f "$DATA_ROOT/current-release")" ]]; then
    echo "$LOG_PREFIX ERROR: stop-data handoff is not the active release; refusing stale standalone import" >&2
    exit 1
  fi
  ACTIVE_RELEASE_DIR="$STATIC_DEPARTURES_RELEASE"
  RELEASE_ID="$(python3 - "$ACTIVE_RELEASE_DIR/release-metadata.json" <<'PY'
import json
import sys
print(json.load(open(sys.argv[1], encoding="utf-8"))["releaseID"])
PY
)"
  STOP_DATA_PATH="$ACTIVE_RELEASE_DIR/stop-data"
  NEXT_DATABASE_PATH="$ACTIVE_RELEASE_DIR/departures-next.sqlite"
fi

# Standalone nightly runs derive provenance only from the active release that
# supplied STOP_DATA_PATH. Do not search for or reuse artifacts from another release.
if [[ -n "$RELEASE_ID" ]]; then
  if [[ -z "$ACTIVE_RELEASE_DIR" ]]; then
    if [[ -d "$DATA_ROOT/releases/incremental/$RELEASE_ID" ]]; then
      ACTIVE_RELEASE_DIR="$DATA_ROOT/releases/incremental/$RELEASE_ID"
    else
      ACTIVE_RELEASE_DIR="$DATA_ROOT/releases/$RELEASE_ID"
    fi
  fi
  EXTERNAL_GTFS_ARTIFACTS_JSON="${EXTERNAL_GTFS_ARTIFACTS_JSON:-$ACTIVE_RELEASE_DIR/gtfs-artifacts.json}"
fi

if [[ "${READINESS_ONLY:-0}" == "1" ]]; then
  echo "$LOG_PREFIX release=${RELEASE_ID:-legacy} stage=readiness started"
else

if [[ "${SKIP_ACTIVATION:-0}" != "1" && -f "$ACTIVE_RELEASE_DIR/release.json" ]]; then
  echo "$LOG_PREFIX ERROR: immutable incremental release requires candidate assembly and consumer preflight" >&2
  exit 1
fi

if [[ -n "$RELEASE_ID" ]]; then
  if [[ -z "${EXTERNAL_GTFS_ARTIFACTS_JSON:-}" ]]; then
    echo "$LOG_PREFIX ERROR: release-scoped import requires EXTERNAL_GTFS_ARTIFACTS_JSON" >&2
    exit 1
  fi
  python3 "$REPO/scripts/validate_stop_data_provenance.py" \
    --stop-data "$STOP_DATA_PATH" \
    --artifacts "$EXTERNAL_GTFS_ARTIFACTS_JSON" \
    --release-id "$RELEASE_ID"
  GTFS_URL="$(python3 - "$EXTERNAL_GTFS_ARTIFACTS_JSON" <<'PY'
import json
import sys
from pathlib import Path
entry = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")).get("sources", {}).get("germany", {})
path = entry.get("path")
if not path or not Path(path).is_file():
    raise SystemExit("release-scoped Germany GTFS archive is missing")
print(path)
PY
)"
fi

if [[ -z "$AUSTRIAN_GTFS_PATH" && -z "${AUSTRIAN_GTFS_ARTIFACTS_JSON:-}" && -d "$AUSTRIAN_GTFS_DIR" && ! -f "$AUSTRIAN_GTFS_DIR/.env" && ! -f "$AUSTRIAN_GTFS_DIR/artifacts.json" ]]; then
  while IFS= read -r candidate; do
    AUSTRIAN_GTFS_PATH="$candidate"
  done < <(find "$AUSTRIAN_GTFS_DIR" -maxdepth 1 -type f -name '*.zip' -print | sort)
fi

stage_started=$SECONDS
echo "$LOG_PREFIX release=${RELEASE_ID:-legacy} stage=import started at $(date -Is)"
IMPORT_ARGS=(
  --gtfs-url "$GTFS_URL"
  --stop-data "$STOP_DATA_PATH"
  --next "$NEXT_DATABASE_PATH"
  --external-sources "$REPO/config/external-gtfs-sources.json"
  --days "${HALTEWECKER_STATIC_WINDOW_DAYS:-15}"
)
if [[ -n "${HALTEWECKER_AUSTRIAN_WINDOW_START:-}" && -n "${HALTEWECKER_AUSTRIAN_WINDOW_THROUGH:-}" ]]; then
  IMPORT_ARGS+=(--austrian-window-start "$HALTEWECKER_AUSTRIAN_WINDOW_START"
                --austrian-window-through "$HALTEWECKER_AUSTRIAN_WINDOW_THROUGH")
fi
if [[ -n "${STATIC_FALLBACK_SHARD_PROVIDER_IDS:-}" ]]; then
  IMPORT_ARGS+=(--shard-provider-ids "$STATIC_FALLBACK_SHARD_PROVIDER_IDS")
fi
if [[ -n "$RELEASE_ID" ]]; then
  IMPORT_ARGS+=(--release-id "$RELEASE_ID")
fi
if [[ -n "${AUSTRIAN_GTFS_ARTIFACTS_JSON:-}" ]]; then
  IMPORT_ARGS+=(--austrian-gtfs-dir "$AUSTRIAN_GTFS_DIR" --austrian-artifacts "$AUSTRIAN_GTFS_ARTIFACTS_JSON"
                --austrian-sources "$REPO/config/austrian-sources.json")
elif [[ -n "$AUSTRIAN_GTFS_PATH" ]]; then
  IMPORT_ARGS+=(--austrian-gtfs "$AUSTRIAN_GTFS_PATH")
elif [[ -f "$AUSTRIAN_GTFS_DIR/artifacts.json" || ( -d "$AUSTRIAN_GTFS_DIR" && -f "$AUSTRIAN_GTFS_DIR/.env" ) ]]; then
  IMPORT_ARGS+=(--austrian-gtfs-dir "$AUSTRIAN_GTFS_DIR" --austrian-sources "$REPO/config/austrian-sources.json")
fi
EXTERNAL_GTFS_IMPORT_ARGS=()
if ! EXTERNAL_GTFS_IMPORT_MAPPINGS="$(python3 - "${EXTERNAL_GTFS_ARTIFACTS_JSON:-}" "$REPO/config/external-gtfs-sources.json" "$REPO" <<'PY'
import json
import os
import sys
from pathlib import Path

artifact_path = sys.argv[1].strip()
sources_path = Path(sys.argv[2])
repository_root = Path(sys.argv[3])
sources = json.loads(sources_path.read_text(encoding="utf-8"))
enabled = {
    str(source["id"])
    for source in sources
    if source.get("importIntoStaticDepartures") is True
}

if artifact_path:
    payload = json.loads(Path(artifact_path).read_text(encoding="utf-8"))
    external = payload.get("external", {})
    sys.path.insert(0, str(repository_root / "scripts"))
    from release_integrity import unavailable_sources

    skipped = unavailable_sources(sources, external)
    for source_id in sorted(enabled - skipped.keys()):
        entry = external.get(source_id)
        if not isinstance(entry, dict) or not entry.get("path"):
            raise SystemExit(
                f"Static-enabled source is missing from release import plan: {source_id}"
            )
        if source_id == "ireland":
            from ireland_artifact_snapshot import validate_ireland_release_snapshot

            try:
                release_root = os.environ.get("IRELAND_ARTIFACTS_RELEASE_ROOT")
                if not release_root:
                    release_root = str(Path(artifact_path).resolve().parent)
                validate_ireland_release_snapshot(entry, Path(release_root).resolve())
            except ValueError as error:
                raise SystemExit(str(error)) from error
        print(f"{source_id}={entry['path']}")
else:
    for source in sources:
        source_id = str(source.get("id", ""))
        if source_id not in enabled:
            continue
        value = str(
            source.get("localPath") or source.get("url") or source.get("scopedURL") or ""
        ).strip()
        if source_id == "ireland" and source.get("localPath"):
            raise SystemExit(
                "Ireland static import requires a release-scoped artifact manifest"
            )
        if not value:
            raise SystemExit(f"Static-enabled source has no configured input: {source_id}")
        print(f"{source_id}={value}")
PY
)"; then
  echo "$LOG_PREFIX ERROR: incomplete release-scoped static import plan" >&2
  exit 1
fi
while IFS= read -r external_mapping; do
  [[ -n "$external_mapping" ]] || continue
  EXTERNAL_GTFS_IMPORT_ARGS+=(--external-gtfs-url "$external_mapping")
done <<< "$EXTERNAL_GTFS_IMPORT_MAPPINGS"
if [[ ${#EXTERNAL_GTFS_IMPORT_ARGS[@]} -gt 0 ]]; then
  IMPORT_ARGS+=("${EXTERNAL_GTFS_IMPORT_ARGS[@]}")
fi

# Restore the operator secret immediately before the importer so intermediate
# environment setup cannot replace the credential inherited by the child.
export WMATA_API_KEY="$WMATA_OPERATOR_API_KEY"
: "${WMATA_API_KEY:?WMATA_API_KEY is required before static departures importer}"
HALTEWECKER_PIPELINE_OPERATION=static-departures-sqlite-import \
  HALTEWECKER_PIPELINE_STAGE=static-departures-import \
  HALTEWECKER_PIPELINE_RELEASE_ID="${RELEASE_ID:-legacy}" \
  python3 "$REPO/scripts/disk_budget.py" --root "$DATA_ROOT" \
  --minimum-free-gib "${HALTEWECKER_BUILD_MIN_FREE_GIB:-20}" -- \
  python3 -u "$REPO/scripts/import_static_departures_database.py" "${IMPORT_ARGS[@]}"
echo "$LOG_PREFIX release=${RELEASE_ID:-legacy} stage=import duration=$((SECONDS - stage_started))s"

if [[ "${SKIP_ACTIVATION:-0}" == "1" ]]; then
  echo "$LOG_PREFIX release=${RELEASE_ID:-legacy} stage=validation duration=0s (database validation completed by importer)"
  exit 0
fi

echo "$LOG_PREFIX atomic activation started at $(date -Is)"
if [[ -n "$ACTIVE_RELEASE_DIR" ]]; then
  VERSION="$(python3 - "$NEXT_DATABASE_PATH" "$ACTIVE_RELEASE_DIR/departures.sqlite" <<'PY'
import os
import sys
os.replace(sys.argv[1], sys.argv[2])
print("release-updated")
PY
)"
else
  VERSION="$(python3 "$REPO/scripts/swap_static_departures_database.py" --data-root "$DATA_ROOT")"
fi
echo "$LOG_PREFIX activated databaseVersion=$VERSION"
fi

if [[ "$CONTAINER_NAME" == "static-departures-api" ]]; then
  preserve_existing_container
fi

echo "$LOG_PREFIX refreshing static-departures-api container"
if [[ -n "${STATIC_DEPARTURES_IMAGE:-}" ]]; then
  # Activation must run the image that passed candidate and rollback preflight.
  # A distinct project prevents Compose from deleting the renamed rollback container.
  pinned_project="$(printf '%s' "haltewecker-static-${RELEASE_ID//[^a-zA-Z0-9_-]/-}" | tr '[:upper:]' '[:lower:]')"
  docker compose -p "$pinned_project" -f "$REPO/deploy/static-departures.compose.yml" up -d \
    --no-build --pull never --no-deps --force-recreate static-departures-api
  actual_image="$(docker inspect --format '{{.Image}}' "$CONTAINER_NAME")"
  if [[ "$actual_image" != "$STATIC_DEPARTURES_IMAGE" ]]; then
    echo "$LOG_PREFIX ERROR: activated image differs from preflight image" >&2
    exit 1
  fi
else
  docker compose -f "$REPO/deploy/static-departures.compose.yml" up -d --build
fi

HEALTH_TIMEOUT_SECONDS="${HEALTH_TIMEOUT_SECONDS:-45}"
HEALTH_INTERVAL_SECONDS="${HEALTH_INTERVAL_SECONDS:-2}"
deadline=$((SECONDS + HEALTH_TIMEOUT_SECONDS))
HEALTH=""
readiness_started=$SECONDS
until HEALTH="$(docker exec "$CONTAINER_NAME" python3 -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8080/static-departures/health", timeout=5).read().decode())' 2>/dev/null)"; do
  if (( SECONDS >= deadline )); then
    echo "$LOG_PREFIX health check timed out after ${HEALTH_TIMEOUT_SECONDS}s" >&2
    docker logs --tail 80 "$CONTAINER_NAME" >&2 || true
    exit 1
  fi
  sleep "$HEALTH_INTERVAL_SECONDS"
done
echo "$LOG_PREFIX health=$HEALTH"
if [[ -n "$RELEASE_ID" ]]; then
  python3 - "$HEALTH" "$RELEASE_ID" <<'PY'
import json
import sys

payload = json.loads(sys.argv[1])
actual = payload.get("database", {}).get("releaseID", "")
if actual != sys.argv[2]:
    raise SystemExit(f"runtime release mismatch: expected {sys.argv[2]}, got {actual or '<missing>'}")
PY
fi
DEPLOYMENT_ROLLBACK_NEEDED=0
trap - EXIT
echo "$LOG_PREFIX release=${RELEASE_ID:-legacy} stage=readiness duration=$((SECONDS - readiness_started))s"
echo "$LOG_PREFIX completed at $(date -Is)"
