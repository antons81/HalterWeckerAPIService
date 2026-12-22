#!/usr/bin/env bash
set -euo pipefail
export PYTHONUNBUFFERED="${PYTHONUNBUFFERED:-1}"

if [[ "${1:-}" == "--plan-incremental" ]]; then
  shift
  planner_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
  exec python3 -B "$planner_dir/incremental_build_planner.py" --dry-run \
    --minimum-free-gib "${HALTEWECKER_INCREMENTAL_MIN_FREE_GIB:-25}" "$@"
fi

if [[ "${1:-}" == "--reuse-artifacts" ]]; then
  shift
  cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
  exec python3 -B -m scripts.incremental_artifacts \
    --minimum-free-gib "${HALTEWECKER_INCREMENTAL_MIN_FREE_GIB:-25}" "$@"
fi

if [[ "${1:-}" == "--stage-unified-sqlite" ]]; then
  shift
  cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
  exec python3 -B -m scripts.incremental_unified_sqlite \
    --minimum-free-gib "${HALTEWECKER_INCREMENTAL_MIN_FREE_GIB:-25}" "$@"
fi

RUN_MODE="normal"
RESUME_RELEASE_ID=""
NO_ACTIVATE="${HALTEWECKER_NIGHTLY_NO_ACTIVATE:-0}"
EXPLICIT_NO_ACTIVATE=0
INCREMENTAL_NO_ACTIVATE=0
INCREMENTAL_PRODUCTION="${HALTEWECKER_INCREMENTAL_PRODUCTION:-0}"
UNIFIED_SQLITE_PIPELINE=0
LEGACY_FULL=0
INCREMENTAL_PROOF_OVERRIDE="${HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE:-0}"
INCREMENTAL_MIGRATION="${HALTEWECKER_INCREMENTAL_MIGRATION:-0}"
ACTIVATE_EXISTING_RELEASE_ID=""
RAW_SNAPSHOT_MANIFEST="${HALTEWECKER_RAW_SNAPSHOT_MANIFEST:-}"
RAW_SNAPSHOT_MANIFEST_ARG=""
COMMON_SNAPSHOT_FINGERPRINT="${HALTEWECKER_COMMON_SNAPSHOT_FINGERPRINT:-}"
COMMON_SNAPSHOT_FINGERPRINT_ARG=""
TRUSTED_COMMON_STOP_DATA="${HALTEWECKER_TRUSTED_COMMON_STOP_DATA:-}"
TRUSTED_COMMON_STOP_DATA_ARG=""
REUSE_STOP_DATA=0
STOP_DATA_ONLY=0
REUSE_STOP_DATA_REFERENCE=""
REUSED_STOP_DATA_SOURCE=""
REUSED_STOP_DATA_RELEASE_ID=""
REUSED_STOP_DATA_MANIFEST_SHA256=""
REUSED_STOP_DATA_METADATA_SHA256=""

cleanup_failed_no_activate() {
  local status="$?"
  if [[ -n "${EARLY_INCREMENTAL_RESULT_FILE:-}" && -f "$EARLY_INCREMENTAL_RESULT_FILE" &&
        ! -L "$EARLY_INCREMENTAL_RESULT_FILE" && "$(dirname "$EARLY_INCREMENTAL_RESULT_FILE")" == "${DATA_ROOT:-}" ]]; then
    rm -f -- "$EARLY_INCREMENTAL_RESULT_FILE"
  fi
  if [[ "$status" -ne 0 && "${EARLY_INCREMENTAL_CANDIDATE_CREATED:-0}" == "1" &&
        -n "${INCREMENTAL_RELEASE_DIR:-}" && "$INCREMENTAL_RELEASE_DIR" == "$INCREMENTAL_RELEASES_ROOT/$RELEASE_ID" &&
        -d "$INCREMENTAL_RELEASE_DIR" && ! -L "$INCREMENTAL_RELEASE_DIR" ]]; then
    local candidate_real current_real rollback_real rollback_pointer
    candidate_real="$(readlink -f "$INCREMENTAL_RELEASE_DIR" 2>/dev/null || true)"
    current_real="$(readlink -f "$CURRENT_RELEASE" 2>/dev/null || true)"
    rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
    rollback_real="$(readlink -f "$rollback_pointer" 2>/dev/null || true)"
    if [[ -n "$candidate_real" && "$candidate_real" != "$current_real" && "$candidate_real" != "$rollback_real" ]]; then
      rm -rf -- "$INCREMENTAL_RELEASE_DIR"
      DIAGNOSTICS_CLEANUP_ACTIONS="removed failed early incremental candidate=$INCREMENTAL_RELEASE_DIR"
    fi
  fi
  if [[ "$status" -ne 0 && -n "${DIAGNOSTICS_ROOT:-}" && -n "${RELEASE_DIR:-}" ]]; then
    write_pipeline_gtfs_report "$status"
  fi
  if [[ "$status" -ne 0 && "$RUN_MODE" == "normal" && "${RELEASE_DIR_PREEXISTED:-1}" == "0" && "${INCREMENTAL_RELEASE_DIR_PREEXISTED:-1}" == "0" && -n "${RELEASE_DIR:-}" ]]; then
    if [[ ( -n "${INCREMENTAL_RELEASE_DIR:-}" && -f "$INCREMENTAL_RELEASE_DIR/release.json" ) || ( "$NO_ACTIVATE" != "1" && -f "$RELEASE_DIR/release-state.json" ) ]]; then
      # A published candidate can reference this generation's stop-data and
      # fallback database. Preserve the dependency closure for later review.
      DIAGNOSTICS_CLEANUP_ACTIONS="preserved release_dir=$RELEASE_DIR;preserved published_incremental_release=$INCREMENTAL_RELEASE_DIR"
    elif [[ ( "$RELEASE_DIR" == "$RELEASES/$RELEASE_ID" || ( "$REUSE_STOP_DATA" == "1" && "$RELEASE_DIR" == "$RELEASES/.no-activate-${RELEASE_ID}-$$" ) ) && ! -L "$RELEASE_DIR" &&
            "$(readlink -f "$CURRENT_RELEASE" 2>/dev/null || true)" != "$RELEASE_DIR" &&
            "$(readlink -f "$CURRENT" 2>/dev/null || true)" != "$RELEASE_DIR/stop-data" &&
            "$(readlink -f "$DATA_ROOT/rollback" 2>/dev/null || true)" != "$RELEASE_DIR" ]]; then
      # Only unpublished directories belonging to this fresh invocation may
      # be removed. Existing generations and published dependencies survive.
      rm -rf -- "$RELEASE_DIR"
      DIAGNOSTICS_CLEANUP_ACTIONS="removed release_dir=$RELEASE_DIR"
      if [[ "${INCREMENTAL_RELEASE_DIR:-}" == "$INCREMENTAL_RELEASES_ROOT/$RELEASE_ID" && -d "$INCREMENTAL_RELEASE_DIR" && ! -L "$INCREMENTAL_RELEASE_DIR" ]]; then
        rm -rf -- "$INCREMENTAL_RELEASE_DIR"
        DIAGNOSTICS_CLEANUP_ACTIONS+=";removed incremental_release_dir=$INCREMENTAL_RELEASE_DIR"
      fi
    fi
    echo "[Nightly] stage=cleanup status=PASS release=$RELEASE_ID reason=failure" >&2
  fi
  if [[ "$NO_ACTIVATE" == "1" ]] && type log_disk_state >/dev/null 2>&1; then
    log_disk_state "after"
    log_disk_peak
  fi
  if [[ "$NO_ACTIVATE" == "1" ]]; then
    diagnostics_write_report "$status"
  fi
  if [[ "$DIAGNOSTICS_REPLAY" == "1" ]]; then
    cat "$DIAGNOSTICS_LOG" >&3
    cat "$DIAGNOSTICS_STDERR_LOG" >&4
    exec 3>&- 4>&-
  fi
  exit "$status"
}
if [[ "${1:-}" == "--resume" ]]; then
  if [[ "$#" -ne 2 ]]; then
    echo "usage: $0 [--resume RELEASE_ID]" >&2
    exit 64
  fi
  RUN_MODE="resume"
  RESUME_RELEASE_ID="$2"
elif [[ "${1:-}" == "--no-activate" && "$#" -eq 1 ]]; then
  NO_ACTIVATE=1
  EXPLICIT_NO_ACTIVATE=1
elif [[ "${1:-}" == "--no-activate" && "${2:-}" == "--reuse-stop-data" && "$#" -eq 2 ]]; then
  NO_ACTIVATE=1
  EXPLICIT_NO_ACTIVATE=1
  REUSE_STOP_DATA=1
elif [[ "${1:-}" == "--no-activate" && "${2:-}" == "--reuse-stop-data" && "$#" -eq 3 ]]; then
  NO_ACTIVATE=1
  EXPLICIT_NO_ACTIVATE=1
  REUSE_STOP_DATA=1
  REUSE_STOP_DATA_REFERENCE="$3"
elif [[ "${1:-}" == "--incremental-no-activate" ]]; then
  NO_ACTIVATE=1
  EXPLICIT_NO_ACTIVATE=1
  INCREMENTAL_NO_ACTIVATE=1
  UNIFIED_SQLITE_PIPELINE=1
  shift
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --raw-snapshot-manifest|--common-snapshot-fingerprint|--trusted-common-stop-data)
        if [[ "$#" -lt 2 || -z "$2" ]]; then
          echo "[StopData] ERROR: $1 requires a value" >&2
          exit 64
        fi
        case "$1" in
          --raw-snapshot-manifest) RAW_SNAPSHOT_MANIFEST_ARG="$2" ;;
          --common-snapshot-fingerprint) COMMON_SNAPSHOT_FINGERPRINT_ARG="$2" ;;
          --trusted-common-stop-data) TRUSTED_COMMON_STOP_DATA_ARG="$2" ;;
        esac
        shift 2
        ;;
      *)
        echo "usage: $0 [--resume RELEASE_ID|--incremental|--activate-existing-candidate RELEASE_ID|--legacy-full|--stop-data-only|--incremental-no-activate [--raw-snapshot-manifest PATH] [--common-snapshot-fingerprint SHA256] [--trusted-common-stop-data PATH]|--no-activate [--reuse-stop-data [RELEASE_ID]]]" >&2
        exit 64
        ;;
    esac
  done
elif [[ "${1:-}" == "--incremental" && "$#" -eq 1 ]]; then
  UNIFIED_SQLITE_PIPELINE=1
elif [[ "${1:-}" == "--activate-existing-candidate" && "$#" -eq 2 ]]; then
  RUN_MODE="activate-existing"
  ACTIVATE_EXISTING_RELEASE_ID="$2"
  echo "[StopData] ERROR: provider-only candidates are no longer activatable; build a full SQLite candidate" >&2
  exit 64
elif [[ "${1:-}" == "--legacy-full" && "$#" -eq 1 ]]; then
  INCREMENTAL_PRODUCTION=0
  LEGACY_FULL=1
elif [[ "${1:-}" == "--stop-data-only" && "$#" -eq 1 ]]; then
  NO_ACTIVATE=1
  EXPLICIT_NO_ACTIVATE=1
  STOP_DATA_ONLY=1
elif [[ "$#" -ne 0 ]]; then
  echo "usage: $0 [--resume RELEASE_ID|--incremental|--activate-existing-candidate RELEASE_ID|--legacy-full|--stop-data-only|--incremental-no-activate [--raw-snapshot-manifest PATH] [--common-snapshot-fingerprint SHA256] [--trusted-common-stop-data PATH]|--no-activate [--reuse-stop-data [RELEASE_ID]]]" >&2
  exit 64
fi

if [[ "$REUSE_STOP_DATA" == "1" && "$EXPLICIT_NO_ACTIVATE" != "1" ]]; then
  echo "[StopData] ERROR: --reuse-stop-data requires explicit --no-activate" >&2
  exit 64
fi
if [[ "$INCREMENTAL_PROOF_OVERRIDE" != "0" && "$INCREMENTAL_PROOF_OVERRIDE" != "1" ]]; then
  echo "[StopData] ERROR: HALTEWECKER_INCREMENTAL_PROOF_OVERRIDE must be 0 or 1" >&2
  exit 64
fi
if [[ "$INCREMENTAL_PROOF_OVERRIDE" == "1" && "$INCREMENTAL_NO_ACTIVATE" != "1" ]]; then
  echo "[StopData] ERROR: incremental proof override requires --incremental-no-activate" >&2
  exit 64
fi
if [[ "$INCREMENTAL_MIGRATION" != "0" && "$INCREMENTAL_MIGRATION" != "1" ]]; then
  echo "[StopData] ERROR: HALTEWECKER_INCREMENTAL_MIGRATION must be 0 or 1" >&2
  exit 64
fi
if [[ "$INCREMENTAL_MIGRATION" == "1" && ( "$INCREMENTAL_PRODUCTION" != "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" || "$RUN_MODE" != "normal" ) ]]; then
  echo "[StopData] ERROR: migration override requires explicit --incremental activation mode" >&2
  exit 64
fi
if [[ -n "$COMMON_SNAPSHOT_FINGERPRINT_ARG" ]]; then
  COMMON_SNAPSHOT_FINGERPRINT="$COMMON_SNAPSHOT_FINGERPRINT_ARG"
elif [[ -n "${HALTEWECKER_COMMON_SNAPSHOT_FINGERPRINT:-}" ]]; then
  COMMON_SNAPSHOT_FINGERPRINT="$HALTEWECKER_COMMON_SNAPSHOT_FINGERPRINT"
fi
if [[ -n "$TRUSTED_COMMON_STOP_DATA_ARG" ]]; then
  TRUSTED_COMMON_STOP_DATA="$TRUSTED_COMMON_STOP_DATA_ARG"
elif [[ -n "${HALTEWECKER_TRUSTED_COMMON_STOP_DATA:-}" ]]; then
  TRUSTED_COMMON_STOP_DATA="$HALTEWECKER_TRUSTED_COMMON_STOP_DATA"
fi
if [[ -n "$COMMON_SNAPSHOT_FINGERPRINT" || -n "$TRUSTED_COMMON_STOP_DATA" ]]; then
  if [[ "$INCREMENTAL_NO_ACTIVATE" != "1" ]]; then
    echo "[StopData] ERROR: frozen common snapshot options require --incremental-no-activate" >&2
    exit 64
  fi
  if [[ -z "$COMMON_SNAPSHOT_FINGERPRINT" || -z "$TRUSTED_COMMON_STOP_DATA" ]]; then
    echo "[StopData] ERROR: common snapshot fingerprint and trusted stop-data path must be supplied together" >&2
    exit 64
  fi
  if ! [[ "$COMMON_SNAPSHOT_FINGERPRINT" =~ ^[0-9a-fA-F]{64}$ ]]; then
    echo "[StopData] ERROR: common snapshot fingerprint must be a SHA-256 hex digest" >&2
    exit 64
  fi
fi
INCREMENTAL_RUNTIME_PROVIDER_IDS="${HALTEWECKER_RUNTIME_PROVIDER_IDS:-germany}"
if [[ "$INCREMENTAL_PRODUCTION" != "0" && "$INCREMENTAL_PRODUCTION" != "1" ]]; then
  echo "[StopData] ERROR: HALTEWECKER_INCREMENTAL_PRODUCTION must be 0 or 1" >&2
  exit 64
fi
if [[ "$NO_ACTIVATE" == "1" ]]; then
  INCREMENTAL_PRODUCTION=0
fi
if [[ "$RUN_MODE" == "resume" ]]; then
  INCREMENTAL_PRODUCTION=0
fi
if [[ "$RUN_MODE" == "normal" || "$RUN_MODE" == "resume" ]]; then
  if [[ "$NO_ACTIVATE" == "1" || "$LEGACY_FULL" == "1" || "$STOP_DATA_ONLY" == "1" || "$RUN_MODE" == "resume" ]]; then
    INCREMENTAL_PRODUCTION=0
  fi
  if [[ "$LEGACY_FULL" != "1" && "$STOP_DATA_ONLY" != "1" ]]; then
    UNIFIED_SQLITE_PIPELINE=1
  fi
fi

REPO="${REPO:-/srv/haltewecker/pipeline/HalterWeckerAPIService}"
DATA_ROOT="${DATA_ROOT:-/srv/haltewecker/data}"
CACHE_ROOT="${GTFS_CACHE_ROOT:-$DATA_ROOT/cache/gtfs}"
RELEASES="$DATA_ROOT/releases"
if [[ "$RUN_MODE" == "resume" || "$RUN_MODE" == "activate-existing" ]]; then
  TARGET_RELEASE_ID="$RESUME_RELEASE_ID"
  if [[ "$RUN_MODE" == "activate-existing" ]]; then
    TARGET_RELEASE_ID="$ACTIVATE_EXISTING_RELEASE_ID"
  fi
  if ! [[ "$TARGET_RELEASE_ID" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    echo "[StopData] ERROR: invalid release ID: $TARGET_RELEASE_ID" >&2
    exit 64
  fi
  RELEASE_ID="$TARGET_RELEASE_ID"
else
  RELEASE_ID="$(TZ=Europe/Berlin date +%Y%m%dT%H%M%S%Z)-$$"
fi
RELEASE_DIR="$RELEASES/$RELEASE_ID"
RELEASE_DIR_PREEXISTED=0
if [[ -e "$RELEASE_DIR" || -L "$RELEASE_DIR" ]]; then RELEASE_DIR_PREEXISTED=1; fi
INCREMENTAL_RELEASES_ROOT="${HALTEWECKER_INCREMENTAL_RELEASES_ROOT:-$DATA_ROOT/releases/incremental}"
INCREMENTAL_RELEASE_DIR="$INCREMENTAL_RELEASES_ROOT/$RELEASE_ID"
INCREMENTAL_RELEASE_DIR_PREEXISTED=0
if [[ -e "$INCREMENTAL_RELEASE_DIR" || -L "$INCREMENTAL_RELEASE_DIR" ]]; then INCREMENTAL_RELEASE_DIR_PREEXISTED=1; fi
EARLY_INCREMENTAL_CANDIDATE_CREATED=0
EARLY_INCREMENTAL_RESULT_FILE=""
EARLY_SOURCE_FRESHNESS_MANIFEST=""
BUILD_DIR="$RELEASE_DIR/stop-data"
FROZEN_COMMON_STOP_DATA=0
if [[ -n "$TRUSTED_COMMON_STOP_DATA" ]]; then
  FROZEN_COMMON_STOP_DATA=1
  BUILD_DIR="$TRUSTED_COMMON_STOP_DATA"
fi
ARTIFACTS_JSON="$RELEASE_DIR/gtfs-artifacts.json"
CURRENT="$DATA_ROOT/current"
PREVIOUS="$DATA_ROOT/previous/stop-data"
ROLLBACK="$DATA_ROOT/temp/current-rollback/$RELEASE_ID"
CURRENT_RELEASE="$DATA_ROOT/current-release"
STATIC_DEPARTURES_RELEASE="$DATA_ROOT/static-departures-release"
DEPARTURES_CURRENT="$DATA_ROOT/departures-current.sqlite"
PREVIOUS_DEPARTURES_POINTER_PRESENT=0
PREVIOUS_DEPARTURES_POINTER_TARGET=""
PREVIOUS_ROLLBACK_POINTER_PRESENT=0
PREVIOUS_ROLLBACK_POINTER_TARGET=""
PREVIOUS_STATIC_RUNTIME_MODE="legacy"
PREVIOUS_STATIC_PROVIDER_IDS=""
OLD_RELEASE_ID=""
VALIDATED_STATIC_IMAGE=""
VALIDATED_ROUTE_IMAGE=""
ROUTERECALL_ACTIVATION_IMAGE=""
ROUTERECALL_ACTIVATION_CONTAINER_ID=""
ROUTERECALL_ACTIVE_IMAGE=""
ROUTERECALL_ACTIVE_CONTAINER_ID=""
ROUTERECALL_ORIGINAL_SHARED_DATABASE=0
ROUTERECALL_ACTIVE_SHARED_DATABASE=0
ROUTERECALL_DYNAMIC_RELEASE_POINTER=0
ROUTERECALL_ACTIVATION_RELOAD=0
ROUTERECALL_PREVIOUS_CONTAINER_PRESERVED=0
ROUTERECALL_PREVIOUS_CONTAINER_NAME=""
STOP_DATA_LOCK="${STOP_DATA_LOCK:-/run/lock/haltewecker-stop-data.lock}"
STATIC_DEPARTURES_LOCK="${STATIC_DEPARTURES_LOCK:-/run/lock/haltewecker-static-departures.lock}"
STOP_DATA_ENV_FILE="${STOP_DATA_ENV_FILE:-/etc/haltewecker-stop-data.env}"

set -a
source "$STOP_DATA_ENV_FILE"
set +a
INCREMENTAL_PRODUCTION="${HALTEWECKER_INCREMENTAL_PRODUCTION:-$INCREMENTAL_PRODUCTION}"
if [[ "$INCREMENTAL_PRODUCTION" != "0" && "$INCREMENTAL_PRODUCTION" != "1" ]]; then
  echo "[StopData] ERROR: HALTEWECKER_INCREMENTAL_PRODUCTION must be 0 or 1" >&2
  exit 64
fi
if [[ "$NO_ACTIVATE" == "1" || "$RUN_MODE" == "resume" || "$LEGACY_FULL" == "1" || "$STOP_DATA_ONLY" == "1" ]]; then
  INCREMENTAL_PRODUCTION=0
fi
HALTEWECKER_INCREMENTAL_PRODUCTION="$INCREMENTAL_PRODUCTION"
export HALTEWECKER_INCREMENTAL_PRODUCTION

WMATA_ENV_FILE="${WMATA_ENV_FILE:-/srv/haltewecker/secrets/wmata/.env}"
if [[ -f "$WMATA_ENV_FILE" ]]; then
  set -a
  source "$WMATA_ENV_FILE"
  set +a
fi

API_511_ENV_FILE="${API_511_ENV_FILE:-/srv/haltewecker/secrets/usa_511/.env}"
if [[ -f "$API_511_ENV_FILE" ]]; then
  set -a
  source "$API_511_ENV_FILE"
  set +a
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

if [[ -z "$COMMON_SNAPSHOT_FINGERPRINT_ARG" && -n "${HALTEWECKER_COMMON_SNAPSHOT_FINGERPRINT:-}" ]]; then
  COMMON_SNAPSHOT_FINGERPRINT="$HALTEWECKER_COMMON_SNAPSHOT_FINGERPRINT"
fi
if [[ -z "$TRUSTED_COMMON_STOP_DATA_ARG" && -n "${HALTEWECKER_TRUSTED_COMMON_STOP_DATA:-}" ]]; then
  TRUSTED_COMMON_STOP_DATA="$HALTEWECKER_TRUSTED_COMMON_STOP_DATA"
fi
if [[ -n "$COMMON_SNAPSHOT_FINGERPRINT" || -n "$TRUSTED_COMMON_STOP_DATA" ]]; then
  if [[ "$INCREMENTAL_NO_ACTIVATE" != "1" ]]; then
    echo "[StopData] ERROR: frozen common snapshot options require --incremental-no-activate" >&2
    exit 64
  fi
  if [[ -z "$COMMON_SNAPSHOT_FINGERPRINT" || -z "$TRUSTED_COMMON_STOP_DATA" ]]; then
    echo "[StopData] ERROR: common snapshot fingerprint and trusted stop-data path must be supplied together" >&2
    exit 64
  fi
  if ! [[ "$COMMON_SNAPSHOT_FINGERPRINT" =~ ^[0-9a-fA-F]{64}$ ]]; then
    echo "[StopData] ERROR: common snapshot fingerprint must be a SHA-256 hex digest" >&2
    exit 64
  fi
fi

if [[ -n "$RAW_SNAPSHOT_MANIFEST_ARG" ]]; then
  RAW_SNAPSHOT_MANIFEST="$RAW_SNAPSHOT_MANIFEST_ARG"
fi
if [[ -n "$RAW_SNAPSHOT_MANIFEST" ]]; then
  if [[ ! -f "$RAW_SNAPSHOT_MANIFEST" ]]; then
    echo "[Nightly] ERROR: raw snapshot manifest is missing: $RAW_SNAPSHOT_MANIFEST" >&2
    exit 64
  fi
  export HALTEWECKER_RAW_SNAPSHOT_MANIFEST="$RAW_SNAPSHOT_MANIFEST"
  echo "[Nightly] stage=raw-snapshot status=PINNED manifest=$RAW_SNAPSHOT_MANIFEST"
fi

if [[ -n "$TRUSTED_COMMON_STOP_DATA" ]]; then
  FROZEN_COMMON_STOP_DATA=1
  BUILD_DIR="$TRUSTED_COMMON_STOP_DATA"
fi

# Incremental operation scope stays limited to the approved providers; the
# transformed build cache can cover additional registry providers safely.
# Every configured provider is still imported into the single full SQLite DB.
if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  expected_incremental_providers="ttc-surface,ttc-subway,norway,sweden,poland-warsaw,poland-wkd,511-bay-area,australia-translink-seq,australia-transport-nsw,cta-chicago,mbta-boston,stm-montreal"
  expected_external_cache_providers="$expected_incremental_providers,finland-hsl,king-county-metro,mta-ny-nyct-bus,translink,wmata-bus"
  configured_incremental_providers="${HALTEWECKER_INCREMENTAL_PROVIDER_IDS-$expected_incremental_providers}"
  # Older installed units still pass the former exact list. Never forward Israel to the build.
  if [[ "$configured_incremental_providers" != "$expected_incremental_providers" &&
        "$configured_incremental_providers" != "israel-mot,$expected_incremental_providers" ]]; then
    echo "[StopData] ERROR: incremental cache allowlist must match the 12 approved providers" >&2
    exit 64
  fi
  HALTEWECKER_INCREMENTAL_PROVIDER_IDS="$expected_incremental_providers"
  BUILD_PROVIDER_IDS="$expected_incremental_providers"
  export HALTEWECKER_INCREMENTAL_PROVIDER_IDS
  export HALTEWECKER_EXTERNAL_BUILD_CACHE=1
  export HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE=1
  export HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT="$CACHE_ROOT/external-build"
  HALTEWECKER_RUNTIME_PROVIDER_IDS=""
  export HALTEWECKER_RUNTIME_PROVIDER_IDS
  export HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS="$expected_external_cache_providers"
  export HALTEWECKER_EXTERNAL_DEPARTURES_V3_PROVIDERS=""
  export HALTEWECKER_EXTERNAL_DEPARTURE_CACHE=0
  export HALTEWECKER_EXTERNAL_DEPARTURE_CACHE_PROVIDERS=""
  export HALTEWECKER_PERSISTENT_NORMALIZED_PROVIDER_ARTIFACT=1
  export HALTEWECKER_PROVIDER_ARTIFACT_ROOT="${HALTEWECKER_PROVIDER_ARTIFACT_ROOT:-$DATA_ROOT/provider-artifacts}"
  export HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT="${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-$HALTEWECKER_PROVIDER_ARTIFACT_ROOT/normalized}"
  export HALTEWECKER_STATIC_DEPARTURES_NORMALIZED_PROVIDER_ARTIFACT=0
  if [[ -n "$RAW_SNAPSHOT_MANIFEST" ]]; then
    export HALTEWECKER_EXTERNAL_BUILD_CACHE_EXACT_ONLY=1
  fi
  echo "[Nightly] stage=cache-policy mode=full-sqlite incrementalProviders=$HALTEWECKER_INCREMENTAL_PROVIDER_IDS runtimeProviders=none duplicateDepartureCache=disabled cacheProviders=$HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS cacheRoot=$HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT normalizedCacheRoot=$HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT"
fi

SYSTEMCTL_BIN="${SYSTEMCTL_BIN:-systemctl}"
SUDO_BIN="${SUDO_BIN:-sudo}"
STATIC_DEPARTURES_SERVICE="${STATIC_DEPARTURES_SERVICE:-haltewecker-static-departures.service}"
FLOCK_BIN="${FLOCK_BIN:-flock}"
AUSTRIAN_DATA_ROOT="${AUSTRIAN_DATA_ROOT:-$DATA_ROOT/austria}"
MVO_ENV_FILE="${MVO_ENV_FILE:-$AUSTRIAN_DATA_ROOT/.env}"
STATIC_DEPARTURES_PIPELINE="${STATIC_DEPARTURES_PIPELINE:-$REPO/scripts/run_static_departures_pipeline.sh}"
RELEASE_STATE_SCRIPT="$REPO/scripts/release_state.py"
CUSTOM_ARTIFACTS_JSON="$RELEASE_DIR/custom-gtfs-artifacts.json"

DIAGNOSTICS_ROOT="${HALTEWECKER_PIPELINE_DIAGNOSTICS_ROOT:-$DATA_ROOT/pipeline-diagnostics}"
if [[ -n "${HALTEWECKER_DIAGNOSTICS_RUN_KIND:-}" ]]; then
  DIAGNOSTICS_RUN_KIND="$HALTEWECKER_DIAGNOSTICS_RUN_KIND"
elif [[ "$STOP_DATA_ONLY" == "1" ]]; then
  DIAGNOSTICS_RUN_KIND="stop-data-only"
elif [[ "$REUSE_STOP_DATA" == "1" ]]; then
  DIAGNOSTICS_RUN_KIND="cold-reuse"
elif [[ "$INCREMENTAL_NO_ACTIVATE" == "1" ]]; then
  DIAGNOSTICS_RUN_KIND="incremental-no-activate"
elif [[ "$NO_ACTIVATE" == "1" ]]; then
  DIAGNOSTICS_RUN_KIND="no-activate"
else
  DIAGNOSTICS_RUN_KIND="production"
fi
DIAGNOSTICS_INVOCATION_TOKEN="$(date -u +%Y%m%dT%H%M%SZ)-$$"
DIAGNOSTICS_RUN_ID="${HALTEWECKER_RUN_ID:-${DIAGNOSTICS_RUN_KIND}-${DIAGNOSTICS_INVOCATION_TOKEN}}"
DIAGNOSTICS_LOG="$DIAGNOSTICS_ROOT/$DIAGNOSTICS_RUN_ID.log"
DIAGNOSTICS_STDERR_LOG="$DIAGNOSTICS_ROOT/$DIAGNOSTICS_RUN_ID.stderr.log"
DIAGNOSTICS_REPORT="$DIAGNOSTICS_ROOT/$DIAGNOSTICS_RUN_ID.report"
DIAGNOSTICS_STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
DIAGNOSTICS_SIGNAL=""
DIAGNOSTICS_CURRENT_STAGE="initialization"
DIAGNOSTICS_STAGE_STARTED=$SECONDS
DIAGNOSTICS_STAGE_TIMES=""
DIAGNOSTICS_CLEANUP_ACTIONS="none"
DIAGNOSTICS_BUILD_FINGERPRINT=""
DIAGNOSTICS_FINGERPRINT_VERSION="unknown"
DIAGNOSTICS_DISK_BEFORE_KB=""
DIAGNOSTICS_DISK_AFTER_KB=""
DIAGNOSTICS_MIN_FREE_KB=""
DIAGNOSTICS_STAGING_PATH=""
DIAGNOSTICS_PUBLISHED_PATH=""
DIAGNOSTICS_PUBLICATION_TRANSITION_MS=""
BUILD_FINGERPRINT=""
DIAGNOSTICS_REPLAY=0

if [[ "$NO_ACTIVATE" == "1" ]]; then
  mkdir -p "$DIAGNOSTICS_ROOT"
  if [[ "${HALTEWECKER_DIAGNOSTICS_DISABLE_TEE:-0}" == "1" ]]; then
    exec 3>&1 4>&2
    exec >>"$DIAGNOSTICS_LOG" 2>>"$DIAGNOSTICS_STDERR_LOG"
    DIAGNOSTICS_REPLAY=1
  else
    exec > >(tee -a "$DIAGNOSTICS_LOG")
    exec 2> >(tee -a "$DIAGNOSTICS_STDERR_LOG" >&2)
  fi
fi

diagnostics_set_stage() {
  DIAGNOSTICS_STAGE_TIMES+=" $DIAGNOSTICS_CURRENT_STAGE=$((SECONDS - DIAGNOSTICS_STAGE_STARTED))"
  DIAGNOSTICS_STAGE_STARTED=$SECONDS
  DIAGNOSTICS_CURRENT_STAGE="$1"
}

write_pipeline_gtfs_report() {
  local status="$1"
  diagnostics_set_stage "$DIAGNOSTICS_CURRENT_STAGE"
  if ! python3 -B "$REPO/scripts/gtfs_failure_report.py" \
    "$DIAGNOSTICS_ROOT/failures" "$RELEASE_DIR" "$DATA_ROOT" "$REPO" \
    "$DIAGNOSTICS_CURRENT_STAGE" "$status" "$DIAGNOSTICS_STAGE_TIMES"; then
    echo "[Nightly] stage=gtfs-report status=FAIL" >&2
  fi
}

diagnostics_refresh_fingerprint() {
  DIAGNOSTICS_FINGERPRINT_VERSION="$(sed -n 's/^STOP_DATA_BUILD_FINGERPRINT_VERSION = //p' "$REPO/scripts/build_fingerprint.py" | tr -d '[:space:]' || true)"
  DIAGNOSTICS_FINGERPRINT_VERSION="${DIAGNOSTICS_FINGERPRINT_VERSION:-unknown}"
  DIAGNOSTICS_BUILD_FINGERPRINT="$(python3 "$REPO/scripts/build_fingerprint.py" --repository "$REPO" 2>/dev/null || true)"
  BUILD_FINGERPRINT="$DIAGNOSTICS_BUILD_FINGERPRINT"
}

diagnostics_write_report() {
  local status="$1"
  local result="PASS"
  local ended_at
  local disk_after_kb
  local generation_size_kb
  local last_stage_line
  local last_provider
  local last_provider_stage
  local publication_line

  if [[ "$status" -ne 0 ]]; then
    result="FAIL"
  fi
  ended_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  disk_after_kb="$(df -Pk "$DATA_ROOT" 2>/dev/null | awk 'NR == 2 { print $4; exit }' || true)"
  DIAGNOSTICS_DISK_AFTER_KB="${disk_after_kb:-}"
  generation_size_kb="$(du -skL "${RELEASE_DIR:-}" 2>/dev/null | awk '{ print $1; exit }' || true)"
  generation_size_kb="${generation_size_kb:-0}"
  last_stage_line="$(grep -E 'stage=[^ ]+' "$DIAGNOSTICS_LOG" 2>/dev/null | tail -n 1 || true)"
  last_provider="$(printf '%s\n' "$last_stage_line" | sed -n 's/.*source=\([^ ]*\).*/\1/p')"
  last_provider_stage="$(printf '%s\n' "$last_stage_line" | sed -n 's/.*stage=\([^ ]*\).*/\1/p')"
  publication_line="$(grep -E 'stage=release-publication status=PASS' "$DIAGNOSTICS_LOG" 2>/dev/null | tail -n 1 || true)"
  DIAGNOSTICS_STAGING_PATH="$(printf '%s\n' "$publication_line" | sed -n 's/.*staging_path=\([^ ]*\).*/\1/p')"
  DIAGNOSTICS_PUBLISHED_PATH="$(printf '%s\n' "$publication_line" | sed -n 's/.*published_path=\([^ ]*\) transition_ms=.*/\1/p')"
  DIAGNOSTICS_PUBLICATION_TRANSITION_MS="$(printf '%s\n' "$publication_line" | sed -n 's/.*transition_ms=\([^ ]*\).*/\1/p')"

  {
    printf 'status=%s\n' "$result"
    printf 'exit_code=%s\n' "$status"
    printf 'signal=%s\n' "${DIAGNOSTICS_SIGNAL:-none}"
    printf 'run_id=%s\n' "$DIAGNOSTICS_RUN_ID"
    printf 'run_kind=%s\n' "$DIAGNOSTICS_RUN_KIND"
    printf 'release_id=%s\n' "${RELEASE_ID:-unknown}"
    printf 'git_sha=%s\n' "$(git -C "$REPO" rev-parse HEAD 2>/dev/null || echo unknown)"
    printf 'fingerprint_version=%s\n' "$DIAGNOSTICS_FINGERPRINT_VERSION"
    printf 'build_fingerprint=%s\n' "${DIAGNOSTICS_BUILD_FINGERPRINT:-unknown}"
    printf 'started_at=%s\n' "$DIAGNOSTICS_STARTED_AT"
    printf 'ended_at=%s\n' "$ended_at"
    printf 'current_stage=%s\n' "$DIAGNOSTICS_CURRENT_STAGE"
    printf 'last_provider=%s\n' "${last_provider:-unknown}"
    printf 'last_provider_stage=%s\n' "${last_provider_stage:-unknown}"
    printf 'staging_path=%s\n' "${DIAGNOSTICS_STAGING_PATH:-unknown}"
    printf 'published_path=%s\n' "${DIAGNOSTICS_PUBLISHED_PATH:-unknown}"
    printf 'publication_transition_ms=%s\n' "${DIAGNOSTICS_PUBLICATION_TRANSITION_MS:-unknown}"
    printf 'disk_before_free_kb=%s\n' "${DIAGNOSTICS_DISK_BEFORE_KB:-unknown}"
    printf 'disk_min_free_kb=%s\n' "${DIAGNOSTICS_MIN_FREE_KB:-unknown}"
    printf 'disk_after_free_kb=%s\n' "${DIAGNOSTICS_DISK_AFTER_KB:-unknown}"
    printf 'generation_size_at_exit_kb=%s\n' "$generation_size_kb"
    printf 'cleanup_actions=%s\n' "$DIAGNOSTICS_CLEANUP_ACTIONS"
    printf 'stdout_log=%s\n' "$DIAGNOSTICS_LOG"
    printf 'stderr_log=%s\n' "$DIAGNOSTICS_STDERR_LOG"
    printf 'last_stage_line=%s\n' "$last_stage_line"
  } > "$DIAGNOSTICS_REPORT"
}

if [[ "$NO_ACTIVATE" == "1" || "$RUN_MODE" == "normal" || "$RUN_MODE" == "resume" ]]; then
  trap cleanup_failed_no_activate EXIT
  trap 'DIAGNOSTICS_SIGNAL=SIGINT; exit 130' INT
  trap 'DIAGNOSTICS_SIGNAL=SIGTERM; exit 143' TERM
  trap 'DIAGNOSTICS_SIGNAL=SIGHUP; exit 129' HUP
fi

resolve_reused_stop_data() {
  local resolved_source
  local resolved_releases_root
  local relative_source
  local source_release_dir
  local source_metadata

  if [[ "$RUN_MODE" != "normal" ]]; then
    echo "[StopData] ERROR: --reuse-stop-data is only supported for a new no-activate run" >&2
    return 1
  fi
  if [[ -n "$REUSE_STOP_DATA_REFERENCE" ]]; then
    if ! [[ "$REUSE_STOP_DATA_REFERENCE" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
      echo "[StopData] ERROR: invalid reuse generation ID: $REUSE_STOP_DATA_REFERENCE" >&2
      return 1
    fi
    source_release_dir="$RELEASES/$REUSE_STOP_DATA_REFERENCE"
    resolved_source="$(readlink -f "$source_release_dir/stop-data" || true)"
    if [[ ! -d "$resolved_source" ]]; then
      echo "[StopData] ERROR: reuse generation is missing or broken: $REUSE_STOP_DATA_REFERENCE" >&2
      return 1
    fi
  else
    if [[ ! -L "$CURRENT" ]]; then
      echo "[StopData] ERROR: reuse source must be an explicit current release symlink: $CURRENT" >&2
      return 1
    fi
    resolved_source="$(readlink -f "$CURRENT" || true)"
    if [[ ! -d "$resolved_source" ]]; then
      echo "[StopData] ERROR: reuse source is missing or broken: $CURRENT" >&2
      return 1
    fi
  fi
  resolved_releases_root="$(readlink -f "$RELEASES")"
  relative_source="${resolved_source#"$resolved_releases_root/"}"
  if [[ "$relative_source" == "$resolved_source" || "$relative_source" != */stop-data || "${relative_source%/stop-data}" == */* ]]; then
    echo "[StopData] ERROR: reuse source is not a direct published release stop-data path: $resolved_source" >&2
    return 1
  fi
  REUSED_STOP_DATA_RELEASE_ID="${relative_source%/stop-data}"
  source_release_dir="$RELEASES/$REUSED_STOP_DATA_RELEASE_ID"
  if [[ "$(readlink -f "$source_release_dir/stop-data")" != "$resolved_source" ]]; then
    echo "[StopData] ERROR: reuse source does not match its published release path" >&2
    return 1
  fi
  source_metadata="$source_release_dir/release-metadata.json"
  if [[ ! -f "$source_metadata" ]]; then
    echo "[StopData] ERROR: reuse source metadata is missing: $source_metadata" >&2
    return 1
  fi

  BUILD_FINGERPRINT="$(python3 "$REPO/scripts/build_fingerprint.py" --repository "$REPO")"
  if ! python3 - "$resolved_source" "$REUSED_STOP_DATA_RELEASE_ID" "$source_metadata" "$BUILD_FINGERPRINT" <<'PY'
import json
import stat
import sys
from pathlib import Path

stop_data = Path(sys.argv[1])
release_id = sys.argv[2]
metadata_path = Path(sys.argv[3])
build_fingerprint = sys.argv[4]
required_directories = (
    "stops", "routes", "departures", "trips", "transit", "radar",
    "swiss-static", "provenance",
)
required_files = (
    "manifest.json", "transit-radar-cities.json",
    "swiss-static/manifest.json", "provenance/input-artifacts.json",
)
for relative in required_directories:
    if not (stop_data / relative).is_dir():
        raise SystemExit(f"reuse stop-data directory is missing: {stop_data / relative}")
for relative in required_files:
    path = stop_data / relative
    if not path.is_file() or path.stat().st_size == 0:
        raise SystemExit(f"reuse stop-data artifact is missing or empty: {path}")

def read_object(path: Path) -> dict[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SystemExit(f"reuse stop-data JSON is invalid: {path}: {type(error).__name__}") from error
    if not isinstance(payload, dict):
        raise SystemExit(f"reuse stop-data JSON is not an object: {path}")
    return payload

manifest = read_object(stop_data / "manifest.json")
if manifest.get("releaseID") != release_id:
    raise SystemExit(
        f"reuse stop-data release mismatch: expected {release_id}, got {manifest.get('releaseID', '<missing>')}"
    )
cities = manifest.get("cities")
if not isinstance(cities, list) or not cities:
    raise SystemExit("reuse stop-data manifest has no cities")
for city in cities:
    if not isinstance(city, dict) or not isinstance(city.get("url"), str):
        raise SystemExit("reuse stop-data manifest contains an invalid city entry")
    package = stop_data / str(city["url"])
    if not package.is_file() or package.stat().st_size == 0:
        raise SystemExit(f"reuse stop-data city package is missing or empty: {package}")

metadata = read_object(metadata_path)
if metadata.get("releaseID") != release_id:
    raise SystemExit("reuse stop-data release metadata ID does not match source generation")
if metadata.get("buildFingerprint") != build_fingerprint:
    raise SystemExit("reuse stop-data build fingerprint is incompatible with current pipeline")
if not isinstance(manifest.get("sourceArtifacts"), dict):
    raise SystemExit("reuse stop-data manifest has no sourceArtifacts provenance")
PY
  then
    return 1
  fi

  REUSED_STOP_DATA_SOURCE="$source_release_dir/stop-data"
  REUSED_STOP_DATA_MANIFEST_SHA256="$(sha256sum "$REUSED_STOP_DATA_SOURCE/manifest.json" | awk '{print $1}')"
  REUSED_STOP_DATA_METADATA_SHA256="$(sha256sum "$source_metadata" | awk '{print $1}')"

  RELEASE_ID="$REUSED_STOP_DATA_RELEASE_ID"
  RELEASE_DIR="$RELEASES/.no-activate-${RELEASE_ID}-$$"
  INCREMENTAL_RELEASES_ROOT="${HALTEWECKER_INCREMENTAL_RELEASES_ROOT:-$DATA_ROOT/releases/incremental}/reuse-$$"
  INCREMENTAL_RELEASE_DIR="$INCREMENTAL_RELEASES_ROOT/$RELEASE_ID"
  RELEASE_DIR_PREEXISTED=0
  INCREMENTAL_RELEASE_DIR_PREEXISTED=0
  if [[ -e "$RELEASE_DIR" || -L "$RELEASE_DIR" ]]; then RELEASE_DIR_PREEXISTED=1; fi
  if [[ -e "$INCREMENTAL_RELEASE_DIR" || -L "$INCREMENTAL_RELEASE_DIR" ]]; then INCREMENTAL_RELEASE_DIR_PREEXISTED=1; fi
  if [[ "$RELEASE_DIR_PREEXISTED" == "1" || "$INCREMENTAL_RELEASE_DIR_PREEXISTED" == "1" ]]; then
    echo "[Nightly] ERROR: reuse workspace already exists" >&2
    return 1
  fi
  BUILD_DIR="$REUSED_STOP_DATA_SOURCE"
  ARTIFACTS_JSON="$RELEASE_DIR/gtfs-artifacts.json"
  CUSTOM_ARTIFACTS_JSON="$RELEASE_DIR/custom-gtfs-artifacts.json"
  mkdir -p "$RELEASE_DIR"
  cp -p "$source_release_dir/gtfs-artifacts.json" "$ARTIFACTS_JSON"
  cp -p "$source_release_dir/custom-gtfs-artifacts.json" "$CUSTOM_ARTIFACTS_JSON"
  if [[ -f "$source_release_dir/austrian-artifacts.json" ]]; then
    cp -p "$source_release_dir/austrian-artifacts.json" "$RELEASE_DIR/austrian-artifacts.json"
  fi
  echo "[Nightly] stage=stop-data-reuse status=PASS release=$RELEASE_ID source=$REUSED_STOP_DATA_SOURCE manifest_sha256=$REUSED_STOP_DATA_MANIFEST_SHA256"
}

verify_reused_stop_data_unchanged() {
  local current_source
  local current_manifest_sha256
  local current_metadata_sha256
  current_manifest_sha256="$(sha256sum "$REUSED_STOP_DATA_SOURCE/manifest.json" | awk '{print $1}')"
  current_metadata_sha256="$(sha256sum "${REUSED_STOP_DATA_SOURCE%/stop-data}/release-metadata.json" | awk '{print $1}')"
  if [[ -z "$REUSE_STOP_DATA_REFERENCE" ]]; then
    current_source="$(readlink -f "$CURRENT")"
  else
    current_source="$(readlink -f "$REUSED_STOP_DATA_SOURCE")"
  fi
  if [[ "$current_source" != "$(readlink -f "$REUSED_STOP_DATA_SOURCE")" || "$current_manifest_sha256" != "$REUSED_STOP_DATA_MANIFEST_SHA256" || "$current_metadata_sha256" != "$REUSED_STOP_DATA_METADATA_SHA256" ]]; then
    echo "[StopData] ERROR: reused stop-data generation changed during run" >&2
    return 1
  fi
  echo "[Nightly] stage=stop-data-reuse status=UNCHANGED release=$RELEASE_ID source=$REUSED_STOP_DATA_SOURCE"
}

if [[ "$REUSE_STOP_DATA" == "1" ]]; then
  resolve_reused_stop_data
fi

mkdir -p "$(dirname "$STOP_DATA_LOCK")"
exec 9>"$STOP_DATA_LOCK"
if ! "$FLOCK_BIN" -n 9; then
  echo "[StopData] another stop-data publication is already running" >&2
  exit 1
fi
mkdir -p "$(dirname "$STATIC_DEPARTURES_LOCK")"
exec 10>"$STATIC_DEPARTURES_LOCK"
if ! "$FLOCK_BIN" -n 10; then
  echo "[StopData] static-departures lock is held by another job" >&2
  exit 1
fi

if [[ "$RUN_MODE" == "normal" && "$NO_ACTIVATE" != "1" && "$INCREMENTAL_PRODUCTION" == "1" && "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  HALTEWECKER_VBB_REFRESH_LOCK="${HALTEWECKER_VBB_REFRESH_LOCK:-/run/lock/haltewecker-vbb-refresh.lock}"
  mkdir -p "$(dirname "$HALTEWECKER_VBB_REFRESH_LOCK")"
  exec 11>"$HALTEWECKER_VBB_REFRESH_LOCK"
  if ! "$FLOCK_BIN" -n 11; then
    echo "[StopData] VBB refresh lock is held by another job" >&2
    exit 1
  fi
  export STOP_DATA_LOCK STATIC_DEPARTURES_LOCK HALTEWECKER_VBB_REFRESH_LOCK
  export HALTEWECKER_INCREMENTAL_INHERITED_LOCK_FDS=9,10,11
fi

# Invalidate the standalone static-departures handoff before starting a new
# stop-data build. A failed build must never leave the previous release eligible
# for the downstream nightly static-departures timer. Resume preserves the
# existing handoff until activation-state inspection has completed.
if [[ "$RUN_MODE" == "normal" && "$NO_ACTIVATE" != "1" ]]; then
  rm -f "$STATIC_DEPARTURES_RELEASE"
fi

run_systemctl() {
  "$SUDO_BIN" -n "$SYSTEMCTL_BIN" "$@"
}

static_departures_supports_wait() {
  "$SYSTEMCTL_BIN" start --help 2>&1 | grep -q -- '--wait'
}

published_release_version() {
  python3 - "$CURRENT/manifest.json" <<'PY'
import json
import sys

manifest = json.load(open(sys.argv[1], encoding="utf-8"))
version = manifest.get("version")
if not isinstance(version, str) or not version:
    raise SystemExit("Published manifest does not contain a version.")
print(version)
PY
}

elapsed_seconds() {
  echo "$((SECONDS - $1))s"
}

replace_link() {
  local link="$1"
  local target="$2"
  local temporary="${link}.next"
  rm -f "$temporary"
  ln -s "$target" "$temporary"
  python3 - "$temporary" "$link" <<'PY'
import os
import sys

os.replace(sys.argv[1], sys.argv[2])
PY
}

persist_release_stage() {
  local completed_stage="$1"
  local -a command=(python3 "$RELEASE_STATE_SCRIPT" write-state
    --release-dir "$RELEASE_DIR"
    --release-id "$RELEASE_ID"
    --completed-stage "$completed_stage"
    --build-fingerprint "$BUILD_FINGERPRINT")
  if [[ "$completed_stage" == "static-departures" && "${HALTEWECKER_INCREMENTAL_BASELINE_BOOTSTRAP:-0}" == "1" ]]; then
    echo "[StopData] release=$RELEASE_ID baseline-bootstrap=skipped reason=published-source-checksums"
  fi
  "${command[@]}" || return $?
  echo "[StopData] release=$RELEASE_ID state completedStage=$completed_stage persisted"
}

inspect_resume() {
  local resume_info
  BUILD_FINGERPRINT="$(python3 "$REPO/scripts/build_fingerprint.py" --repository "$REPO")"
  if ! resume_info="$(python3 "$RELEASE_STATE_SCRIPT" inspect-resume \
    --releases-root "$RELEASES" \
    --release-id "$RELEASE_ID" \
    --repository "$REPO" \
    --current-fingerprint "$BUILD_FINGERPRINT" \
    --current "$CURRENT" \
    --current-release "$CURRENT_RELEASE" \
    --static-departures-release "$STATIC_DEPARTURES_RELEASE" \
    --departures-current "$DEPARTURES_CURRENT" \
    --previous "$PREVIOUS" \
    --format tsv)"; then
    return 1
  fi
  IFS=$'\t' read -r RESUME_STATUS RESUME_COMPLETED_STAGE RESUME_NEXT_STAGE <<<"$resume_info"
  echo "[StopData] release=$RELEASE_ID resume=true completedStage=$RESUME_COMPLETED_STAGE nextStage=$RESUME_NEXT_STAGE status=$RESUME_STATUS"
}

prepare_runtime() {
  echo "[StopData] release=$RELEASE_ID preparing candidate runtime readiness"
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    echo "[StopData] release=$RELEASE_ID candidate runtime was validated against departures.sqlite; no second import"
    return 0
  fi
  if ! READINESS_ONLY=1 \
    RELEASE_ID="$RELEASE_ID" \
    EXTERNAL_GTFS_ARTIFACTS_JSON="$ARTIFACTS_JSON" \
    STATIC_DEPARTURES_CONTAINER_NAME="static-departures-api-$RELEASE_ID" \
    DEPARTURES_DATABASE="/data/releases/$RELEASE_ID/departures.sqlite" \
    STATIC_DATA_ROOT="/data/releases/$RELEASE_ID/stop-data" \
    HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE=legacy \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=0 \
    "$STATIC_DEPARTURES_PIPELINE"; then
    echo "[StopData] ERROR: release=$RELEASE_ID runtime readiness failed" >&2
    return 1
  fi
}

activate_runtime() {
  echo "[StopData] release=$RELEASE_ID activating canonical runtime"
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    local static_image_ref
    local static_image_id
    static_image_ref="$(docker inspect --format '{{.Config.Image}}' static-departures-api)" || return 1
    static_image_id="$(docker inspect --format '{{.Image}}' static-departures-api)" || return 1
    if [[ -z "$static_image_ref" || -z "$static_image_id" ]] || \
       [[ "$(docker image inspect --format '{{.Id}}' "$static_image_ref")" != "$static_image_id" ]]; then
      echo "[StopData] ERROR: cannot pin the validated static API image by its current tag and digest" >&2
      return 1
    fi
    if ! STATIC_DEPARTURES_IMAGE="$static_image_ref" \
      STATIC_DEPARTURES_EXPECTED_IMAGE="$static_image_id" \
      HALTEWECKER_RUNTIME_PROVIDER_IDS="" \
      HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE=legacy \
      HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RUNTIME=0 \
      HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME=0 \
      HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=0 \
      HALTEWECKER_STATIC_DEPARTURES_HYBRID_PROVIDERS="" \
      HALTEWECKER_STATIC_DEPARTURES_HYBRID_RELEASE_POINTER="" \
      HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS="" \
      HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RELEASE_POINTER="/data/current-release" \
      DEPARTURES_DATABASE="/data/current-release/departures.sqlite" \
      STATIC_DATA_ROOT="/data/current-release/stop-data" \
      READINESS_ONLY=1 RELEASE_ID="$RELEASE_ID" \
      "$STATIC_DEPARTURES_PIPELINE"; then
      echo "[StopData] ERROR: release=$RELEASE_ID shared SQLite runtime activation failed" >&2
      return 1
    fi
    echo "[StopData] release=$RELEASE_ID static departures synchronized to the shared SQLite"
    return 0
  fi
  if ! READINESS_ONLY=1 \
    RELEASE_ID="$RELEASE_ID" \
    EXTERNAL_GTFS_ARTIFACTS_JSON="$ARTIFACTS_JSON" \
    HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE=legacy \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=0 \
    "$STATIC_DEPARTURES_PIPELINE"; then
    echo "[StopData] ERROR: release=$RELEASE_ID canonical runtime readiness failed" >&2
    return 1
  fi
  echo "[StopData] release=$RELEASE_ID static departures synchronized"
}

validate_incremental_candidate() {
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    python3 - "$INCREMENTAL_RELEASE_DIR/release.json" "$BUILD_PROVIDER_IDS" "$HALTEWECKER_RUNTIME_PROVIDER_IDS" "$REPO" <<'PY'
import json
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
sys.path.insert(0, sys.argv[4])
from services.release_activation_requirements import validate_provider_contract
from scripts.provider_artifact_capabilities import provider_capability, SHARD_RUNTIME
providers = tuple(value for value in sys.argv[2].split(",") if value)
runtime = tuple(value for value in sys.argv[3].split(",") if value)
supported = tuple(value for value in runtime if provider_capability(Path(sys.argv[4]), value, SHARD_RUNTIME))
validate_provider_contract(providers, runtime, supported)
actual = tuple((payload.get("providers") or {}).keys())
validate_provider_contract(actual, runtime, supported)
if set(actual) != set(runtime):
    raise SystemExit("dry-run candidate does not contain exactly the configured runtime providers")
if "germany" not in actual:
    raise SystemExit("mandatory production provider germany is missing")
print(
    "[Nightly] stage=incremental-candidate-validation status=PASS "
    f"release={payload.get('releaseID', '')} providers={len(providers)} mode=dry-run"
)
PY
    return
  fi
  python3 - "$INCREMENTAL_RELEASE_DIR" "$HALTEWECKER_RUNTIME_PROVIDER_IDS" "$REPO" <<'PY'
import sys
from pathlib import Path

repository = Path(sys.argv[3])
sys.path.insert(0, str(repository))
from services.static_departures_runtime import load_release_manifest
from services.release_activation_requirements import validate_shared_release
from services.validation_receipt import (
    ValidationReceiptError,
    validate_validation_receipt,
    write_validation_receipt,
)

release_root = Path(sys.argv[1])
providers = tuple(value for value in sys.argv[2].split(",") if value)
try:
    validate_validation_receipt(release_root, provider_ids=providers)
    receipt_status = "REUSED"
except ValidationReceiptError:
    receipt_status = "CREATED"
manifest = load_release_manifest(release_root, provider_ids=providers)
if set(manifest.providers) != set(providers):
    raise SystemExit("incremental candidate does not contain all configured providers")
requirements = validate_shared_release(release_root)
print(f"[Nightly] stage=shared-release-requirements status=PASS details={requirements}")
receipt_path = (
    release_root / "validation-receipt.json"
    if receipt_status == "REUSED"
    else write_validation_receipt(release_root, provider_ids=providers)
)
print(
    "[Nightly] stage=incremental-candidate-validation status=PASS "
    f"release={manifest.release_id} providers={len(providers)} "
    f"receipt={receipt_status} receiptPath={receipt_path}"
)
PY
}

validate_incremental_source_freshness() {
  local freshness_manifest="${EARLY_SOURCE_FRESHNESS_MANIFEST:-$ARTIFACTS_JSON}"
  python3 - "$freshness_manifest" "$REPO" <<'PY'
import json
import sys
from pathlib import Path

artifacts_path = Path(sys.argv[1])
if not artifacts_path.is_file():
    raise SystemExit(f"candidate GTFS artifact manifest is missing: {artifacts_path}")
repository = Path(sys.argv[2])
sys.path.insert(0, str(repository / "scripts"))
from release_integrity import validate_candidate_source_freshness

artifacts = json.loads(artifacts_path.read_text(encoding="utf-8"))
try:
    calendar_warnings = validate_candidate_source_freshness(artifacts)
except ValueError as error:
    print(f"[Nightly] stage=source-freshness status=FAIL reason={error}", file=sys.stderr)
    raise SystemExit(1) from error
for warning in calendar_warnings:
    print(f"[Nightly] stage=source-freshness status=WARN {warning}")
print(
    "[Nightly] stage=source-freshness status=PASS "
    f"calendarWarnings={len(calendar_warnings)}"
)
PY
}

validate_full_sqlite_candidate() {
  diagnostics_set_stage "consumer-preflight"
  validate_incremental_source_freshness || return 1
  local static_image
  local report
  static_image="$(docker inspect --format '{{.Image}}' static-departures-api)" || return 1
  report="$(python3 "$REPO/scripts/validate_shared_release_consumers.py" \
    --release "$RELEASE_DIR" \
    --rollback-release "$CURRENT_RELEASE" \
    --static-image "$static_image" \
    --build-providers "" \
    --runtime-providers "")" || return 1
  VALIDATED_STATIC_IMAGE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["candidate"]["staticImage"])' "$report")" || return 1
  VALIDATED_ROUTE_IMAGE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["candidate"]["routeImage"])' "$report")" || return 1
  echo "[Nightly] stage=incremental-candidate-validation status=PASS release=$RELEASE_ID providers=all mode=full-sqlite"
}

validate_incremental_consumers() {
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    echo "[Nightly] stage=consumer-preflight status=DRY-RUN buildProviders=$BUILD_PROVIDER_IDS runtimeProviders=$HALTEWECKER_RUNTIME_PROVIDER_IDS"
    return 0
  fi
  STATIC_ACTIVATION_IMAGE="$(docker inspect --format '{{.Image}}' static-departures-api)" || return 1
  python3 "$REPO/scripts/validate_shared_release_consumers.py" \
    --release "$INCREMENTAL_RELEASE_DIR" \
    --rollback-release "$CURRENT_RELEASE" \
    --static-image "$STATIC_ACTIVATION_IMAGE" \
    --build-providers "$BUILD_PROVIDER_IDS" \
    --runtime-providers "$HALTEWECKER_RUNTIME_PROVIDER_IDS"
}

route_recall_activation() {
  local container="${HALTEWECKER_ROUTERECALL_CONTAINER_NAME:-routerecall-api}"
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    echo "[Nightly] stage=routerecall-activation status=DRY-RUN container=$container"
    return 0
  fi
  local readiness_command="route"
  local active_image="${ROUTERECALL_ACTIVE_IMAGE:-${ROUTERECALL_ACTIVATION_IMAGE:-}}"
  local active_container_id="${ROUTERECALL_ACTIVE_CONTAINER_ID:-${ROUTERECALL_ACTIVATION_CONTAINER_ID:-}}"
  if [[ "${ROUTERECALL_ACTIVE_SHARED_DATABASE:-0}" == "1" ]]; then
    readiness_command="shared-route"
  fi
  local readiness_timeout="${ROUTERECALL_READINESS_TIMEOUT_SECONDS:-60}"
  local retry_interval=2
  local started_at=$SECONDS
  local deadline=$((started_at + readiness_timeout))
  local attempts=0
  local probe_output=""
  while true; do
    if (( attempts > 0 && SECONDS >= deadline )); then
      echo "[Nightly] ERROR: RouteRecall readiness timed out after ${readiness_timeout}s" >&2
      echo "[Nightly] ERROR: final RouteRecall probe diagnostic follows" >&2
      printf '%s\n' "$probe_output" >&2
      return 1
    fi
    attempts=$((attempts + 1))
    if probe_output="$(python3 "$REPO/scripts/active_release_readiness.py" "$readiness_command" \
        --container "$container" --image "$active_image" \
        --container-id "$active_container_id" 2>&1)"; then
      break
    fi
    if [[ "$(docker inspect --format '{{.Image}}' "$container" 2>/dev/null)" != "$active_image" ]] || \
       [[ "$(docker inspect --format '{{.Id}}' "$container" 2>/dev/null)" != "$active_container_id" ]]; then
      echo "[Nightly] ERROR: RouteRecall container/image identity changed during readiness" >&2
      printf '%s\n' "$probe_output" >&2
      return 1
    fi
    if [[ "$probe_output" != *ConnectionRefusedError* && \
          "$probe_output" != *"Connection refused"* && \
          "$probe_output" != *"Errno 111"* ]]; then
      echo "[Nightly] ERROR: RouteRecall readiness failed with a non-transient probe error" >&2
      printf '%s\n' "$probe_output" >&2
      return 1
    fi
    if (( SECONDS >= deadline )); then
      echo "[Nightly] ERROR: RouteRecall readiness timed out after ${readiness_timeout}s" >&2
      echo "[Nightly] ERROR: final RouteRecall probe diagnostic follows" >&2
      printf '%s\n' "$probe_output" >&2
      return 1
    fi
    echo "[Readiness] RouteRecall listener not ready attempt=$attempts elapsed=$((SECONDS - started_at))s retry=${retry_interval}s error=connection-refused" >&2
    sleep "$retry_interval"
  done
  echo "[Nightly] stage=routerecall-activation status=PASS action=READINESS_ONLY image=$active_image"
}

capture_route_recall_state() {
  local container="${HALTEWECKER_ROUTERECALL_CONTAINER_NAME:-routerecall-api}"
  local environment
  environment="$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$container")" || return 1
  ROUTERECALL_ACTIVATION_IMAGE="$(docker inspect --format '{{.Image}}' "$container")" || return 1
  ROUTERECALL_ACTIVATION_CONTAINER_ID="$(docker inspect --format '{{.Id}}' "$container")" || return 1
  ROUTERECALL_ACTIVE_IMAGE="$ROUTERECALL_ACTIVATION_IMAGE"
  ROUTERECALL_ACTIVE_CONTAINER_ID="$ROUTERECALL_ACTIVATION_CONTAINER_ID"
  ROUTERECALL_ORIGINAL_SHARED_DATABASE=0
  if printf '%s\n' "$environment" | grep -qx 'ROUTERECALL_PROVIDER_RUNTIME=0' && \
     printf '%s\n' "$environment" | grep -qx 'ROUTERECALL_DATABASE=/data/haltewecker/current-release/departures.sqlite'; then
    ROUTERECALL_ORIGINAL_SHARED_DATABASE=1
  fi
  ROUTERECALL_ACTIVE_SHARED_DATABASE="$ROUTERECALL_ORIGINAL_SHARED_DATABASE"
  ROUTERECALL_DYNAMIC_RELEASE_POINTER=0
  if [[ "$ROUTERECALL_ORIGINAL_SHARED_DATABASE" == "1" ]] && \
     printf '%s\n' "$environment" | grep -qx 'ROUTERECALL_RELEASE_POINTER=/data/haltewecker/current-release'; then
    local route_capability
    route_capability="$(python3 "$REPO/scripts/active_release_readiness.py" route-capability --container "$container" 2>/dev/null || printf 'unknown')"
    if [[ "$route_capability" == "supported" ]]; then
      ROUTERECALL_DYNAMIC_RELEASE_POINTER=1
      echo "[RouteRecall] release_pointer_capability=supported action=no-restart"
    elif [[ "$route_capability" == "unsupported" ]]; then
      echo "[RouteRecall] release_pointer_capability=unsupported action=controlled-restart"
    else
      echo "[RouteRecall] release_pointer_capability=unknown action=controlled-restart"
    fi
  fi
}

activate_route_recall_shared_sqlite() {
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    echo "[Nightly] stage=routerecall-shared-sqlite status=DRY-RUN"
    return 0
  fi
  local container="${HALTEWECKER_ROUTERECALL_CONTAINER_NAME:-routerecall-api}"
  if [[ "$ROUTERECALL_ORIGINAL_SHARED_DATABASE" == "1" ]]; then
    if [[ "$ROUTERECALL_ACTIVATION_RELOAD" == "1" ]]; then
      python3 "$REPO/scripts/active_release_readiness.py" reload-route \
        --container "$container" --image "$ROUTERECALL_ACTIVE_IMAGE" \
        --container-id "$ROUTERECALL_ACTIVE_CONTAINER_ID" || return 1
    fi
    ROUTERECALL_ACTIVE_SHARED_DATABASE=1
    route_recall_activation || return 1
    echo "[Nightly] stage=routerecall-shared-sqlite status=PASS action=existing-read-only-database"
    return 0
  fi

  local compose_file="${ROUTERECALL_COMPOSE_FILE:-/srv/routerecall/deployments/haltewecker-shared-sqlite/deploy/routerecall-api.compose.yml}"
  local image_ref
  local image_id
  local rollback_name="${container}-rollback-${RELEASE_ID}"
  local compose_project
  if [[ ! -f "$compose_file" ]]; then
    echo "[Nightly] ERROR: versioned RouteRecall compose file is missing: $compose_file" >&2
    return 1
  fi
  rollback_name="${rollback_name:0:63}"
  if docker inspect "$rollback_name" >/dev/null 2>&1; then
    echo "[Nightly] ERROR: RouteRecall rollback container name already exists: $rollback_name" >&2
    return 1
  fi
  image_ref="$(docker inspect --format '{{.Config.Image}}' "$container")" || return 1
  image_id="$(docker inspect --format '{{.Image}}' "$container")" || return 1
  if [[ -z "$image_ref" || "$(docker image inspect --format '{{.Id}}' "$image_ref")" != "$image_id" ]]; then
    echo "[Nightly] ERROR: RouteRecall image reference no longer identifies the preflight image" >&2
    return 1
  fi

  ROUTERECALL_PREVIOUS_CONTAINER_NAME="$rollback_name"
  docker rename "$container" "$rollback_name" || return 1
  ROUTERECALL_PREVIOUS_CONTAINER_PRESERVED=1
  docker stop --time 10 "$rollback_name" >/dev/null || return 1
  compose_project="routerecall-shared-${RELEASE_ID//[^a-zA-Z0-9_-]/-}"
  if ! ROUTERECALL_IMAGE_REF="$image_ref" \
    ROUTERECALL_PROVIDER_RUNTIME=0 \
    ROUTERECALL_DATABASE=/data/haltewecker/current-release/departures.sqlite \
    ROUTERECALL_RELEASE_POINTER=/data/haltewecker/current-release \
    ROUTERECALL_STATIC_DATA_ROOT=/data/haltewecker/current-release/stop-data \
    docker compose -p "$compose_project" --project-directory "$(dirname "$compose_file")" \
      -f "$compose_file" up -d --no-build --pull never --no-deps --force-recreate routerecall-api; then
    python3 "$REPO/scripts/active_release_readiness.py" restore-route \
      --container "$container" --image "$ROUTERECALL_ACTIVATION_IMAGE" \
      --container-id "$ROUTERECALL_ACTIVATION_CONTAINER_ID" || true
    ROUTERECALL_ACTIVE_IMAGE="$ROUTERECALL_ACTIVATION_IMAGE"
    ROUTERECALL_ACTIVE_CONTAINER_ID="$ROUTERECALL_ACTIVATION_CONTAINER_ID"
    ROUTERECALL_ACTIVE_SHARED_DATABASE="$ROUTERECALL_ORIGINAL_SHARED_DATABASE"
    ROUTERECALL_PREVIOUS_CONTAINER_PRESERVED=0
    return 1
  fi
  ROUTERECALL_ACTIVE_IMAGE="$(docker inspect --format '{{.Image}}' "$container")" || return 1
  ROUTERECALL_ACTIVE_CONTAINER_ID="$(docker inspect --format '{{.Id}}' "$container")" || return 1
  if [[ "$ROUTERECALL_ACTIVE_IMAGE" != "$ROUTERECALL_ACTIVATION_IMAGE" ]]; then
    echo "[Nightly] ERROR: RouteRecall activated an image that was not preflighted" >&2
    python3 "$REPO/scripts/active_release_readiness.py" restore-route \
      --container "$container" --image "$ROUTERECALL_ACTIVATION_IMAGE" \
      --container-id "$ROUTERECALL_ACTIVATION_CONTAINER_ID" || true
    ROUTERECALL_ACTIVE_IMAGE="$ROUTERECALL_ACTIVATION_IMAGE"
    ROUTERECALL_ACTIVE_CONTAINER_ID="$ROUTERECALL_ACTIVATION_CONTAINER_ID"
    ROUTERECALL_ACTIVE_SHARED_DATABASE="$ROUTERECALL_ORIGINAL_SHARED_DATABASE"
    ROUTERECALL_PREVIOUS_CONTAINER_PRESERVED=0
    return 1
  fi
  ROUTERECALL_ACTIVE_SHARED_DATABASE=1
  route_recall_activation || return 1
  echo "[Nightly] stage=routerecall-shared-sqlite status=PASS action=read-only-common-database oldContainer=$ROUTERECALL_ACTIVATION_CONTAINER_ID newContainer=$ROUTERECALL_ACTIVE_CONTAINER_ID"
}

haltewecker_activation_readiness() {
  local expected_release="$1"
  local runtime_mode="${2:-legacy}"
  local purpose="${3:-candidate}"
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    return 0
  fi
  local providers=""
  if [[ "$runtime_mode" == "hybrid" ]]; then
    providers="${PREVIOUS_STATIC_PROVIDER_IDS:-${HALTEWECKER_RUNTIME_PROVIDER_IDS:-}}"
  fi
  python3 "$REPO/scripts/active_release_readiness.py" haltewecker \
    --container "${HALTEWECKER_STATIC_CONTAINER_NAME:-static-departures-api}" --release-id "$expected_release" \
    --providers "$providers" --runtime-mode "$runtime_mode" --purpose "$purpose"
}

native_active_consumer_readiness() {
  local expected_release="$1"
  local static_environment
  local runtime_mode
  capture_route_recall_state || return 1
  static_environment="$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "${HALTEWECKER_STATIC_CONTAINER_NAME:-static-departures-api}")" || return 1
  runtime_mode="$(printf '%s\n' "$static_environment" | awk -F= '$1 == "HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE" { print $2; exit }')"
  if [[ -z "$runtime_mode" ]]; then
    if printf '%s\n' "$static_environment" | grep -qx 'HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=1'; then
      runtime_mode="hybrid"
    else
      runtime_mode="legacy"
    fi
  fi
  if [[ "$runtime_mode" != "legacy" && "$runtime_mode" != "hybrid" ]]; then
    echo "[Nightly] ERROR: unsupported static API runtime mode for native update: $runtime_mode" >&2
    return 1
  fi
  route_recall_activation || return 1
  haltewecker_activation_readiness "$expected_release" "$runtime_mode" "candidate"
}

capture_full_sqlite_activation_state() {
  local rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
  local static_environment
  local old_stop_data_root
  local candidate_stop_data_root
  if [[ ! -L "$CURRENT_RELEASE" ]]; then
    echo "[Nightly] ERROR: current-release is not a symlink; refusing full SQLite activation" >&2
    return 1
  fi
  OLD_RELEASE_TARGET="$(readlink "$CURRENT_RELEASE")"
  OLD_RELEASE_ID="$(python3 - "$CURRENT_RELEASE" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
for name in ("release.json", "release-metadata.json"):
    path = root / name
    if path.is_file():
        print(json.loads(path.read_text(encoding="utf-8"))["releaseID"])
        break
else:
    raise SystemExit("current production release has no release ID metadata")
PY
)" || return 1
  if [[ -z "$VALIDATED_STATIC_IMAGE" || -z "$VALIDATED_ROUTE_IMAGE" ]]; then
    echo "[Nightly] ERROR: candidate consumer image identities were not captured by preflight" >&2
    return 1
  fi
  STATIC_ACTIVATION_IMAGE="$(docker inspect --format '{{.Image}}' static-departures-api)" || return 1
  if [[ "$STATIC_ACTIVATION_IMAGE" != "$VALIDATED_STATIC_IMAGE" ]]; then
    echo "[Nightly] ERROR: static API image changed after candidate preflight" >&2
    return 1
  fi
  static_environment="$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' static-departures-api)" || return 1
  PREVIOUS_STATIC_RUNTIME_MODE="$(printf '%s\n' "$static_environment" | awk -F= '$1 == "HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE" { print $2; exit }')"
  if [[ -z "$PREVIOUS_STATIC_RUNTIME_MODE" ]]; then
    if printf '%s\n' "$static_environment" | grep -qx 'HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=1'; then
      PREVIOUS_STATIC_RUNTIME_MODE="hybrid"
    else
      PREVIOUS_STATIC_RUNTIME_MODE="legacy"
    fi
  fi
  PREVIOUS_STATIC_PROVIDER_IDS="$(printf '%s\n' "$static_environment" | awk -F= '$1 == "HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS" { print $2; exit }')"
  if [[ "$PREVIOUS_STATIC_RUNTIME_MODE" == "hybrid" && -z "$PREVIOUS_STATIC_PROVIDER_IDS" ]]; then
    PREVIOUS_STATIC_PROVIDER_IDS="$(printf '%s\n' "$static_environment" | awk -F= '$1 == "HALTEWECKER_STATIC_DEPARTURES_HYBRID_PROVIDERS" { print $2; exit }')"
  fi
  if [[ "$PREVIOUS_STATIC_RUNTIME_MODE" != "legacy" && "$PREVIOUS_STATIC_RUNTIME_MODE" != "hybrid" ]]; then
    echo "[Nightly] ERROR: unsupported current static API runtime mode: $PREVIOUS_STATIC_RUNTIME_MODE" >&2
    return 1
  fi
  capture_route_recall_state || return 1
  if [[ "$ROUTERECALL_ACTIVATION_IMAGE" != "$VALIDATED_ROUTE_IMAGE" ]]; then
    echo "[Nightly] ERROR: RouteRecall image changed after candidate preflight" >&2
    return 1
  fi
  if [[ "$ROUTERECALL_ORIGINAL_SHARED_DATABASE" != "1" ]]; then
    local compose_file="${ROUTERECALL_COMPOSE_FILE:-/srv/routerecall/deployments/haltewecker-shared-sqlite/deploy/routerecall-api.compose.yml}"
    if [[ ! -f "$compose_file" ]] || ! grep -q 'ROUTERECALL_IMAGE_REF' "$compose_file" || \
       ! grep -q 'ROUTERECALL_DATABASE:' "$compose_file" || \
       ! grep -q 'ROUTERECALL_PROVIDER_RUNTIME:' "$compose_file"; then
      echo "[Nightly] ERROR: versioned shared-SQLite RouteRecall compose contract is unavailable: $compose_file" >&2
      return 1
    fi
  fi
  if [[ -e "$DEPARTURES_CURRENT" || -L "$DEPARTURES_CURRENT" ]]; then
    if [[ ! -L "$DEPARTURES_CURRENT" ]]; then
      echo "[Nightly] ERROR: departures-current is not a symlink; refusing activation" >&2
      return 1
    fi
    PREVIOUS_DEPARTURES_POINTER_PRESENT=1
    PREVIOUS_DEPARTURES_POINTER_TARGET="$(readlink "$DEPARTURES_CURRENT")"
  else
    PREVIOUS_DEPARTURES_POINTER_PRESENT=0
    PREVIOUS_DEPARTURES_POINTER_TARGET=""
  fi
  if [[ -e "$rollback_pointer" || -L "$rollback_pointer" ]]; then
    if [[ ! -L "$rollback_pointer" ]]; then
      echo "[Nightly] ERROR: rollback pointer is not a symlink: $rollback_pointer" >&2
      return 1
    fi
    PREVIOUS_ROLLBACK_POINTER_PRESENT=1
    PREVIOUS_ROLLBACK_POINTER_TARGET="$(readlink "$rollback_pointer")"
  else
    PREVIOUS_ROLLBACK_POINTER_PRESENT=0
    PREVIOUS_ROLLBACK_POINTER_TARGET=""
  fi
  haltewecker_activation_readiness "$OLD_RELEASE_ID" "$PREVIOUS_STATIC_RUNTIME_MODE" "baseline" || return 1
  route_recall_activation || return 1
  old_stop_data_root="$(python3 "$REPO/scripts/active_release_readiness.py" stop-data-root --release-root "$CURRENT_RELEASE")" || return 1
  candidate_stop_data_root="$(python3 - "$RELEASE_DIR/stop-data" <<'PY'
import sys
from pathlib import Path
print(Path(sys.argv[1]).resolve(strict=True))
PY
)" || return 1
  if [[ "$candidate_stop_data_root" != "$old_stop_data_root" && \
        "${ROUTERECALL_DYNAMIC_RELEASE_POINTER:-0}" != "1" ]]; then
    ROUTERECALL_ACTIVATION_RELOAD=1
  fi
  activation_disk_preflight
}

rollback_incremental_consumers() {
  local previous_target="$1"
  local previous_release="$2"
  local reload_option=""
  if [[ "$ROUTERECALL_ACTIVATION_RELOAD" == "1" ]]; then reload_option="--reload"; fi
  replace_link "$CURRENT_RELEASE" "$previous_target" || return 1
  if [[ "$PREVIOUS_DEPARTURES_POINTER_PRESENT" == "1" ]]; then
    replace_link "$DEPARTURES_CURRENT" "$PREVIOUS_DEPARTURES_POINTER_TARGET" || return 1
  elif [[ -L "$DEPARTURES_CURRENT" ]]; then
    rm -f "$DEPARTURES_CURRENT" || return 1
  elif [[ -e "$DEPARTURES_CURRENT" ]]; then
    echo "[Nightly] ERROR: cannot restore departures-current; it is not a symlink" >&2
    return 1
  fi
  local rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
  if [[ "$PREVIOUS_ROLLBACK_POINTER_PRESENT" == "1" ]]; then
    replace_link "$rollback_pointer" "$PREVIOUS_ROLLBACK_POINTER_TARGET" || return 1
  elif [[ -L "$rollback_pointer" ]]; then
    rm -f "$rollback_pointer" || return 1
  elif [[ -e "$rollback_pointer" ]]; then
    echo "[Nightly] ERROR: cannot restore rollback pointer; it is not a symlink" >&2
    return 1
  fi
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" != "1" ]]; then
    local container="static-departures-api"
    local preserved="${container}-rollback-${RELEASE_ID}"
    preserved="${preserved:0:63}"
    if docker inspect "$preserved" >/dev/null 2>&1; then
      if docker inspect "$container" >/dev/null 2>&1; then
        docker stop --time 10 "$container" >/dev/null || return 1
        docker rename "$container" "${container}-failed-${RELEASE_ID:0:30}" || return 1
      fi
      docker rename "$preserved" "$container" || return 1
      docker start "$container" >/dev/null || return 1
    fi
    python3 "$REPO/scripts/active_release_readiness.py" restore-route \
      --container "${HALTEWECKER_ROUTERECALL_CONTAINER_NAME:-routerecall-api}" \
      --image "$ROUTERECALL_ACTIVATION_IMAGE" \
      --container-id "$ROUTERECALL_ACTIVATION_CONTAINER_ID" \
      ${reload_option:+"$reload_option"} || return 1
    ROUTERECALL_ACTIVE_IMAGE="$ROUTERECALL_ACTIVATION_IMAGE"
    ROUTERECALL_ACTIVE_CONTAINER_ID="$ROUTERECALL_ACTIVATION_CONTAINER_ID"
    ROUTERECALL_ACTIVE_SHARED_DATABASE="$ROUTERECALL_ORIGINAL_SHARED_DATABASE"
    ROUTERECALL_PREVIOUS_CONTAINER_PRESERVED=0
  fi
  route_recall_activation && haltewecker_activation_readiness "$previous_release" "$PREVIOUS_STATIC_RUNTIME_MODE" "rollback"
}

activation_disk_preflight() {
  local free_kb
  local minimum_free_gb="${HALTEWECKER_INCREMENTAL_MIN_FREE_GB:-20}"
  if ! [[ "$minimum_free_gb" =~ ^[0-9]+$ ]] || (( minimum_free_gb < 20 )); then
    echo "[Nightly] ERROR: HALTEWECKER_INCREMENTAL_MIN_FREE_GB must be an integer of at least 20" >&2
    return 1
  fi
  if [[ "${INCREMENTAL_PRODUCTION:-0}" == "1" || "${INCREMENTAL_NO_ACTIVATE:-0}" == "1" ]] && (( minimum_free_gb < 25 )); then
    echo "[Nightly] disk guard mode=incremental configured_minimum_free_gb=$minimum_free_gb effective_minimum_free_gb=25 runtime_safety_gb=5"
    minimum_free_gb=25
  fi
  free_kb="$(df -Pk "$DATA_ROOT" | awk 'NR == 2 { print $4; exit }')"
  if ! [[ "$free_kb" =~ ^[0-9]+$ ]] || (( free_kb < (minimum_free_gb + 5) * 1024 * 1024 )); then
    echo "[Nightly] ERROR: insufficient disk reserve before activation" >&2
    return 1
  fi
}

remove_persistent_rollback_links() {
  local rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
  local pointer
  for pointer in "$rollback_pointer" "$PREVIOUS"; do
    if [[ -e "$pointer" || -L "$pointer" ]] && [[ ! -L "$pointer" ]]; then
      echo "[Nightly] ERROR: refusing to remove non-symlink rollback path: $pointer" >&2
      return 1
    fi
  done
  for pointer in "$rollback_pointer" "$PREVIOUS"; do
    if [[ -L "$pointer" ]] && ! rm -f -- "$pointer"; then
      echo "[Nightly] ERROR: unable to remove rollback link: $pointer" >&2
      return 1
    fi
  done
}

activate_incremental_production() {
  local old_target=""
  local old_release=""
  local candidate_target="releases/incremental/$RELEASE_ID"
  local rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
  if [[ ! -L "$CURRENT_RELEASE" ]]; then
    echo "[Nightly] ERROR: current-release is not a symlink; refusing incremental activation" >&2
    return 1
  fi
  old_target="$(readlink "$CURRENT_RELEASE")"
  if [[ -e "$rollback_pointer" && ! -L "$rollback_pointer" ]]; then
    echo "[Nightly] ERROR: rollback pointer is not a symlink: $rollback_pointer" >&2
    return 1
  fi
  validate_incremental_candidate || return 1
  validate_incremental_source_freshness || return 1
  validate_incremental_consumers || return 1
  activation_disk_preflight || return 1
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
    echo "[Nightly] stage=activation status=PASS mode=DRY_RUN pointerSwitch=NOT_RUN"
    return 0
  fi
  ROUTERECALL_ACTIVATION_RELOAD=0
  old_release="$(basename "$(readlink -f "$CURRENT_RELEASE")")"
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" != "1" ]]; then
    old_release="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["releaseID"])' "$CURRENT_RELEASE/release.json")" || return 1
    capture_route_recall_state || return 1
    [[ -n "$ROUTERECALL_ACTIVATION_IMAGE" && -n "$ROUTERECALL_ACTIVATION_CONTAINER_ID" ]] || return 1
    ROUTERECALL_ACTIVATION_STOP_DATA_ROOT="$(python3 "$REPO/scripts/active_release_readiness.py" stop-data-root --release-root "$CURRENT_RELEASE")" || return 1
    local candidate_stop_data_root
    candidate_stop_data_root="$(python3 "$REPO/scripts/active_release_readiness.py" stop-data-root --release-root "$INCREMENTAL_RELEASE_DIR")" || return 1
    if [[ "$candidate_stop_data_root" != "$ROUTERECALL_ACTIVATION_STOP_DATA_ROOT" && \
          "${ROUTERECALL_DYNAMIC_RELEASE_POINTER:-0}" != "1" ]]; then
      ROUTERECALL_ACTIVATION_RELOAD=1
    fi
  fi
  if [[ -e "$CURRENT" && ! -L "$CURRENT" ]]; then
    echo "[Nightly] ERROR: current is not a symlink; refusing to overwrite stop-data" >&2
    return 1
  fi
  local prior_container_env
  prior_container_env="$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' static-departures-api)" || return 1
  PREVIOUS_STATIC_RUNTIME_MODE="$(printf '%s\n' "$prior_container_env" | awk -F= '$1 == "HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE" { print $2; exit }')"
  if [[ -z "$PREVIOUS_STATIC_RUNTIME_MODE" ]]; then
    if printf '%s\n' "$prior_container_env" | grep -qx 'HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=1'; then
      PREVIOUS_STATIC_RUNTIME_MODE="hybrid"
    else
      PREVIOUS_STATIC_RUNTIME_MODE="legacy"
    fi
  fi
  if [[ "$PREVIOUS_STATIC_RUNTIME_MODE" != "legacy" && "$PREVIOUS_STATIC_RUNTIME_MODE" != "hybrid" ]]; then
    echo "[Nightly] ERROR: unsupported previous static API runtime mode: $PREVIOUS_STATIC_RUNTIME_MODE" >&2
    return 1
  fi
  haltewecker_activation_readiness "$old_release" "$PREVIOUS_STATIC_RUNTIME_MODE" "baseline" || return 1
  if [[ -e "$DEPARTURES_CURRENT" || -L "$DEPARTURES_CURRENT" ]]; then
    if [[ ! -L "$DEPARTURES_CURRENT" ]]; then
      echo "[Nightly] ERROR: departures-current is not a symlink; refusing activation" >&2
      return 1
    fi
    PREVIOUS_DEPARTURES_POINTER_PRESENT=1
    PREVIOUS_DEPARTURES_POINTER_TARGET="$(readlink "$DEPARTURES_CURRENT")"
  else
    PREVIOUS_DEPARTURES_POINTER_PRESENT=0
    PREVIOUS_DEPARTURES_POINTER_TARGET=""
  fi
  if [[ -e "$rollback_pointer" || -L "$rollback_pointer" ]]; then
    if [[ ! -L "$rollback_pointer" ]]; then
      echo "[Nightly] ERROR: rollback pointer is not a symlink: $rollback_pointer" >&2
      return 1
    fi
    PREVIOUS_ROLLBACK_POINTER_PRESENT=1
    PREVIOUS_ROLLBACK_POINTER_TARGET="$(readlink "$rollback_pointer")"
  else
    PREVIOUS_ROLLBACK_POINTER_PRESENT=0
    PREVIOUS_ROLLBACK_POINTER_TARGET=""
  fi
  if [[ "$(docker inspect --format '{{.Image}}' static-departures-api)" != "$STATIC_ACTIVATION_IMAGE" ]]; then
    echo "[Nightly] ERROR: static API image changed after preflight" >&2
    return 1
  fi
  activation_disk_preflight || return 1
  # Static HTTP consumers follow the same atomic generation pointer as the API.
  replace_link "$CURRENT" "current-release/stop-data" || return 1
  # Keep the current release reachable as rollback only while activation is in flight.
  if ! replace_link "$rollback_pointer" "$old_target"; then
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  if ! replace_link "$CURRENT_RELEASE" "$candidate_target"; then
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  replace_link "$DEPARTURES_CURRENT" "releases/incremental/$RELEASE_ID/departures.sqlite" || {
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  }
  # Only legacy APIs have a startup-bound stop-data root; dynamic APIs hot-reload both.
  if [[ "$ROUTERECALL_ACTIVATION_RELOAD" == "1" ]]; then
    if ! python3 "$REPO/scripts/active_release_readiness.py" reload-route \
        --container "${HALTEWECKER_ROUTERECALL_CONTAINER_NAME:-routerecall-api}" \
        --image "$ROUTERECALL_ACTIVATION_IMAGE" \
        --container-id "$ROUTERECALL_ACTIVATION_CONTAINER_ID"; then
      rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
      return 1
    fi
    echo "[Nightly] stage=routerecall-reload status=PASS action=RESTART_SAME_CONTAINER image=$ROUTERECALL_ACTIVATION_IMAGE"
  fi
  if ! STATIC_DEPARTURES_IMAGE="$STATIC_ACTIVATION_IMAGE" \
    HALTEWECKER_STATIC_DEPARTURES_RUNTIME_MODE=legacy \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RUNTIME=0 \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_PROVIDERS="$HALTEWECKER_RUNTIME_PROVIDER_IDS" \
    HALTEWECKER_STATIC_DEPARTURES_HYBRID_RELEASE_POINTER="" \
    DEPARTURES_DATABASE="/data/current-release/departures.sqlite" \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS="$HALTEWECKER_RUNTIME_PROVIDER_IDS" \
    HALTEWECKER_STATIC_DEPARTURES_PROVIDER_RELEASE_POINTER="/data/current-release" \
    READINESS_ONLY=1 \
    RELEASE_ID="$RELEASE_ID" \
    EXTERNAL_GTFS_ARTIFACTS_JSON="" \
    STATIC_DATA_ROOT="/data/current-release/stop-data" \
    "$STATIC_DEPARTURES_PIPELINE"; then
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  if ! route_recall_activation || ! haltewecker_activation_readiness "$RELEASE_ID" "legacy" "candidate"; then
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  # Recheck after every consumer gate; release publication cannot change the app.
  if ! route_recall_activation; then
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  if ! remove_persistent_rollback_links; then
    echo "[Nightly] ERROR: unable to clear rollback links after successful activation" >&2
    rollback_incremental_consumers "$old_target" "$old_release" || echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    return 1
  fi
  echo "[Nightly] stage=activation status=PASS mode=FULL_INCREMENTAL old=$old_target new=$candidate_target rollback=NOT_RETAINED"
}

cd "$REPO"
if [[ "$RUN_MODE" == "activate-existing" ]]; then
  if [[ ! -d "$INCREMENTAL_RELEASE_DIR" || ! -f "$INCREMENTAL_RELEASE_DIR/release.json" ]]; then
    echo "[Nightly] ERROR: existing incremental candidate is missing: $INCREMENTAL_RELEASE_DIR" >&2
    exit 1
  fi
  echo "[Nightly] stage=activation-only status=started release=$RELEASE_ID candidate=$INCREMENTAL_RELEASE_DIR"
  validate_incremental_candidate || exit 1
  if ! activate_incremental_production; then
    echo "[Nightly] stage=activation-only status=FAIL release=$RELEASE_ID" >&2
    exit 1
  fi
  activation_mode="FULL_INCREMENTAL"
  if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then activation_mode="NOT_RUN"; fi
  echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=activation-only activation=$activation_mode"
  exit 0
fi
TOTAL_STARTED=$SECONDS
PEAK_USED_KB=0
PEAK_FREE_KB=0
if [[ "$NO_ACTIVATE" == "1" ]]; then
  diagnostics_refresh_fingerprint
fi

disk_free_kb() {
  df -Pk "$DATA_ROOT" | awk 'NR == 2 { print $4; exit }'
}

disk_used_kb() {
  df -Pk "$DATA_ROOT" | awk 'NR == 2 { print $3; exit }'
}

directory_size_kb() {
  local path="$1"
  if [[ ! -e "$path" && ! -L "$path" ]]; then
    echo 0
    return 0
  fi
  du -skL "$path" 2>/dev/null | awk '{ print $1; exit }' || echo 0
}

temporary_workspace_kb() {
  local total=0 path size
  for path in /tmp/haltewecker-* /private/tmp/haltewecker-*; do
    if [[ -e "$path" || -L "$path" ]]; then
      size="$(directory_size_kb "$path")"
      total=$((total + size))
    fi
  done
  echo "$total"
}

log_disk_state() {
  local phase="$1"
  local free_kb
  local used_kb
  local generation_kb artifact_kb temp_kb
  free_kb="$(disk_free_kb)"
  used_kb="$(disk_used_kb)"
  generation_kb=$((
    $(directory_size_kb "${RELEASE_DIR:-}")
    + $(directory_size_kb "${INCREMENTAL_RELEASE_DIR:-}")
  ))
  artifact_kb=$((
    $(directory_size_kb "${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-$DATA_ROOT/provider-artifacts/normalized}")
    + $(directory_size_kb "${HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT:-$DATA_ROOT/provider-artifacts/static}")
  ))
  temp_kb="$(temporary_workspace_kb)"
  if (( used_kb > PEAK_USED_KB )); then
    PEAK_USED_KB="$used_kb"
    PEAK_FREE_KB="$free_kb"
  fi
  if [[ -z "$DIAGNOSTICS_DISK_BEFORE_KB" ]]; then
    DIAGNOSTICS_DISK_BEFORE_KB="$free_kb"
  fi
  if [[ -z "$DIAGNOSTICS_MIN_FREE_KB" || "$free_kb" -lt "$DIAGNOSTICS_MIN_FREE_KB" ]]; then
    DIAGNOSTICS_MIN_FREE_KB="$free_kb"
  fi
  echo "[Nightly] disk phase=$phase used_kb=$used_kb free_kb=$free_kb free_gb=$((free_kb / 1024 / 1024))"
  echo "[Nightly] disk components phase=$phase generation_kb=$generation_kb artifact_kb=$artifact_kb temp_kb=$temp_kb"
}

log_disk_peak() {
  echo "[Nightly] disk phase=peak used_kb=$PEAK_USED_KB free_kb=$PEAK_FREE_KB free_gb=$((PEAK_FREE_KB / 1024 / 1024))"
}

proof_disk_preflight() {
  local budget_stage="${1:-stop-data}"
  diagnostics_set_stage "disk-preflight-$budget_stage"
  local free_kb
  local current_stop_data_kb=0
  local full_database_kb=0
  local margin_kb
  local estimated_additional_kb
  local estimated_free_kb
  local minimum_free_kb
  local expected_artifact_miss_kb
  local disk_estimate
  local transient_workspace_kb
  local fallback_database_kb=0
  local fallback_database_path
  local measured_fallback_database_kb=0
  local configured_fallback_database_kb=0
  local production_min_free_gb
  local minimum_allowed_kb

  free_kb="$(disk_free_kb)"
  if [[ "$budget_stage" == "stop-data" && "$FROZEN_COMMON_STOP_DATA" != "1" && "$REUSE_STOP_DATA" != "1" && ( -d "$CURRENT" || -L "$CURRENT" ) ]]; then
    if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" && -f "$CURRENT_RELEASE/departures.sqlite" ]]; then
      disk_estimate="$(python3 "$REPO/scripts/estimate_full_sqlite_disk.py" \
        --stop-data "$CURRENT" --database "$CURRENT_RELEASE/departures.sqlite")" || return 1
      current_stop_data_kb="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["candidateStopDataKiB"])' "$disk_estimate")" || return 1
    else
      current_stop_data_kb="$(du -skL "$CURRENT" 2>/dev/null | awk '{ print $1; exit }' || true)"
      current_stop_data_kb="${current_stop_data_kb:-0}"
    fi
  fi
  local estimate_margin_default_gb=5
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" && "$budget_stage" == "fallback" ]]; then
    # The full-SQLite forecast already includes 25% database growth. Once
    # stop-data is built, avoid charging a second fixed estimate margin while
    # still enforcing the independent 20 GiB free-space floor.
    estimate_margin_default_gb=0
  fi
  margin_kb=$(( ${HALTEWECKER_PROOF_ESTIMATE_MARGIN_GB:-$estimate_margin_default_gb} * 1024 * 1024 ))
  expected_artifact_miss_kb="${HALTEWECKER_EXPECTED_ARTIFACT_MISS_KB:-0}"
  if ! [[ "$expected_artifact_miss_kb" =~ ^[0-9]+$ && "${HALTEWECKER_PROVIDER_FORECAST_KB:-0}" =~ ^[0-9]+$ ]]; then
    echo "[Nightly] ERROR: artifact allocation estimates must be non-negative integers in KiB" >&2
    return 1
  fi
  if (( ${HALTEWECKER_PROVIDER_FORECAST_KB:-0} > expected_artifact_miss_kb )); then
    expected_artifact_miss_kb="$HALTEWECKER_PROVIDER_FORECAST_KB"
  fi
  # Existing temporary files are already reflected in df. Reserve only future
  # workspace allocations, in addition to candidate and artifact estimates.
  transient_workspace_kb="${HALTEWECKER_ADDITIONAL_WORKSPACE_KB:-2097152}"
  if ! [[ "$transient_workspace_kb" =~ ^[0-9]+$ ]]; then
    echo "[Nightly] ERROR: HALTEWECKER_ADDITIONAL_WORKSPACE_KB must be a non-negative integer in KiB" >&2
    return 1
  fi
  if [[ ( "$budget_stage" == "stop-data" || "$budget_stage" == "fallback" ) && "$UNIFIED_SQLITE_PIPELINE" != "1" && ( "$INCREMENTAL_PRODUCTION" == "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" ) ]]; then
    # The previous full SQLite is the measured lower bound for a new fallback
    # database. An explicit estimate may increase that bound, never lower it.
    fallback_database_path="${HALTEWECKER_FALLBACK_DATABASE_PATH:-}"
    if [[ -z "$fallback_database_path" ]]; then
      if [[ -f "$DEPARTURES_CURRENT" ]]; then
        fallback_database_path="$DEPARTURES_CURRENT"
      else
        fallback_database_path="$CURRENT_RELEASE/departures.sqlite"
      fi
    fi
    if [[ -n "${HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB:-}" ]]; then
      if ! [[ "$HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB" =~ ^[0-9]+$ ]]; then
        echo "[Nightly] ERROR: HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB must be a non-negative integer" >&2
        return 1
      fi
      configured_fallback_database_kb=$(( HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB * 1024 * 1024 ))
    fi
    if [[ -f "$fallback_database_path" ]]; then
      measured_fallback_database_kb="$(python3 -c 'import os, sys; print((os.stat(sys.argv[1]).st_size + 1023) // 1024)' "$fallback_database_path")" || return 1
    fi
    if (( configured_fallback_database_kb > measured_fallback_database_kb )); then
      fallback_database_kb="$configured_fallback_database_kb"
    else
      fallback_database_kb="$measured_fallback_database_kb"
    fi
    if (( fallback_database_kb <= 0 )); then
      echo "[Nightly] ERROR: cannot estimate candidate fallback SQLite; no existing database or explicit estimate" >&2
      return 1
    fi
  fi
  if [[ ( "$budget_stage" == "stop-data" || "$budget_stage" == "fallback" ) && "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    fallback_database_path="$CURRENT_RELEASE/departures.sqlite"
    if [[ ! -f "$fallback_database_path" && -f "$DEPARTURES_CURRENT" ]]; then
      fallback_database_path="$DEPARTURES_CURRENT"
    fi
    if [[ -f "$fallback_database_path" ]]; then
      measured_fallback_database_kb="$(python3 -c 'import os,sys; print((os.stat(sys.argv[1]).st_size+1023)//1024)' "$fallback_database_path")" || return 1
    fi
    if [[ -n "${HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB:-}" ]]; then
      if ! [[ "$HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB" =~ ^[0-9]+$ ]] || (( HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB == 0 )); then
        echo "[Nightly] ERROR: HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB must be a positive integer" >&2
        return 1
      fi
      configured_fallback_database_kb=$((HALTEWECKER_FALLBACK_DATABASE_ESTIMATE_GB * 1024 * 1024))
      if (( configured_fallback_database_kb > measured_fallback_database_kb )); then
        measured_fallback_database_kb="$configured_fallback_database_kb"
      fi
    fi
    if (( measured_fallback_database_kb <= 0 )); then
      echo "[Nightly] ERROR: cannot estimate full SQLite candidate; active departures database is missing and no positive size estimate is configured" >&2
      return 1
    fi
    full_database_kb=$(( (measured_fallback_database_kb * 5 + 3) / 4 ))
  fi
  # Check the complete candidate peak before any expensive work, then recheck
  # remaining allocations against actual free space before each later stage.
  # Existing production and rollback storage is already charged by df.
  estimated_additional_kb=$((current_stop_data_kb + fallback_database_kb + full_database_kb + expected_artifact_miss_kb + transient_workspace_kb + margin_kb))
  estimated_free_kb=$((free_kb - estimated_additional_kb))
  if [[ "$INCREMENTAL_NO_ACTIVATE" == "1" ]]; then
    if [[ "$INCREMENTAL_PROOF_OVERRIDE" == "1" ]]; then
      manual_min_free_gb="${HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB:-35}"
      if ! [[ "$manual_min_free_gb" =~ ^[0-9]+$ ]] || (( manual_min_free_gb < 25 || manual_min_free_gb > 45 )); then
        echo "[Nightly] ERROR: HALTEWECKER_MANUAL_PROOF_MIN_FREE_GB must be an integer between 25 and 45" >&2
        return 1
      fi
      minimum_free_kb=$((manual_min_free_gb * 1024 * 1024))
      warning_free_kb=$(((manual_min_free_gb + 5) * 1024 * 1024))
      disk_mode="manual-production-shaped-proof"
    else
      minimum_free_kb=$((25 * 1024 * 1024))
      warning_free_kb=$((30 * 1024 * 1024))
      disk_mode="production-shaped-no-activate"
    fi
  elif [[ "$INCREMENTAL_MIGRATION" == "1" ||
          ( "$INCREMENTAL_PRODUCTION" == "1" && "$UNIFIED_SQLITE_PIPELINE" != "1" ) ]]; then
    production_min_free_gb="${HALTEWECKER_INCREMENTAL_MIN_FREE_GB:-25}"
    if ! [[ "$production_min_free_gb" =~ ^[0-9]+$ ]] || (( production_min_free_gb < 20 )); then
      echo "[Nightly] ERROR: HALTEWECKER_INCREMENTAL_MIN_FREE_GB must be an integer of at least 20" >&2
      return 1
    fi
    if (( production_min_free_gb < 25 )); then
      echo "[Nightly] disk guard mode=incremental-production configured_minimum_free_gb=$production_min_free_gb effective_minimum_free_gb=25 runtime_safety_gb=5"
      production_min_free_gb=25
    fi
    minimum_free_kb=$((production_min_free_gb * 1024 * 1024))
    warning_free_kb=$minimum_free_kb
    if [[ "$INCREMENTAL_MIGRATION" == "1" ]]; then
      disk_mode="incremental-migration"
    else
      disk_mode="incremental-production"
    fi
  elif [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    production_min_free_gb="${HALTEWECKER_FULL_SQLITE_MIN_FREE_GB:-${HALTEWECKER_INCREMENTAL_MIN_FREE_GB:-20}}"
    if ! [[ "$production_min_free_gb" =~ ^[0-9]+$ ]] || (( production_min_free_gb < 20 )); then
      echo "[Nightly] ERROR: HALTEWECKER_FULL_SQLITE_MIN_FREE_GB must be an integer of at least 20" >&2
      return 1
    fi
    minimum_free_kb=$((production_min_free_gb * 1024 * 1024))
    warning_free_kb=$minimum_free_kb
    disk_mode="full-sqlite-production"
  else
    minimum_free_kb=$(( ${HALTEWECKER_MIN_FREE_GB:-20} * 1024 * 1024 ))
    warning_free_kb="$minimum_free_kb"
    disk_mode="proof-or-legacy"
  fi
  local minimum_allowed_kb=$((20 * 1024 * 1024))
  if (( minimum_free_kb < minimum_allowed_kb )); then
    echo "[Nightly] ERROR: disk reserve is below the permitted minimum for $disk_mode" >&2
    return 1
  fi
  export HALTEWECKER_BUILD_MIN_FREE_GIB=$((minimum_free_kb / 1024 / 1024))
  log_disk_state "before"
  echo "[Nightly] disk model stage=$budget_stage unavoidable_stop_data_kb=$current_stop_data_kb fallback_database_kb=$fallback_database_kb full_sqlite_candidate_kb=$full_database_kb expected_artifact_miss_kb=$expected_artifact_miss_kb transient_workspace_kb=$transient_workspace_kb estimate_margin_kb=$margin_kb"
  echo "[Nightly] disk estimated_additional_gb=$((estimated_additional_kb / 1024 / 1024)) estimated_stage_free_gb=$((estimated_free_kb / 1024 / 1024)) warning_free_gb=$((warning_free_kb / 1024 / 1024)) minimum_free_gb=$((minimum_free_kb / 1024 / 1024)) mode=$disk_mode reuse_stop_data=$REUSE_STOP_DATA"
  if (( free_kb <= warning_free_kb )); then
    echo "[Nightly] WARNING: disk free is at or below warning threshold for $disk_mode" >&2
  fi
  if (( free_kb < minimum_free_kb || estimated_free_kb < minimum_free_kb )); then
    echo "[Nightly] ERROR: insufficient disk for $disk_mode stage=$budget_stage available_bytes=$((free_kb * 1024)) required_bytes=$(((estimated_additional_kb + minimum_free_kb) * 1024)) deficit_bytes=$(((estimated_additional_kb + minimum_free_kb - free_kb) * 1024))" >&2
    return 1
  fi
}

if [[ "$RUN_MODE" == "normal" && ( "$NO_ACTIVATE" == "1" || "$INCREMENTAL_PRODUCTION" != "1" ) ]]; then
  log_disk_state "run-start"
  proof_disk_preflight
fi

run_disk_guarded() {
  local operation=""
  local argument
  local module_next=0
  for argument in "$@"; do
    if (( module_next )); then
      operation="${argument##*.}"
      break
    fi
    if [[ "$argument" == "-m" ]]; then
      module_next=1
    elif [[ "$argument" == *.py ]]; then
      operation="${argument##*/}"
      operation="${operation%.py}"
      break
    fi
  done
  if [[ -z "$operation" ]]; then
    operation="${1##*/}"
  fi
  HALTEWECKER_PIPELINE_OPERATION="$operation" \
    HALTEWECKER_PIPELINE_STAGE="$DIAGNOSTICS_CURRENT_STAGE" \
    HALTEWECKER_PIPELINE_RELEASE_ID="$RELEASE_ID" \
    python3 "$REPO/scripts/disk_budget.py" --root "$DATA_ROOT" \
    --minimum-free-gib "${HALTEWECKER_BUILD_MIN_FREE_GIB:-20}" -- "$@"
}

if [[ "$RUN_MODE" == "normal" && "$NO_ACTIVATE" != "1" &&
      "$INCREMENTAL_PRODUCTION" == "1" && "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  export HALTEWECKER_BUILD_MIN_FREE_GIB=25
  EARLY_INCREMENTAL_RESULT_FILE="$DATA_ROOT/.phase510-result-$RELEASE_ID.json"
  if [[ -e "$EARLY_INCREMENTAL_RESULT_FILE" || -L "$EARLY_INCREMENTAL_RESULT_FILE" ]]; then
    echo "[Nightly] ERROR: early incremental result path already exists" >&2
    exit 1
  fi
  early_args=(
    python3 -B -m scripts.incremental_pipeline_orchestrator
    --repository "$REPO"
    --data-root "$DATA_ROOT"
    --release-id "$RELEASE_ID"
    --baseline "$CURRENT_RELEASE"
    --workspace-parent "$(dirname "$DATA_ROOT")"
    --seed-cache "$CACHE_ROOT"
    --seed-kyiv-cache "$DATA_ROOT/kyiv-open-data-cache"
    --mvo-env "$MVO_ENV_FILE"
    --provider-ids "$HALTEWECKER_INCREMENTAL_PROVIDER_IDS"
    --runtime-provider-ids "$INCREMENTAL_RUNTIME_PROVIDER_IDS"
    --normalized-cache-root "${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-$DATA_ROOT/provider-artifacts/normalized}"
    --static-artifact-root "${HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT:-$DATA_ROOT/provider-artifacts/static}"
    --minimum-free-gib 25
    --diagnostics-directory "$DIAGNOSTICS_ROOT/incremental-plans"
    --result "$EARLY_INCREMENTAL_RESULT_FILE"
  )
  if [[ -n "${HALTEWECKER_INCREMENTAL_OFFLINE_INPUTS:-}" ]]; then
    early_args+=(--offline-inputs "$HALTEWECKER_INCREMENTAL_OFFLINE_INPUTS")
    if [[ -n "${HALTEWECKER_INCREMENTAL_REFERENCE_DATE:-}" ]]; then
      early_args+=(--reference-date "$HALTEWECKER_INCREMENTAL_REFERENCE_DATE")
    fi
  fi
  if [[ -n "${HALTEWECKER_EXTERNAL_GEOMETRY_CONTRACT:-}" ]]; then
    early_args+=(--external-geometry-contract "$HALTEWECKER_EXTERNAL_GEOMETRY_CONTRACT")
  fi
  diagnostics_set_stage "incremental-preflight"
  echo "[Nightly] stage=incremental-preflight status=started release=$RELEASE_ID"
  run_disk_guarded "${early_args[@]}"
  early_status="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["status"])
PY
)"
  early_reason="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")).get("reason", ""))
PY
)"
  case "$early_status" in
    FULL_FALLBACK)
      echo "[Nightly] stage=incremental-preflight status=BLOCKED release=$RELEASE_ID reason=$early_reason fullBuild=NOT_RUN" >&2
      rm -f -- "$EARLY_INCREMENTAL_RESULT_FILE"
      EARLY_INCREMENTAL_RESULT_FILE=""
      exit 75
      ;;
    NOOP)
      echo "[Nightly] stage=incremental-preflight status=NOOP release=$RELEASE_ID reason=$early_reason"
      rm -f -- "$EARLY_INCREMENTAL_RESULT_FILE"
      EARLY_INCREMENTAL_RESULT_FILE=""
      echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=incremental-noop activeReleaseUnchanged=true"
      log_disk_state "after-noop"
      log_disk_peak
      exit 0
      ;;
    CANDIDATE_READY)
      INCREMENTAL_RELEASE_DIR="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["candidateReleaseDirectory"])
PY
)"
      HALTEWECKER_RUNTIME_PROVIDER_IDS="$INCREMENTAL_RUNTIME_PROVIDER_IDS"
      export HALTEWECKER_RUNTIME_PROVIDER_IDS
      EARLY_SOURCE_FRESHNESS_MANIFEST="$INCREMENTAL_RELEASE_DIR/gtfs-artifacts.json"
      EARLY_INCREMENTAL_CANDIDATE_CREATED=1
      echo "[Nightly] stage=incremental-preflight status=CANDIDATE_READY release=$RELEASE_ID operation=CALENDAR_ONLY"
      rm -f -- "$EARLY_INCREMENTAL_RESULT_FILE"
      EARLY_INCREMENTAL_RESULT_FILE=""
      if ! activate_incremental_production; then
        exit 1
      fi
      echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=incremental-production activation=FULL_INCREMENTAL"
      log_disk_state "after-incremental-activation"
      log_disk_peak
      exit 0
      ;;
    ACTIVE_UPDATED)
      ACTIVE_NATIVE_JOURNAL="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["transactionJournal"])
PY
)"
      ACTIVE_NATIVE_RELEASE_ID="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["activeReleaseID"])
PY
)"
      ACTIVE_NATIVE_OPERATION="$(python3 - "$EARLY_INCREMENTAL_RESULT_FILE" <<'PY'
import json
import sys
from pathlib import Path
print(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["sqliteOperation"])
PY
)"
      rm -f -- "$EARLY_INCREMENTAL_RESULT_FILE"
      EARLY_INCREMENTAL_RESULT_FILE=""
      if ! native_active_consumer_readiness "$ACTIVE_NATIVE_RELEASE_ID"; then
        echo "[Nightly] ERROR: native incremental consumer readiness failed; rolling back active transaction" >&2
        if ! python3 -B "$REPO/scripts/native_incremental_transaction.py" rollback \
          --data-root "$DATA_ROOT" --journal "$ACTIVE_NATIVE_JOURNAL"; then
          echo "[Nightly] ERROR: native rollback failed; recovery journal retained for operator recovery" >&2
          exit 1
        fi
        if ! native_active_consumer_readiness "$ACTIVE_NATIVE_RELEASE_ID"; then
          echo "[Nightly] ERROR: baseline consumer readiness failed after native rollback" >&2
          exit 1
        fi
        python3 -B "$REPO/scripts/native_incremental_transaction.py" finalize \
          --data-root "$DATA_ROOT" --journal "$ACTIVE_NATIVE_JOURNAL" || exit 1
        exit 1
      fi
      if ! python3 -B "$REPO/scripts/native_incremental_transaction.py" finalize \
        --data-root "$DATA_ROOT" --journal "$ACTIVE_NATIVE_JOURNAL"; then
        echo "[Nightly] ERROR: native transaction finalization failed; rolling back active transaction" >&2
        if python3 -B "$REPO/scripts/native_incremental_transaction.py" rollback \
          --data-root "$DATA_ROOT" --journal "$ACTIVE_NATIVE_JOURNAL"; then
          native_active_consumer_readiness "$ACTIVE_NATIVE_RELEASE_ID" || \
            echo "[Nightly] ERROR: baseline consumer readiness failed after native rollback" >&2
        else
          echo "[Nightly] ERROR: native rollback failed; recovery journal retained for operator recovery" >&2
        fi
        exit 1
      fi
      echo "[Nightly] stage=incremental-preflight status=PASS release=$ACTIVE_NATIVE_RELEASE_ID operation=$ACTIVE_NATIVE_OPERATION writer=native-in-place copyDatabase=false"
      echo "[Nightly] stage=nightly-complete status=PASS release=$ACTIVE_NATIVE_RELEASE_ID mode=incremental-native-in-place"
      log_disk_state "after-native-incremental"
      log_disk_peak
      exit 0
      ;;
    *)
      echo "[Nightly] ERROR: invalid early incremental decision: $early_status" >&2
      exit 1
      ;;
  esac
fi

forecast_provider_disk() {
  local budget_stage="${1:-stop-data}"
  local forecast_stop_data="${2:-$CURRENT}"
  local -a forecast_args
  forecast_args=(python3 "$REPO/scripts/estimate_provider_disk.py"
    --repository "$REPO" --stop-data "$forecast_stop_data" --gtfs-artifacts "$ARTIFACTS_JSON"
    --runtime-provider-ids "${HALTEWECKER_RUNTIME_PROVIDER_IDS-}"
    --normalized-cache-root "${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-$DATA_ROOT/provider-artifacts/normalized}"
    --static-artifact-root "${HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT:-$DATA_ROOT/provider-artifacts/static}")
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    forecast_args+=(--full-sqlite)
  fi
  if [[ -f "$CURRENT_RELEASE/release.json" ]]; then
    forecast_args+=(--active-release "$CURRENT_RELEASE")
  fi
  if command -v ionice >/dev/null 2>&1; then
    forecast_args=(ionice -c 3 -- "${forecast_args[@]}")
  fi
  local forecast_kb
  forecast_kb="$(nice -n 19 -- "${forecast_args[@]}")" || return 1
  if ! [[ "$forecast_kb" =~ ^[0-9]+$ ]]; then
    echo "[Nightly] ERROR: invalid provider disk forecast" >&2
    return 1
  fi
  # Recompute remaining allocations so artifacts already built are not charged
  # again. Explicit estimates can increase this bound but never lower it.
  export HALTEWECKER_PROVIDER_FORECAST_KB="$forecast_kb"
  proof_disk_preflight "$budget_stage"
}

run_build_stage() {
  diagnostics_set_stage "early-gtfs-validation"
  local austrian_window_days="${HALTEWECKER_STATIC_WINDOW_DAYS:-15}"
  if ! [[ "$austrian_window_days" =~ ^[1-9][0-9]*$ ]]; then
    echo "[StopData] ERROR: invalid static departures window length" >&2
    return 1
  fi
  local austrian_window
  austrian_window="$(python3 - "$austrian_window_days" <<'PY'
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import sys

start = datetime.now(ZoneInfo("Europe/Vienna")).date()
through = start + timedelta(days=int(sys.argv[1]) - 1)
print(start.isoformat(), through.isoformat())
PY
)" || return 1
  read -r HALTEWECKER_AUSTRIAN_WINDOW_START HALTEWECKER_AUSTRIAN_WINDOW_THROUGH <<< "$austrian_window"
  export HALTEWECKER_STATIC_WINDOW_DAYS="$austrian_window_days"
  export HALTEWECKER_AUSTRIAN_WINDOW_START HALTEWECKER_AUSTRIAN_WINDOW_THROUGH
  export HALTEWECKER_GTFS_EARLY_VALIDATION=1
  export HALTEWECKER_GTFS_VALIDATION_STARTED="$(date +%s)"
  export HALTEWECKER_GTFS_VALIDATION_WORKSPACE="$RELEASE_DIR"
  export HALTEWECKER_GTFS_FAILURE_EVENT="$RELEASE_DIR/.gtfs-failure-event.json"
  export KYIV_OPEN_DATA_CACHE_ROOT="${KYIV_OPEN_DATA_CACHE_ROOT:-$DATA_ROOT/kyiv-open-data-cache}"
  echo "[StopData] release=$RELEASE_ID stage=build started"

if [[ "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
  mkdir -p "$RELEASE_DIR" "$RELEASES"
else
  mkdir -p "$BUILD_DIR" "$RELEASES"
fi
if [[ -f "$MVO_ENV_FILE" ]]; then
  echo "[StopData] refreshing Austrian MVO GTFS sources"
  run_disk_guarded python3 "$REPO/scripts/download_austrian_gtfs.py" \
    --registry "$REPO/config/austrian-sources.json" \
    --env-file "$MVO_ENV_FILE" \
    --output "$AUSTRIAN_DATA_ROOT" \
    --window-start "$HALTEWECKER_AUSTRIAN_WINDOW_START" \
    --window-through "$HALTEWECKER_AUSTRIAN_WINDOW_THROUGH" \
    --output-json "$RELEASE_DIR/austrian-artifacts.json"
elif [[ ( "$INCREMENTAL_PRODUCTION" == "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" ) && -z "${AUSTRIAN_GTFS_URL:-}" ]]; then
  echo "[StopData] ERROR: Austria feeds were not refreshed: MVO credentials are missing at $MVO_ENV_FILE and AUSTRIAN_GTFS_URL is unset; required sources=vor,steiermark,salzburg,kaernten,ooevv,tirol,vorarlberg,linz-ag" >&2
  return 1
fi

EXTERNAL_URL_OVERRIDES=()
if [[ -n "${SWEDEN_GTFS_URL:-}" ]]; then
  EXTERNAL_URL_OVERRIDES+=(--external-gtfs-url "sweden=$SWEDEN_GTFS_URL")
fi
local austrian_fallback_url="${AUSTRIAN_GTFS_URL:-}"
if [[ -f "$RELEASE_DIR/austrian-artifacts.json" ]]; then
  austrian_fallback_url=""
fi
PREPARE_ARGS=(
  --cache-root "$CACHE_ROOT"
  --gtfs-url "$GTFS_URL"
  --swiss-gtfs-url "$SWISS_GTFS_URL"
  --nl-gtfs-url "${NL_GTFS_URL:-}"
  --austrian-gtfs-url "$austrian_fallback_url"
  --external-sources "$REPO/config/external-gtfs-sources.json"
)
if [[ ${#EXTERNAL_URL_OVERRIDES[@]} -gt 0 ]]; then
  PREPARE_ARGS+=("${EXTERNAL_URL_OVERRIDES[@]}")
fi
if [[ -n "$RAW_SNAPSHOT_MANIFEST" ]]; then
  PREPARE_ARGS+=(--raw-snapshot-manifest "$RAW_SNAPSHOT_MANIFEST")
fi
PREPARE_ARGS+=(--output "$ARTIFACTS_JSON")
PREPARE_ARGS+=(--release-root "$RELEASE_DIR")
log_disk_state "raw-download"
run_disk_guarded python3 "$REPO/scripts/prepare_gtfs_artifacts.py" "${PREPARE_ARGS[@]}"
export HALTEWECKER_PREPARED_GTFS_MANIFEST="$ARTIFACTS_JSON"
VBB_INPUT_URL="${VBB_GTFS_URL:-https://unternehmen.vbb.de/fileadmin/user_upload/VBB/Dokumente/API-Datensaetze/gtfs-mastscharf/GTFS.zip}"
RNV_INPUT_URL="${RNV_GTFS_URL:-https://gtfs-sandbox-dds.rnv-online.de/latest/gtfs.zip}"
log_disk_state "raw-extract"
run_disk_guarded python3 "$REPO/scripts/prepare_custom_gtfs_artifacts.py" \
  --cache-root "$CACHE_ROOT" \
  --vbb-url "$VBB_INPUT_URL" \
  --rnv-url "$RNV_INPUT_URL" \
  --output "$CUSTOM_ARTIFACTS_JSON"
python3 -B "$REPO/scripts/gtfs_failure_report.py" checkpoint "$RELEASE_DIR" "$REPO" "$HALTEWECKER_GTFS_VALIDATION_STARTED"
if [[ -f "$RELEASE_DIR/kyiv-supplemental-stop-catalog.json" ]]; then
  export HALTEWECKER_PINNED_KYIV_STOP_CATALOG="$RELEASE_DIR/kyiv-supplemental-stop-catalog.json"
fi
diagnostics_set_stage "stop-data-build"
BUILD_FINGERPRINT="$(python3 "$REPO/scripts/build_fingerprint.py" --repository "$REPO")"
echo "[StopData] release=$RELEASE_ID buildFingerprint=$BUILD_FINGERPRINT"

ARTIFACT_VALUES=()
while IFS= read -r artifact_value; do
  ARTIFACT_VALUES+=("$artifact_value")
done < <(python3 - "$ARTIFACTS_JSON" <<'PY'
import json
import sys

payload = json.load(open(sys.argv[1], encoding="utf-8"))
sources = payload["sources"]
print(sources["germany"]["path"])
print(sources["swiss"]["path"])
print(sources.get("netherlands", {}).get("path", ""))
print(payload.get("nlFailure") or "")
print(sources.get("austria", {}).get("path", ""))
for source_id, entry in sorted(payload.get("external", {}).items()):
    if isinstance(entry, dict) and entry.get("path"):
        print(f"external:{source_id}={entry['path']}")
PY
)
GTFS_URL="${ARTIFACT_VALUES[0]}"
SWISS_GTFS_URL="${ARTIFACT_VALUES[1]}"
NL_GTFS_URL="${ARTIFACT_VALUES[2]}"
NL_SOURCE_FAILED="${ARTIFACT_VALUES[3]}"
AUSTRIAN_GTFS_URL="${ARTIFACT_VALUES[4]}"
GTFS_SOURCE_SHA256="$(python3 - "$ARTIFACTS_JSON" <<'PY'
import json
import sys

entry = json.load(open(sys.argv[1], encoding="utf-8"))["sources"]["germany"]
digest = entry.get("sha256")
if isinstance(digest, str) and len(digest) == 64:
    print(digest)
PY
)"
EXTERNAL_GTFS_ARGS=()
for value in "${ARTIFACT_VALUES[@]:5}"; do
  EXTERNAL_GTFS_ARGS+=(--external-gtfs-url "${value#external:}")
done

CUSTOM_ARTIFACT_VALUES=()
while IFS= read -r artifact_value; do
  CUSTOM_ARTIFACT_VALUES+=("$artifact_value")
done < <(python3 - "$CUSTOM_ARTIFACTS_JSON" <<'PY'
import json
import sys

payload = json.load(open(sys.argv[1], encoding="utf-8"))
for source_id in ("vbb", "rnv"):
    print(payload["sources"][source_id]["path"])
PY
)
VBB_GTFS_ARTIFACT="${CUSTOM_ARTIFACT_VALUES[0]}"
RNV_GTFS_ARTIFACT="${CUSTOM_ARTIFACT_VALUES[1]}"

if [[ "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
  mkdir -p "$RELEASE_DIR" "$RELEASES"
else
  mkdir -p "$BUILD_DIR" "$RELEASES"
fi

# Map provider env vars to repeatable --external-gtfs-url providerID=URL args.
# Add future countries here without changing build_stop_packages.py.
run_build_stop_packages() {
  local nl_url="${1-}"
  local -a cmd
  cmd=(
    python3 "$REPO/scripts/cached_build_stop_packages.py"
    --gtfs-url "$GTFS_URL"
    --gtfs-sha256 "$GTFS_SOURCE_SHA256"
    --swiss-gtfs-url "$SWISS_GTFS_URL"
    --austrian-sources "$REPO/config/austrian-sources.json"
    --external-gtfs-sources "$REPO/config/external-gtfs-sources.json"
  )
  if [[ -f "$RELEASE_DIR/austrian-artifacts.json" ]]; then
    cmd+=(--austrian-gtfs-dir "$AUSTRIAN_DATA_ROOT" --austrian-artifacts "$RELEASE_DIR/austrian-artifacts.json")
  else
    cmd+=(--austrian-gtfs-url "${AUSTRIAN_GTFS_URL:-}")
  fi
  cmd+=(--vbb-gtfs-url "$VBB_GTFS_ARTIFACT")
  cmd+=(--rnv-gtfs-url "$RNV_GTFS_ARTIFACT")
  cmd+=(--kyiv-cache-root "${KYIV_OPEN_DATA_CACHE_ROOT:-$DATA_ROOT/kyiv-open-data-cache}")
  cmd+=(--gtfs-cache-root "$CACHE_ROOT")
  cmd+=(--previous-stop-data "$CURRENT")
  if [ -n "$nl_url" ]; then
    cmd+=(--nl-gtfs-url "$nl_url")
  fi
  if [[ ${#EXTERNAL_GTFS_ARGS[@]} -gt 0 ]]; then
    cmd+=("${EXTERNAL_GTFS_ARGS[@]}")
  fi
  cmd+=(--output "$BUILD_DIR")
  if [[ -n "${NL_GTFS_URL:-}" && ( "$UNIFIED_SQLITE_PIPELINE" == "1" || ( "$INCREMENTAL_PRODUCTION" != "1" && "$INCREMENTAL_NO_ACTIVATE" != "1" ) ) ]]; then
    cmd+=(--allow-nl-failure)
  fi
  local sqlite_departures_only=0
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" || ( "$INCREMENTAL_NO_ACTIVATE" == "1" && "$FROZEN_COMMON_STOP_DATA" != "1" ) ]]; then
    sqlite_departures_only=1
  fi
  HALTEWECKER_EXTERNAL_DEPARTURES_SQLITE_ONLY="$sqlite_departures_only" \
    run_disk_guarded "${cmd[@]}"
}

if [[ "$INCREMENTAL_PRODUCTION" == "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" || "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  # Acquisition pins the actual inputs; reject the resulting allocation peak
  # before stop-data, normalized artifacts, shards or fallback SQL are built.
  forecast_provider_disk
fi

run_build_stop_packages "${NL_GTFS_URL:-}"

if [[ "${FORCE_PRESERVE_NL:-0}" = "1" || -n "$NL_SOURCE_FAILED" || -f "$BUILD_DIR/.nl-failure" ]]; then
  if [[ "$INCREMENTAL_PRODUCTION" == "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" || "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    echo "[StopData] ERROR: Netherlands GTFS refresh/build failed; stale Dutch assets cannot enter a full-update candidate" >&2
    return 1
  fi
  test -d "$CURRENT"
  echo "[StopData] release=$RELEASE_ID preserving last validated Dutch assets"
  run_disk_guarded python3 "$REPO/scripts/preserve_nl_assets.py" \
    --current "$CURRENT" \
    --output "$BUILD_DIR" \
    --cities "$REPO/config/cities.json"
  rm -f "$BUILD_DIR/.nl-failure"
fi

SWISS_INDEX_STARTED=$SECONDS
run_disk_guarded python3 "$REPO/scripts/build_swiss_departure_index.py" \
  --gtfs-url "$SWISS_GTFS_URL" \
  --output "$BUILD_DIR/swiss-static"
echo "[StopData] source=swiss stage=departure-index duration=$(elapsed_seconds "$SWISS_INDEX_STARTED")"

test -f "$BUILD_DIR/manifest.json"
test -f "$BUILD_DIR/transit-radar-cities.json"
test -f "$BUILD_DIR/swiss-static/manifest.json"
test -f "$BUILD_DIR/provenance/input-artifacts.json"
if [[ -f "$MVO_ENV_FILE" ]]; then
  python3 "$REPO/scripts/validate_austrian_stop_packages.py" \
    --stop-data "$BUILD_DIR" \
    --registry "$REPO/config/austrian-sources.json"
fi

log_disk_state "stop-data-build"
echo "[StopData] release=$RELEASE_ID stage=build duration=$(elapsed_seconds "$TOTAL_STARTED")"
}
run_candidate_validation() {
  diagnostics_set_stage "stop-data-validation"
  VALIDATION_STARTED=$SECONDS
  test -f "$CUSTOM_ARTIFACTS_JSON"
if [[ -f "$MVO_ENV_FILE" ]]; then
  test -f "$RELEASE_DIR/austrian-artifacts.json"
fi
python3 - "$BUILD_DIR/manifest.json" "$RELEASE_ID" "$RELEASE_DIR/release-metadata.json" "$BUILD_FINGERPRINT" "$ARTIFACTS_JSON" "$CURRENT_RELEASE" "$REPO" "$REUSE_STOP_DATA" "$REUSED_STOP_DATA_SOURCE" <<'PY'
import json
import re
import stat
import sys
from pathlib import Path

manifest_path = Path(sys.argv[1])
release_id = sys.argv[2]
metadata_path = Path(sys.argv[3])
build_fingerprint = sys.argv[4]
artifacts_path = Path(sys.argv[5])
previous_release_link = Path(sys.argv[6])
repository_root = Path(sys.argv[7])
reuse_stop_data = sys.argv[8] == "1"
candidate_root = manifest_path.parent.parent
artifact_release_root = (
    Path(sys.argv[9]).resolve().parent
    if reuse_stop_data
    else artifacts_path.resolve().parent
)

def check_cached_artifact_reference(source_id, entry, base_dir):
    digest = entry.get("sha256")
    size = entry.get("size")
    raw_path = entry.get("path")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise SystemExit(f"GTFS artifact checksum provenance is missing for {source_id}")
    if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
        raise SystemExit(f"GTFS artifact size provenance is missing for {source_id}")
    if not isinstance(raw_path, str) or not raw_path:
        raise SystemExit(f"GTFS artifact path is missing for {source_id}")
    path = Path(raw_path)
    if not path.is_absolute():
        path = base_dir / path
    try:
        info = path.lstat()
    except OSError as error:
        raise SystemExit(f"GTFS artifact path is unavailable for {source_id}") from error
    if not stat.S_ISREG(info.st_mode):
        raise SystemExit(f"GTFS artifact is not a regular file for {source_id}")
    if info.st_size != size:
        raise SystemExit(f"GTFS artifact size/path mismatch for {source_id}")
    return path

manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if not isinstance(manifest.get("cities"), list) or not manifest["cities"]:
    raise SystemExit("staged stop manifest has no cities")
manifest["releaseID"] = release_id
artifacts = json.loads(artifacts_path.read_text(encoding="utf-8"))
source_artifacts = {}
for group in ("sources", "external"):
    for source_id, entry in (artifacts.get(group) or {}).items():
        if not isinstance(entry, dict) or not entry.get("path"):
            continue
        if not isinstance(entry.get("sha256"), str) or not entry["sha256"]:
            raise SystemExit(f"GTFS artifact provenance is missing for {source_id}")
        if not isinstance(entry.get("size"), int) or entry["size"] <= 0:
            raise SystemExit(f"GTFS artifact size provenance is missing for {source_id}")
        sys.path.insert(0, str(repository_root / "scripts"))
        if source_id == "ireland":
            from ireland_artifact_snapshot import validate_ireland_release_snapshot

            try:
                validate_ireland_release_snapshot(
                    entry,
                    artifact_release_root,
                    verify_content=False,
                )
            except ValueError as error:
                raise SystemExit(str(error)) from error
        else:
            check_cached_artifact_reference(source_id, entry, artifact_release_root)
        # GTFS acquisition already checksums and validates archive bytes before this stage.
        source_artifacts[str(source_id)] = {
            "sha256": entry["sha256"],
            "size": entry.get("size"),
        }
if not source_artifacts:
    raise SystemExit("No GTFS artifact provenance was produced for stop-data")
registry_path = repository_root / "config" / "external-gtfs-sources.json"
registry = json.loads(registry_path.read_text(encoding="utf-8"))
candidate_external = artifacts.get("external") or {}
manifest_city_ids = {
    str(city.get("id"))
    for city in manifest.get("cities", [])
    if isinstance(city, dict) and city.get("id")
}
sys.path.insert(0, str(repository_root / "scripts"))
from release_integrity import unavailable_sources, validate_candidate_sources
from release_integrity import (
    validate_previous_release_sources,
)
try:
    validate_candidate_sources(
        registry, candidate_external, manifest_city_ids, repository_root
    )
except ValueError as error:
    raise SystemExit(str(error)) from error
skipped_sources = unavailable_sources(registry, candidate_external)

supplemental = {}
custom_path = candidate_root / "custom-gtfs-artifacts.json"
if custom_path.is_file():
    custom = json.loads(custom_path.read_text(encoding="utf-8"))
    for source_id, entry in (custom.get("sources") or {}).items():
        if not isinstance(entry, dict) or not entry.get("path"):
            raise SystemExit(f"Custom artifact provenance is missing for {source_id}")
        supplemental[str(source_id)] = entry
        check_cached_artifact_reference(str(source_id), entry, candidate_root)
    if set(custom.get("sources") or {}) != {"vbb", "rnv"}:
        raise SystemExit("Custom GTFS provenance must contain exactly vbb and rnv")
austria_path = candidate_root / "austrian-artifacts.json"
if austria_path.is_file():
    austria = json.loads(austria_path.read_text(encoding="utf-8"))
    expected_austria = {
        "vor", "steiermark", "salzburg", "kaernten",
        "ooevv", "tirol", "vorarlberg", "linz-ag",
    }
    actual_austria = {}
    for entry in austria.get("sources", []):
        source_id = str(entry.get("source", ""))
        if source_id in expected_austria:
            if not entry.get("sha256") or not isinstance(entry.get("size"), int):
                raise SystemExit(f"Austrian provenance is incomplete for {source_id}")
            check_cached_artifact_reference(source_id, entry, candidate_root)
            actual_austria[source_id] = entry
    if set(actual_austria) != expected_austria:
        raise SystemExit("Austrian provenance does not contain all eight configured sources")
    supplemental.update(actual_austria)
input_path = candidate_root / "stop-data" / "provenance" / "input-artifacts.json"
if input_path.is_file():
    inputs = json.loads(input_path.read_text(encoding="utf-8"))
    if unavailable_sources(registry, inputs.get("skipped", {})) != skipped_sources:
        raise SystemExit("stop-data outage provenance differs from candidate artifacts")
    for source_id, entry in (inputs.get("sources") or {}).items():
        if (
            not isinstance(entry, dict)
            or not entry.get("sha256")
            or not isinstance(entry.get("size"), int)
        ):
            raise SystemExit(f"Input provenance is incomplete for {source_id}")
        supplemental[str(source_id)] = entry
systems_path = candidate_root / "stop-data" / "transit" / "kyiv-systems.json"
if systems_path.is_file():
    systems = json.loads(systems_path.read_text(encoding="utf-8"))
    systems_source = systems.get("source") or {}
    if systems_source.get("contentDigest") and isinstance(systems_source.get("contentSize"), int):
        supplemental["kyiv-systems"] = {
            "sourceID": "kyiv-systems",
            "path": "transit/kyiv-systems.json",
            "sha256": systems_source["contentDigest"],
            "size": systems_source["contentSize"],
            "origin": "Kyiv Open Data Portal systems resources",
            "status": systems_source.get("provenanceStatus", "used"),
        }
    else:
        raise SystemExit("Kyiv systems provenance is incomplete")
artifacts["supplemental"] = supplemental
artifacts_path.write_text(
    json.dumps(artifacts, ensure_ascii=False, indent=2), encoding="utf-8"
)
old_root = (
    previous_release_link.resolve()
    if previous_release_link.is_symlink()
    else previous_release_link
)
old_artifacts_path = old_root / "gtfs-artifacts.json"
if old_artifacts_path.is_file():
    old_artifacts = json.loads(old_artifacts_path.read_text(encoding="utf-8"))
    old_primary_ids = {
        str(source_id)
        for source_id, entry in (old_artifacts.get("sources") or {}).items()
        if isinstance(entry, dict) and entry.get("path")
    }
    old_external_ids = {
        str(source_id)
        for source_id, entry in (old_artifacts.get("external") or {}).items()
        if isinstance(entry, dict) and entry.get("path")
    }
    configured_external_ids = {str(source["id"]) for source in registry}
    # The current registry declares which external feeds should still be built.
    retired_external_ids = old_external_ids - configured_external_ids - old_primary_ids
    try:
        validate_previous_release_sources(
            old_primary_ids | old_external_ids,
            set(source_artifacts),
            allowlisted=retired_external_ids | skipped_sources.keys(),
        )
    except ValueError as error:
        raise SystemExit(str(error)) from error
    retired_from_candidate = sorted(retired_external_ids - source_artifacts.keys())
    if retired_from_candidate:
        print(
            "[StopData] stage=validation retiredExternalSources=" + ",".join(retired_from_candidate),
            flush=True,
        )
if reuse_stop_data:
    if manifest.get("skippedSources", {}) != skipped_sources:
        raise SystemExit("reused stop-data source availability differs from candidate artifacts")
    if manifest.get("sourceArtifacts") != source_artifacts:
        raise SystemExit("reused stop-data source provenance differs from candidate artifacts")
    if not isinstance(manifest.get("inputProvenance"), dict):
        raise SystemExit("reused stop-data source has no inputProvenance")
else:
    manifest["sourceArtifacts"] = source_artifacts
    manifest["inputProvenance"] = supplemental
    manifest["skippedSources"] = skipped_sources
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
metadata_path.write_text(
    json.dumps(
        {
            "releaseID": release_id,
            "buildFingerprint": build_fingerprint,
            "stopManifestVersion": manifest.get("version"),
            "sourceArtifacts": source_artifacts,
            "inputProvenance": supplemental,
            "skippedSources": skipped_sources,
        },
        indent=2,
    ),
    encoding="utf-8",
)
PY
  if [[ "$REUSE_STOP_DATA" != "1" && "$FROZEN_COMMON_STOP_DATA" != "1" ]]; then
    run_disk_guarded python3 "$REPO/scripts/deduplicate_stop_data.py" \
      --source "$CURRENT" --candidate "$BUILD_DIR"
    log_disk_state "stop-data-deduplicated"
  fi
  echo "[StopData] release=$RELEASE_ID stage=validation duration=$(elapsed_seconds "$VALIDATION_STARTED")"
}

prepare_frozen_common_inputs() {
  diagnostics_set_stage "trusted-common-stop-data"
  mkdir -p "$RELEASE_DIR" "$RELEASES"
  python3 - "$TRUSTED_COMMON_STOP_DATA" "$COMMON_SNAPSHOT_FINGERPRINT" "$REPO" <<'PY'
import sys
from pathlib import Path

trusted_path = Path(sys.argv[1]).resolve()
expected_fingerprint = sys.argv[2]
repository_root = Path(sys.argv[3])
sys.path.insert(0, str(repository_root / "scripts"))
from provider_release_assembler import _validate_trusted_common_stop_data

_validate_trusted_common_stop_data(
    trusted_path,
    expected_fingerprint=expected_fingerprint,
)
PY
  python3 - "$RAW_SNAPSHOT_MANIFEST" "$ARTIFACTS_JSON" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

manifest_path = Path(sys.argv[1]).resolve()
output_path = Path(sys.argv[2])
payload = json.loads(manifest_path.read_text(encoding="utf-8"))
providers = payload.get("providers")
if isinstance(providers, list):
    entries = {
        str(entry.get("provider") or entry.get("providerID") or entry.get("id")): entry
        for entry in providers
        if isinstance(entry, dict)
    }
elif isinstance(providers, dict):
    entries = providers
else:
    entries = {}
external = {}
for provider_id, entry in entries.items():
    if not isinstance(entry, dict):
        continue
    raw_path = entry.get("path") or entry.get("rawPath")
    if not raw_path:
        continue
    path = Path(str(raw_path)).resolve()
    if not path.is_file():
        raise SystemExit(f"frozen raw snapshot path is missing: {path}")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    declared = str(entry.get("sha256") or entry.get("rawSHA256") or digest)
    if digest != declared:
        raise SystemExit(f"frozen raw snapshot SHA mismatch for {provider_id}")
    external[str(provider_id)] = {
        "path": str(path),
        "sha256": digest,
        "size": path.stat().st_size,
        "status": "frozen-snapshot",
    }
output_path.write_text(
    json.dumps({"sources": {}, "external": external, "nlFailure": None}, indent=2),
    encoding="utf-8",
)
PY
  BUILD_FINGERPRINT="$(python3 "$REPO/scripts/build_fingerprint.py" --repository "$REPO")"
  echo "[Nightly] stage=trusted-common-stop-data status=PASS path=$TRUSTED_COMMON_STOP_DATA fingerprint=$COMMON_SNAPSHOT_FINGERPRINT"
}

run_static_departures_stage() {
  if [[ "$INCREMENTAL_PRODUCTION" == "1" || "$INCREMENTAL_NO_ACTIVATE" == "1" || "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    forecast_provider_disk fallback "$BUILD_DIR"
  else
    proof_disk_preflight fallback
  fi
  diagnostics_set_stage "legacy-import"
  STATIC_STARTED=$SECONDS
  local ireland_artifacts_release_root="$RELEASE_DIR"
  if [[ "$REUSE_STOP_DATA" == "1" ]]; then
    ireland_artifacts_release_root="${REUSED_STOP_DATA_SOURCE%/stop-data}"
  fi
  local austrian_artifacts_json=""
  if [[ -f "$ireland_artifacts_release_root/austrian-artifacts.json" ]]; then
    austrian_artifacts_json="$ireland_artifacts_release_root/austrian-artifacts.json"
  fi
  STATIC_FALLBACK_SHARD_PROVIDER_IDS="" \
IRELAND_ARTIFACTS_RELEASE_ROOT="$ireland_artifacts_release_root" \
AUSTRIAN_GTFS_ARTIFACTS_JSON="$austrian_artifacts_json" \
  EXTERNAL_GTFS_ARTIFACTS_JSON="$ARTIFACTS_JSON" \
STOP_DATA_PATH="$BUILD_DIR" \
NEXT_DATABASE_PATH="$RELEASE_DIR/departures-next.sqlite" \
RELEASE_ID="$RELEASE_ID" \
SKIP_ACTIVATION=1 \
  "$STATIC_DEPARTURES_PIPELINE"
  python3 "$REPO/scripts/validate_release_consistency.py" \
    --release-dir "$RELEASE_DIR" --database "$RELEASE_DIR/departures-next.sqlite"
  python3 - "$RELEASE_DIR/departures-next.sqlite" "$RELEASE_DIR/departures.sqlite" <<'PY'
import os
import sys
from pathlib import Path

source, destination = map(Path, sys.argv[1:])
if destination.exists() or destination.is_symlink():
    if not destination.is_file() or destination.is_symlink():
        raise SystemExit(f"unsafe existing departures database path: {destination}")
os.replace(source, destination)
PY

  echo "[StaticDepartures] release=$RELEASE_ID stage=import duration=$(elapsed_seconds "$STATIC_STARTED")"

if [ -n "${SWEDEN_GTFS_URL:-}" ]; then
  for sweden_city in stockholm malmo goteborg uppsala vaxjo helsingborg linkoping jonkoping orebro vasteras; do
    test -f "$BUILD_DIR/stops/$sweden_city.json"
    test -f "$BUILD_DIR/routes/$sweden_city.json"
  done
  python3 - "$REPO" "$RELEASE_DIR/departures.sqlite" <<'PY'
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, sys.argv[1])
from scripts.static_departures_coverage import scheduled_stop

database = Path(sys.argv[2]).resolve(strict=True)
cities = (
    "stockholm", "malmo", "goteborg", "uppsala", "vaxjo",
    "helsingborg", "linkoping", "jonkoping", "orebro", "vasteras",
)
today = datetime.now(ZoneInfo("Europe/Stockholm")).date()
with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
    prefixes = ("",)
    for city in cities:
        mode = connection.execute(
            "SELECT stop_id_prefix FROM provider_city_modes "
            "WHERE provider_id=? AND city_id=?",
            ("sweden", city),
        ).fetchone()
        city_prefixes = ("", str(mode[0])) if mode and mode[0] else prefixes
        stop_id = scheduled_stop(
            connection,
            city,
            city_prefixes,
            catalog="provider_city_stops",
            today=today,
            through=today + timedelta(days=1),
            provider_id="sweden",
            timezone_name="Europe/Stockholm",
        )
        if stop_id is None:
            raise SystemExit(f"candidate SQLite has no current or next-day schedule for Sweden city {city}")
print("[StaticDepartures] Sweden candidate SQLite schedules validated")
PY
  python3 - "$BUILD_DIR/manifest.json" "$BUILD_DIR/transit-radar-cities.json" <<'PY'
import json
import sys

manifest = json.load(open(sys.argv[1], encoding="utf-8"))
radar = json.load(open(sys.argv[2], encoding="utf-8"))
expected = {
    "stockholm", "malmo", "goteborg", "uppsala", "vaxjo",
    "helsingborg", "linkoping", "jonkoping", "orebro", "vasteras",
}
manifest_ids = [city.get("id") for city in manifest.get("cities", [])]
radar_ids = [city.get("appCityID") for city in radar.get("cities", [])]
if any(manifest_ids.count(city_id) != 1 for city_id in expected):
    raise SystemExit("manifest must contain every Swedish city exactly once")
if not expected.issubset(manifest_ids):
    raise SystemExit("manifest is missing a Swedish city")
if any(radar_ids.count(city_id) != 1 for city_id in expected):
    raise SystemExit("transit-radar-cities must contain every Swedish city exactly once")
if not expected.issubset(radar_ids):
    raise SystemExit("transit-radar-cities is missing a Swedish city")
print("[StopData] Sweden external packages validated")
PY
fi

if [[ -d "$RELEASE_DIR/external-artifacts/ireland" ]]; then
  for ireland_city in dublin cork galway limerick waterford; do
    test -f "$BUILD_DIR/stops/$ireland_city.json"
    test -f "$BUILD_DIR/routes/$ireland_city.json"
    if [[ "$UNIFIED_SQLITE_PIPELINE" != "1" ]]; then
      test -f "$BUILD_DIR/departures/$ireland_city.json"
    fi
  done
  python3 - "$BUILD_DIR/manifest.json" "$BUILD_DIR/transit-radar-cities.json" <<'PY'
import json
import sys

manifest = json.load(open(sys.argv[1], encoding="utf-8"))
radar = json.load(open(sys.argv[2], encoding="utf-8"))
expected = {"dublin", "cork", "galway", "limerick", "waterford"}
manifest_ids = {city.get("id") for city in manifest.get("cities", [])}
radar_ids = {city.get("appCityID") for city in radar.get("cities", [])}
if not expected.issubset(manifest_ids) or not expected.issubset(radar_ids):
    raise SystemExit("Ireland stop or radar manifest is incomplete")
print("[StopData] Ireland external packages validated")
PY
fi
}

if [[ "$RUN_MODE" == "normal" ]]; then
  if [[ "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
    prepare_frozen_common_inputs
    echo "[Nightly] stage=stop-data-build status=SKIPPED release=$RELEASE_ID reason=trusted-common-stop-data"
  elif [[ "$REUSE_STOP_DATA" == "1" ]]; then
    echo "[Nightly] stage=stop-data-build status=SKIPPED release=$RELEASE_ID reason=reuse-stop-data"
  else
    echo "[Nightly] stage=stop-data-build status=started release=$RELEASE_ID"
    run_build_stage
    echo "[Nightly] stage=stop-data-build status=PASS release=$RELEASE_ID"
  fi
  if [[ "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
    echo "[StopData] release=$RELEASE_ID state persistence skipped for trusted frozen stop-data"
  elif [[ "$REUSE_STOP_DATA" != "1" ]]; then
    persist_release_stage "build"
  else
    echo "[StopData] release=$RELEASE_ID state persistence skipped for read-only reused stop-data"
  fi
  if [[ "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
    echo "[Nightly] stage=validation status=PASS release=$RELEASE_ID reason=trusted-common-stop-data"
  else
    echo "[Nightly] stage=validation status=started release=$RELEASE_ID"
    run_candidate_validation
    log_disk_state "stop-data-validation"
    echo "[Nightly] stage=validation status=PASS release=$RELEASE_ID"
    if [[ "$REUSE_STOP_DATA" != "1" ]]; then
      persist_release_stage "candidate-validation"
    fi
  fi
  log_disk_state "after-stop-data"
  if [[ "$STOP_DATA_ONLY" == "1" ]]; then
    diagnostics_set_stage "stop-data-only"
    echo "[Nightly] stage=stop-data-validation status=PASS release=$RELEASE_ID"
    echo "[Nightly] stage=legacy-import status=SKIPPED release=$RELEASE_ID reason=stop-data-only"
    STOP_DATA_SIZE_BYTES="$(du -skL "$BUILD_DIR" | awk '{print $1 * 1024; exit}')"
    echo "[Nightly] stage=stop-data-only status=PASS release=$RELEASE_ID path=$BUILD_DIR size_bytes=$STOP_DATA_SIZE_BYTES buildFingerprint=$BUILD_FINGERPRINT"
    log_disk_peak
    exit 0
  fi
  echo "[Nightly] stage=legacy-import status=started release=$RELEASE_ID"
  run_static_departures_stage
  if [[ "$REUSE_STOP_DATA" == "1" ]]; then
    verify_reused_stop_data_unchanged
  fi
  echo "[Nightly] stage=legacy-import status=PASS release=$RELEASE_ID"
  if [[ "$REUSE_STOP_DATA" == "1" || "$FROZEN_COMMON_STOP_DATA" == "1" ]]; then
    echo "[StopData] release=$RELEASE_ID state persistence skipped for read-only stop-data reference"
  else
    persist_release_stage "static-departures"
  fi
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    validate_full_sqlite_candidate || exit 1
  fi
else
  inspect_resume
  if [[ "$RESUME_STATUS" == "already-active" ]]; then
    if [[ "$RESUME_COMPLETED_STAGE" != "commit" ]]; then
      persist_release_stage "commit"
    fi
    echo "[StopData] release=$RELEASE_ID resume=true already-active; state reconciled without activation"
    exit 0
  fi
  case "$RESUME_COMPLETED_STAGE" in
    build)
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=build"
      run_candidate_validation
      persist_release_stage "candidate-validation"
      run_static_departures_stage
      persist_release_stage "static-departures"
      ;;
    candidate-validation)
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=build"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=candidate-validation"
      run_static_departures_stage
      persist_release_stage "static-departures"
      ;;
    static-departures)
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=build"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=candidate-validation"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=static-departures"
      ;;
    handoff-readiness)
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=build"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=candidate-validation"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=static-departures"
      echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=handoff-readiness"
      ;;
    *)
      echo "[StopData] ERROR: unsupported resume stage: $RESUME_COMPLETED_STAGE" >&2
      exit 1
      ;;
  esac
fi

if [[ "$RUN_MODE" == "resume" && "$UNIFIED_SQLITE_PIPELINE" == "1" &&
      ( "$RESUME_COMPLETED_STAGE" == "static-departures" || "$RESUME_COMPLETED_STAGE" == "handoff-readiness" ) ]]; then
  echo "[StopData] release=$RELEASE_ID resume=true revalidating full SQLite candidate and consumer images"
  validate_full_sqlite_candidate || exit 1
fi

if [[ "$INCREMENTAL_PRODUCTION" == "1" || ( "$INCREMENTAL_NO_ACTIVATE" == "1" && "$UNIFIED_SQLITE_PIPELINE" != "1" ) ]]; then
  forecast_provider_disk provider-artifacts "$BUILD_DIR"
  log_disk_state "incremental-start"
  diagnostics_set_stage "incremental-provider"
  NORMALIZED_CACHE_ROOT="${HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT:-${DATA_ROOT}/provider-artifacts/normalized}"
  STATIC_ARTIFACT_ROOT="${HALTEWECKER_STATIC_PROVIDER_ARTIFACT_ROOT:-${DATA_ROOT}/provider-artifacts/static}"
  INCREMENTAL_STARTED=$SECONDS
  echo "[Nightly] stage=incremental-provider status=started release=$RELEASE_ID"
  INCREMENTAL_ARGS=(
    --repository-root "$REPO"
    --release-id "$RELEASE_ID"
    --releases-root "$INCREMENTAL_RELEASES_ROOT"
    --stop-data "$BUILD_DIR"
    --gtfs-artifacts "$ARTIFACTS_JSON"
    --normalized-cache-root "$NORMALIZED_CACHE_ROOT"
    --static-artifact-root "$STATIC_ARTIFACT_ROOT"
    --runtime-provider-ids "${HALTEWECKER_RUNTIME_PROVIDER_IDS:-germany}"
  )
  if [[ -n "$RAW_SNAPSHOT_MANIFEST" ]]; then
    INCREMENTAL_ARGS+=(--raw-snapshot-manifest "$RAW_SNAPSHOT_MANIFEST")
  fi
  if [[ -n "$COMMON_SNAPSHOT_FINGERPRINT" ]]; then
    INCREMENTAL_ARGS+=(--common-snapshot-fingerprint "$COMMON_SNAPSHOT_FINGERPRINT")
  fi
  if [[ -n "$TRUSTED_COMMON_STOP_DATA" ]]; then
    INCREMENTAL_ARGS+=(--trusted-common-stop-data "$TRUSTED_COMMON_STOP_DATA")
  fi
  INCREMENTAL_ARGS+=(--result-json "$RELEASE_DIR/incremental-result.json")
  if [[ "$INCREMENTAL_PRODUCTION" == "1" || ( "$INCREMENTAL_NO_ACTIVATE" == "1" && "$UNIFIED_SQLITE_PIPELINE" != "1" && "$FROZEN_COMMON_STOP_DATA" != "1" ) ]]; then
    if [[ ! -s "$RELEASE_DIR/departures.sqlite" ]]; then
      echo "[Nightly] ERROR: fallback database is missing before release assembly" >&2
      exit 1
    fi
    INCREMENTAL_ARGS+=(--fallback-database "$RELEASE_DIR/departures.sqlite")
  fi
  (
    cd "$REPO"
    run_disk_guarded python3 -m scripts.run_incremental_provider_pipeline \
      "${INCREMENTAL_ARGS[@]}"
  )
  python3 - "$RELEASE_DIR/incremental-result.json" "$RELEASE_ID" "$BUILD_DIR" "$BUILD_FINGERPRINT" "$FROZEN_COMMON_STOP_DATA" <<'PY'
import json
import sys
from pathlib import Path

result_path = Path(sys.argv[1])
release_id = sys.argv[2]
stop_data_path = Path(sys.argv[3]).resolve()
expected_fingerprint = sys.argv[4]
frozen_common_stop_data = sys.argv[5] == "1"
result = json.loads(result_path.read_text(encoding="utf-8"))
if result.get("releaseID") != release_id:
    raise SystemExit("incremental result releaseID does not match stop-data releaseID")
stop_data = result.get("stopData")
if not isinstance(stop_data, dict):
    raise SystemExit("incremental result has no stopData metadata")
if not frozen_common_stop_data and stop_data.get("releaseID") != release_id:
    raise SystemExit("incremental result stop-data generation does not match releaseID")
if not frozen_common_stop_data and stop_data.get("buildFingerprint") != expected_fingerprint:
    raise SystemExit("incremental result stop-data fingerprint does not match current build")
if Path(str(stop_data.get("path", ""))).resolve() != stop_data_path:
    raise SystemExit("incremental result stop-data path does not match fresh generation")
candidate = Path(str(result.get("releaseDirectory", ""))).resolve()
if not candidate.is_dir() or not (candidate / "release.json").is_file():
    raise SystemExit("incremental result candidate is not a published release")
print(
    "[Nightly] stage=incremental-metadata status=PASS "
    f"release={release_id} candidate={candidate} fingerprint={expected_fingerprint}"
)
PY
  INCREMENTAL_RELEASE_DIR="$(python3 - "$RELEASE_DIR/incremental-result.json" <<'PY'
import json
import sys
from pathlib import Path

result = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
print(Path(str(result["releaseDirectory"])).resolve())
PY
)"
  if [[ "$REUSE_STOP_DATA" == "1" ]]; then
    verify_reused_stop_data_unchanged
  fi
  echo "[Nightly] stage=incremental-provider status=PASS release=$RELEASE_ID duration=$((SECONDS - INCREMENTAL_STARTED))s"
  log_disk_state "incremental-complete"
  echo "[Nightly] stage=assembly status=PASS release=$RELEASE_ID mode=incremental-candidate"
  if [[ "$NO_ACTIVATE" == "1" ]]; then
    validate_incremental_source_freshness || exit 1
    echo "[Nightly] stage=consumer-preflight status=NOT_RUN release=$RELEASE_ID activation=NOT_RUN"
    echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=production-shaped-no-activate activation=NOT_RUN"
    log_disk_state "after"
    log_disk_peak
    exit 0
  fi
  if [[ "$INCREMENTAL_PRODUCTION" == "1" ]]; then
    if ! activate_incremental_production; then
      exit 1
    fi
    activation_mode="FULL_INCREMENTAL"
    if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then activation_mode="NOT_RUN"; fi
    echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=incremental-production activation=$activation_mode"
    log_disk_state "after"
    log_disk_peak
    exit 0
  fi
fi

if [[ "$NO_ACTIVATE" == "1" && "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  echo "[Nightly] stage=nightly-complete status=PASS release=$RELEASE_ID mode=full-sqlite-no-activate activation=NOT_RUN"
  log_disk_state "after"
  log_disk_peak
  exit 0
fi

OLD_RELEASE_TARGET=""
if [[ -L "$CURRENT_RELEASE" ]]; then
  OLD_RELEASE_TARGET="$(readlink "$CURRENT_RELEASE")"
fi
diagnostics_set_stage "handoff-readiness"
if [[ "$RUN_MODE" == "normal" || "$RESUME_COMPLETED_STAGE" != "handoff-readiness" ]]; then
  if ! prepare_runtime; then
    exit 1
  fi
  persist_release_stage "handoff-readiness"
else
  echo "[StopData] release=$RELEASE_ID resume=true skipping_completed_stage=handoff-readiness"
fi
if [[ "${HALTEWECKER_ACTIVATION_DRY_RUN:-0}" == "1" ]]; then
  echo "[Nightly] stage=activation status=PASS mode=DRY_RUN pointerSwitch=NOT_RUN"
  log_disk_state "after"
  log_disk_peak
  exit 0
fi
if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  if ! capture_full_sqlite_activation_state; then
    echo "[Nightly] stage=activation status=FAIL reason=pre-activation-state-check" >&2
    exit 1
  fi
fi
mkdir -p "$ROLLBACK"
if [[ -d "$CURRENT" && ! -L "$CURRENT" ]]; then
  mv "$CURRENT" "$ROLLBACK/stop-data"
fi
if [[ -f "$DEPARTURES_CURRENT" && ! -L "$DEPARTURES_CURRENT" ]]; then
  mv "$DEPARTURES_CURRENT" "$ROLLBACK/departures.sqlite"
fi
if [[ -z "$OLD_RELEASE_TARGET" && -e "$ROLLBACK/stop-data" ]]; then
  LEGACY_RELEASE_ID="legacy-$RELEASE_ID"
  mkdir -p "$RELEASES/$LEGACY_RELEASE_ID"
  mv "$ROLLBACK/stop-data" "$RELEASES/$LEGACY_RELEASE_ID/stop-data"
  if [[ -e "$ROLLBACK/departures.sqlite" ]]; then
    mv "$ROLLBACK/departures.sqlite" "$RELEASES/$LEGACY_RELEASE_ID/departures.sqlite"
  elif [[ -e "$DEPARTURES_CURRENT" ]]; then
    OLD_DATABASE_PATH="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$DEPARTURES_CURRENT")"
    ln -s "$OLD_DATABASE_PATH" "$RELEASES/$LEGACY_RELEASE_ID/departures.sqlite"
  fi
  OLD_RELEASE_TARGET="releases/$LEGACY_RELEASE_ID"
fi
diagnostics_set_stage "commit"
COMMIT_STARTED=$SECONDS
echo "[StopData] release=$RELEASE_ID stage=commit started"
if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  local_rollback_pointer="${HALTEWECKER_ROLLBACK_POINTER:-$DATA_ROOT/rollback}"
  if ! replace_link "$CURRENT" "current-release/stop-data" || \
     ! replace_link "$local_rollback_pointer" "$OLD_RELEASE_TARGET" || \
     ! replace_link "$CURRENT_RELEASE" "releases/$RELEASE_ID" || \
     ! replace_link "$DEPARTURES_CURRENT" "releases/$RELEASE_ID/departures.sqlite"; then
    echo "[StopData] ERROR: release=$RELEASE_ID pointer activation failed; restoring previous release" >&2
    rollback_incremental_consumers "$OLD_RELEASE_TARGET" "$OLD_RELEASE_ID" || \
      echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    exit 1
  fi
else
  replace_link "$CURRENT" "current-release/stop-data"
  replace_link "$CURRENT_RELEASE" "releases/$RELEASE_ID"
  replace_link "$DEPARTURES_CURRENT" "releases/$RELEASE_ID/departures.sqlite"
fi

if ! activate_runtime; then
  echo "[StopData] ERROR: release=$RELEASE_ID readiness failed; restoring previous release" >&2
  if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
    rollback_incremental_consumers "$OLD_RELEASE_TARGET" "$OLD_RELEASE_ID" || \
      echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
  elif [[ -n "$OLD_RELEASE_TARGET" ]]; then
    replace_link "$CURRENT_RELEASE" "$OLD_RELEASE_TARGET"
    replace_link "$CURRENT" "current-release/stop-data"
    replace_link "$DEPARTURES_CURRENT" "$OLD_RELEASE_TARGET/departures.sqlite"
  else
    rm -f "$CURRENT_RELEASE" "$CURRENT" "$DEPARTURES_CURRENT"
    [[ -e "$ROLLBACK/stop-data" ]] && mv "$ROLLBACK/stop-data" "$CURRENT"
    [[ -e "$ROLLBACK/departures.sqlite" ]] && mv "$ROLLBACK/departures.sqlite" "$DEPARTURES_CURRENT"
  fi
  exit 1
fi
if [[ "$UNIFIED_SQLITE_PIPELINE" == "1" ]]; then
  if ! activate_route_recall_shared_sqlite || \
     ! haltewecker_activation_readiness "$RELEASE_ID" "legacy" "candidate"; then
    echo "[StopData] ERROR: release=$RELEASE_ID shared consumer readiness failed; restoring previous release" >&2
    rollback_incremental_consumers "$OLD_RELEASE_TARGET" "$OLD_RELEASE_ID" || \
      echo "[Nightly] ERROR: rollback readiness failed; operator recovery required" >&2
    exit 1
  fi
fi

# Publish the handoff only after the release has passed runtime readiness and
# all canonical release pointers have been activated.
replace_link "$STATIC_DEPARTURES_RELEASE" "releases/$RELEASE_ID"

if ! remove_persistent_rollback_links; then
  echo "[Nightly] ERROR: release is active but rollback-link cleanup failed" >&2
  exit 1
fi
persist_release_stage "commit"
if [[ -f "$RELEASE_DIR/.gtfs-unavailable.json" ]]; then
  write_pipeline_gtfs_report 0
fi
for report_scratch in .gtfs-failure-event.json .gtfs-unavailable.json; do
  if [[ -f "$RELEASE_DIR/$report_scratch" ]]; then
    unlink -- "$RELEASE_DIR/$report_scratch"
  fi
done
echo "[StopData] release=$RELEASE_ID stage=commit duration=$(elapsed_seconds "$COMMIT_STARTED")"
echo "[StopData] release=$RELEASE_ID total duration=$(elapsed_seconds "$TOTAL_STARTED")"
