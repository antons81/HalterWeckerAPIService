#!/usr/bin/env bash
set -euo pipefail

SYSTEMCTL_BIN="${SYSTEMCTL_BIN:-systemctl}"
FLOCK_BIN="${FLOCK_BIN:-flock}"
LSOF_BIN="${LSOF_BIN:-lsof}"
DOCKER_BIN="${DOCKER_BIN:-docker}"
RUNUSER_BIN="${RUNUSER_BIN:-runuser}"
DRY_RUN="${HALTEWECKER_CLEANUP_DRY_RUN:-0}"
for argument in "$@"; do
    case "$argument" in
        --dry-run)
            DRY_RUN=1
            ;;
        --help|-h)
            echo "Usage: $0 [--dry-run]"
            echo "Without arguments, apply the configured cleanup policy."
            exit 0
            ;;
        *)
            echo "Unknown argument: $argument. Use --help." >&2
            exit 64
            ;;
    esac
done

DATA_ROOT="${DATA_ROOT:-/srv/haltewecker/data}"
DATA="$(cd "$DATA_ROOT" && pwd -P)"
RELEASES="$DATA/releases"
DEPARTURE_RELEASES="$DATA/departures/releases"
ROLLBACK_ROOT="$DATA/temp/current-rollback"
if [[ "$DRY_RUN" != "0" && "$DRY_RUN" != "1" ]]; then
    echo "Cleanup mode must be 0 or 1" >&2
    exit 64
fi
ABANDONED_RELEASE_MAX_AGE_HOURS="${HALTEWECKER_ABANDONED_RELEASE_MAX_AGE_HOURS:-12}"
PIPELINE_REPO="${HALTEWECKER_PIPELINE_REPO:-/srv/haltewecker/pipeline/HalterWeckerAPIService}"
GTFS_CACHE_ROOT="${GTFS_CACHE_ROOT:-$DATA/cache/gtfs}"
GTFS_ORPHAN_TEMP_MAX_AGE_HOURS="${HALTEWECKER_GTFS_ORPHAN_TEMP_MAX_AGE_HOURS:-24}"
PARTITION_MAX_AGE_HOURS="${HALTEWECKER_PARTITION_MAX_AGE_HOURS:-12}"
RECLAIMABLE_BYTES=0
CLEANUP_HEARTBEAT_PID=""
CLEANUP_STARTED_AT="$(date +%s)"

available_bytes() {
    python3 -c 'import os, sys; v = os.statvfs(sys.argv[1]); print(v.f_bavail * v.f_frsize)' "$DATA"
}

pipeline_event() {
    local event="$1" elapsed="$2" details="$3"
    python3 -B "$PIPELINE_REPO/scripts/pipeline_observability.py" \
        --event "$event" --operation cleanup --stage scheduled-cleanup \
        --elapsed-seconds "$elapsed" --details-json "$details"
}

report_disk_balance() {
    local exit_status=$?
    trap - EXIT
    if [[ -n "$CLEANUP_HEARTBEAT_PID" ]]; then
        kill "$CLEANUP_HEARTBEAT_PID" 2>/dev/null || true
        wait "$CLEANUP_HEARTBEAT_PID" 2>/dev/null || true
        CLEANUP_HEARTBEAT_PID=""
    fi
    local after
    [[ -z "${ordered_candidates:-}" ]] || rm -f -- "$ordered_candidates"
    if after="$(available_bytes)" && [[ "$available_before" =~ ^[0-9]+$ ]]; then
        echo "[CleanupDisk] mode=$DRY_RUN available_before_bytes=$available_before available_after_bytes=$after available_delta_bytes=$((after - available_before)) scope=data-filesystem includes_concurrent_io=true"
        local delta=$((after - available_before))
    else
        echo "[CleanupDisk] status=unavailable scope=data-filesystem"
        after="null"
        local delta="null"
    fi
    local outcome="completed"
    (( exit_status == 0 )) || outcome="failed"
    local elapsed=$(( $(date +%s) - CLEANUP_STARTED_AT ))
    pipeline_event "$(if (( exit_status == 0 )); then echo PASS; else echo FAIL; fi)" "$elapsed" \
        "{\"state\":\"$outcome\",\"mode\":\"$DRY_RUN\",\"availableBeforeBytes\":${available_before:-null},\"availableAfterBytes\":$after,\"availableDeltaBytes\":$delta,\"includesConcurrentIO\":true}" \
        || true
    exit "$exit_status"
}

available_before="$(available_bytes || true)"
trap report_disk_balance EXIT
pipeline_event START 0 "{\"state\":\"starting\",\"mode\":\"$DRY_RUN\",\"freeBytes\":${available_before:-null}}" || true
python3 -B "$PIPELINE_REPO/scripts/pipeline_observability.py" \
    --event HEARTBEAT --operation cleanup --stage scheduled-cleanup \
    --heartbeat-interval 45 --free-path "$DATA" \
    --details-json "{\"state\":\"running\",\"mode\":\"$DRY_RUN\"}" &
CLEANUP_HEARTBEAT_PID=$!

ttl_seconds_from_hours() {
    local value="$1"
    awk -v hours="$value" 'BEGIN {
        if (hours !~ /^[0-9]+([.][0-9]+)?$/ || hours < 0) exit 1
        printf "%.0f\n", hours * 3600
    }'
}

format_age_hours() {
    local age_seconds="$1"
    awk -v seconds="$age_seconds" 'BEGIN { printf "%.1f", seconds / 3600 }'
}

format_size() {
    local bytes="$1"
    numfmt --to=iec --suffix=B "$bytes" 2>/dev/null || awk -v bytes="$bytes" 'BEGIN {
        split("B KiB MiB GiB TiB", units)
        index = 1
        while (bytes >= 1024 && index < 5) {
            bytes /= 1024
            index++
        }
        printf "%.1f%s", bytes, units[index]
    }'
}

path_size_bytes() {
    local path="$1"
    du -sb -- "$path" 2>/dev/null | awk '{ print $1 }'
}

remove_cleanup_path() {
    local option="$1" path="$2" logical
    logical="$(path_size_bytes "$path" || true)"
    rm "$option" -- "$path"
    echo "[CleanupRemoved] path=$path logical_tree_bytes=${logical:-unknown}"
}

path_is_strictly_inside() {
    local path="$1"
    local root="$2"
    local canonical
    canonical="$(readlink -f -- "$path" 2>/dev/null || true)"
    [[ -n "$canonical" && "$canonical" != "$root" && "$canonical" == "$root/"* ]]
}

artifact_age_seconds() {
    local path="$1"
    local mtime now
    mtime="$(stat -c '%Y' -- "$path" 2>/dev/null || true)"
    [[ "$mtime" =~ ^[0-9]+$ ]] || return 1
    now="$(date +%s)"
    (( now >= mtime )) || return 1
    printf '%s\n' "$((now - mtime))"
}

for ttl_name in ABANDONED_RELEASE_MAX_AGE_HOURS PARTITION_MAX_AGE_HOURS; do
    ttl_value="${!ttl_name}"
    if ! ttl_seconds_from_hours "$ttl_value" >/dev/null; then
        echo "Invalid TTL: ${ttl_name}=${ttl_value}" >&2
        exit 1
    fi
done

emit_would_delete() {
    local path="$1"
    local reason="$2"
    local age_seconds="$3"
    local bytes
    bytes="$(path_size_bytes "$path")"
    [[ "$bytes" =~ ^[0-9]+$ ]] || bytes=0
    RECLAIMABLE_BYTES=$((RECLAIMABLE_BYTES + bytes))
    echo "WOULD_DELETE $path reason=$reason age=$(format_age_hours "$age_seconds")h size=$(format_size "$bytes")"
}


if "$SYSTEMCTL_BIN" is-active --quiet haltewecker-stop-data.service ||
   "$SYSTEMCTL_BIN" is-active --quiet haltewecker-static-departures.service; then
    echo "CLEANUP_SKIPPED reason=pipeline-service-active"
    exit 0
fi

# The full, scoped, and VBB pipelines share these locks. Holding all of them
# prevents a release from being staged or activated while retention is evaluated.
LOCKS="${HALTEWECKER_CLEANUP_LOCKS:-/run/lock/haltewecker-stop-data.lock:/run/lock/haltewecker-static-departures.lock:/run/lock/haltewecker-vbb-refresh.lock}"
declare -a LOCK_FDS=()
if [[ -n "$LOCKS" ]]; then
    IFS=: read -r -a LOCK_PATHS <<< "$LOCKS"
    lock_index=0
    for lock_path in "${LOCK_PATHS[@]}"; do
        [[ -n "$lock_path" ]] || continue
        mkdir -p "$(dirname "$lock_path")"
        if [[ -L "$lock_path" ]]; then
            echo "CLEANUP_SKIPPED reason=pipeline-lock-not-regular lock=$lock_path"
            exit 0
        fi
        if [[ ! -e "$lock_path" ]]; then
            case "$lock_index" in
                0) lock_service=haltewecker-stop-data.service ;;
                1) lock_service=haltewecker-static-departures.service ;;
                2) lock_service=haltewecker-vbb-refresh.service ;;
                *) lock_service= ;;
            esac
            if [[ -z "$lock_service" ]] || ! lock_service_user="$("$SYSTEMCTL_BIN" show --property=User --value "$lock_service" 2>/dev/null)"; then
                echo "CLEANUP_SKIPPED reason=pipeline-lock-owner-unavailable lock=$lock_path"
                exit 0
            fi
            [[ -n "$lock_service_user" ]] || lock_service_user=root
            current_user="$(id -un)"
            if [[ "$current_user" == "$lock_service_user" ]]; then
                if ! (set -o noclobber; : > "$lock_path") 2>/dev/null && [[ ! -e "$lock_path" ]]; then
                    echo "CLEANUP_SKIPPED reason=pipeline-lock-unavailable lock=$lock_path"
                    exit 0
                fi
            elif [[ "$(id -u)" == 0 ]] && command -v "$RUNUSER_BIN" >/dev/null 2>&1; then
                if ! "$RUNUSER_BIN" -u "$lock_service_user" -- bash -c 'umask 022; set -o noclobber; : > "$1"' bash "$lock_path" 2>/dev/null && [[ ! -e "$lock_path" ]]; then
                    echo "CLEANUP_SKIPPED reason=pipeline-lock-unavailable lock=$lock_path"
                    exit 0
                fi
            else
                echo "CLEANUP_SKIPPED reason=pipeline-lock-owner-mismatch lock=$lock_path service_user=$lock_service_user"
                exit 0
            fi
        fi
        if [[ ! -f "$lock_path" || -L "$lock_path" ]]; then
            echo "CLEANUP_SKIPPED reason=pipeline-lock-not-regular lock=$lock_path"
            exit 0
        fi
        case "$lock_index" in
            0) exec 8<"$lock_path"; lock_fd=8 ;;
            1) exec 9<"$lock_path"; lock_fd=9 ;;
            2) exec 10<"$lock_path"; lock_fd=10 ;;
            *)
                echo "CLEANUP_SKIPPED reason=too-many-pipeline-locks"
                exit 0
                ;;
        esac
        if ! "$FLOCK_BIN" -n "$lock_fd"; then
            echo "CLEANUP_SKIPPED reason=pipeline-lock-held lock=$lock_path"
            exit 0
        fi
        LOCK_FDS+=("$lock_fd")
        lock_index=$((lock_index + 1))
    done
fi

if [[ ! -d "$RELEASES" ]]; then
    echo "CLEANUP_SKIPPED reason=releases-directory-missing path=$RELEASES"
    exit 0
fi

configured_retention="${HALTEWECKER_RELEASE_RETENTION_COUNT:-${RELEASE_RETENTION_COUNT:-1}}"
if [[ ! "$configured_retention" =~ ^[0-9]+$ ]]; then
    echo "Invalid release retention count: $configured_retention" >&2
    exit 1
fi
retention_count="$configured_retention"
(( retention_count < 1 )) && retention_count=1

declare -a KEEP_NAMES=()
declare -a KEEP_REASONS=()
declare -a RETAINED_RELEASE_IDS=()
declare -a RETAINED_RELEASE_KEYS=()
declare -a PROTECTED_DEPENDENCY_PATHS=()
declare -a PROTECTED_DEPENDENCY_REASONS=()
declare -a PROTECTED_DEPENDENCY_SEEN=()
declare -a PROTECTED_DEPENDENCY_QUEUE=()
declare -a PROTECTED_DEPENDENCY_QUEUE_REASONS=()
declare -a RELEASE_DELETE_PATHS=()
DEPENDENCY_GRAPH_UNRESOLVED=0
RELEASE_APPLY_ALLOWED=0
DEPENDENCY_QUEUE_PROCESSED=0

append_reason() {
    local release_name="$1"
    local reason="$2"
    local index
    for index in "${!KEEP_NAMES[@]}"; do
        if [[ "${KEEP_NAMES[$index]}" == "$release_name" ]]; then
            KEEP_REASONS[$index]+=";$reason"
            return 0
        fi
    done
    KEEP_NAMES+=("$release_name")
    KEEP_REASONS+=("$reason")
}

reason_for() {
    local release_name="$1"
    local index
    for index in "${!KEEP_NAMES[@]}"; do
        if [[ "${KEEP_NAMES[$index]}" == "$release_name" ]]; then
            printf '%s\n' "${KEEP_REASONS[$index]}"
            return 0
        fi
    done
    return 1
}

release_name_for_path() {
    local path="$1"
    local resolved="$(readlink -f -- "$path" 2>/dev/null || true)"
    local relative first release_name
    case "$resolved" in
        "$RELEASES"/*)
            relative="${resolved#"$RELEASES/"}"
            first="${relative%%/*}"
            if [[ "$first" == "incremental" && "$relative" == */* ]]; then
                relative="${relative#*/}"
                release_name="${relative%%/*}"
                [[ -n "$release_name" && -d "$RELEASES/incremental/$release_name" ]] || return 0
                printf '%s\n' "incremental/$release_name"
            else
                [[ -n "$first" && -d "$RELEASES/$first" ]] || return 0
                printf '%s\n' "$first"
            fi
            ;;
    esac
}

protect_reference() {
    local path="$1"
    local reason="$2"
    local release_name
    release_name="$(release_name_for_path "$path")"
    [[ -n "$release_name" ]] || return 0
    append_reason "$release_name" "$reason"
}

dependency_mark_path() {
    local path="$1"
    local reason="$2"
    local index
    [[ -n "$path" ]] || return 0
    for index in "${!PROTECTED_DEPENDENCY_PATHS[@]}"; do
        [[ "${PROTECTED_DEPENDENCY_PATHS[$index]}" == "$path" ]] && return 0
    done
    PROTECTED_DEPENDENCY_PATHS+=("$path")
    PROTECTED_DEPENDENCY_REASONS+=("$reason")
}

dependency_reason_for_path() {
    local candidate="$1"
    local index protected reason
    candidate="$(readlink -m -- "$candidate" 2>/dev/null || true)"
    [[ -n "$candidate" ]] || return 1
    for index in "${!PROTECTED_DEPENDENCY_PATHS[@]}"; do
        protected="${PROTECTED_DEPENDENCY_PATHS[$index]}"
        if [[ "$protected" == "$candidate" || "$protected" == "$candidate/"* ]]; then
            reason="${PROTECTED_DEPENDENCY_REASONS[$index]}"
            printf '%s\n' "$reason"
            return 0
        fi
    done
    return 1
}

dependency_enqueue() {
    local path="$1"
    local reason="$2"
    local target lexical_target

    if [[ -L "$path" ]]; then
        target="$(readlink -f -- "$path" 2>/dev/null || true)"
        if [[ -z "$target" || ! -e "$path" ]]; then
            lexical_target="$(readlink -m -- "$path" 2>/dev/null || true)"
            DEPENDENCY_GRAPH_UNRESOLVED=1
            dependency_mark_path "$lexical_target" "$reason;unresolved-dependency"
            echo "KEEP   $lexical_target reason=$reason;unresolved-dependency"
            return 0
        fi
    else
        target="$(readlink -f -- "$path" 2>/dev/null || true)"
        if [[ -z "$target" || ! -e "$path" ]]; then
            DEPENDENCY_GRAPH_UNRESOLVED=1
            dependency_mark_path "$(readlink -m -- "$path" 2>/dev/null || true)" "$reason;unresolved-dependency"
            echo "KEEP   $path reason=$reason;unresolved-dependency"
            return 0
        fi
    fi

    dependency_mark_path "$target" "$reason"
    case "$target" in
        "$DATA"|"$DATA/"*) ;;
        *) return 0 ;;
    esac
    for seen in "${PROTECTED_DEPENDENCY_SEEN[@]-}"; do
        [[ "$seen" == "$target" ]] && return 0
    done
    PROTECTED_DEPENDENCY_SEEN+=("$target")
    PROTECTED_DEPENDENCY_QUEUE+=("$target")
    PROTECTED_DEPENDENCY_QUEUE_REASONS+=("$reason")
}

manifest_dependency_paths() {
    local manifest="$1"
    python3 - "$manifest" <<'PY'
import json
import sys
from pathlib import Path

manifest = Path(sys.argv[1])
provenance_file = (
    "provenance" in manifest.parts
    or "provenance" in manifest.name.lower()
    or manifest.name in {
        "gtfs-artifacts.json",
        "custom-gtfs-artifacts.json",
        "austrian-artifacts.json",
    }
)

try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        payload = json.load(handle)
except Exception:
    raise SystemExit(2)

def walk(value, provenance=provenance_file, runtime_declared=False, key=""):
    if isinstance(value, str):
        # Resolve declared runtime paths relative to the manifest that declares them.
        relative_runtime = (
            (manifest.name == "release.json" or runtime_declared)
            and key in {"path", "manifestPath"}
        )
        if value.startswith("/") or (relative_runtime and value):
            path = value if value.startswith("/") else str(manifest.parent / value)
            print(("provenance" if provenance else "runtime") + "\t" + path)
    elif isinstance(value, dict):
        for name, item in value.items():
            historical = provenance or name in {"inputProvenance", "provenance", "inputArtifacts"}
            # Explicit runtime declarations take precedence over historical context.
            if name == "runtimeDependencies":
                historical = False
                walk(item, historical, True, name)
            else:
                walk(item, historical, runtime_declared, name)
    elif isinstance(value, list):
        for item in value:
            walk(item, provenance, runtime_declared, key)

walk(payload)
PY
}

dependency_build_graph() {
    local queue_index="$DEPENDENCY_QUEUE_PROCESSED"
    local entry reason link manifest dependency_paths dependency_path dependency_kind open_path

    # Open files are runtime evidence even when a manifest records them as provenance.
    while IFS= read -r open_path; do
        [[ "$open_path" == n/* ]] || continue
        open_path="${open_path#n}"
        open_path="${open_path% (deleted)}"
        case "$open_path" in
            "$DATA/"*) dependency_enqueue "$open_path" "active-runtime-open-file" ;;
        esac
    done < <("$LSOF_BIN" -nP -Fn 2>/dev/null || true)

    if [[ -e "$DATA/current-release" || -L "$DATA/current-release" ]]; then
        dependency_enqueue "$DATA/current-release" "referenced-by-current-release"
    fi
    if [[ -e "$DATA/rollback" || -L "$DATA/rollback" ]]; then
        dependency_enqueue "$DATA/rollback" "referenced-by-rollback"
    fi
    if [[ -e "$DATA/pilot-current" || -L "$DATA/pilot-current" ]]; then
        dependency_enqueue "$DATA/pilot-current" "referenced-by-pilot-current"
    fi
    if [[ -e "$DATA/previous/stop-data" || -L "$DATA/previous/stop-data" ]]; then
        dependency_enqueue "$DATA/previous/stop-data" "referenced-by-previous-release"
    fi

    while (( queue_index < ${#PROTECTED_DEPENDENCY_QUEUE[@]} )); do
        entry="${PROTECTED_DEPENDENCY_QUEUE[$queue_index]}"
        reason="${PROTECTED_DEPENDENCY_QUEUE_REASONS[$queue_index]}"
        queue_index=$((queue_index + 1))
        DEPENDENCY_QUEUE_PROCESSED="$queue_index"
        [[ -d "$entry" ]] || continue

        while IFS= read -r -d '' link; do
            case "$link" in
                */provenance/*)
                    [[ -e "$link" ]] || echo "WARNING $link reason=missing-provenance-source"
                    ;;
                *) dependency_enqueue "$link" "$reason" ;;
            esac
        done < <(find "$entry" -xdev -type l -print0 2>/dev/null)

        while IFS= read -r -d '' manifest; do
            if ! dependency_paths="$(manifest_dependency_paths "$manifest")"; then
                case "$manifest" in
                    */provenance/*|*provenance*.json)
                        echo "WARNING $manifest reason=unreadable-provenance"
                        continue
                        ;;
                esac
                DEPENDENCY_GRAPH_UNRESOLVED=1
                echo "KEEP   $manifest reason=unresolved-dependency"
                continue
            fi
            while IFS=$'\t' read -r dependency_kind dependency_path; do
                [[ -n "$dependency_path" ]] || continue
                if [[ "$dependency_kind" == provenance ]]; then
                    [[ -e "$dependency_path" ]] || echo "WARNING $dependency_path reason=missing-provenance-source manifest=$manifest"
                else
                    dependency_enqueue "$dependency_path" "$reason;manifest-dependency:$manifest"
                fi
            done <<< "$dependency_paths"
        done < <(
            find "$entry" -xdev -type f \
                \( -iname 'release*.json' -o -iname '*manifest*.json' \
                -o -iname '*artifact*.json' -o -iname '*state*.json' \
                -o -iname '*provenance*.json' \) -print0 2>/dev/null
        )
    done
}

emit_unresolved_dependency_keeps() {
    local index protected relative release_name release_path reason
    local -a emitted_paths=()
    for index in "${!PROTECTED_DEPENDENCY_PATHS[@]}"; do
        protected="${PROTECTED_DEPENDENCY_PATHS[$index]}"
        case "$protected" in
            "$RELEASES"/*)
                relative="${protected#"$RELEASES/"}"
                release_name="${relative%%/*}"
                if [[ "$release_name" == "incremental" && "$relative" == */* ]]; then
                    relative="${relative#*/}"
                    release_name="incremental/${relative%%/*}"
                fi
                release_path="$RELEASES/$release_name"
                [[ " ${emitted_paths[*]-} " == *" $release_path "* ]] && continue
                emitted_paths+=("$release_path")
                reason="${PROTECTED_DEPENDENCY_REASONS[$index]}"
                echo "KEEP   $release_path reason=$reason"
                ;;
        esac
    done
}

is_austrian_gtfs_input_alias() {
    local path="$1"
    local name source_id year target expected_directory legacy_directory
    [[ "$(dirname "$path")" == "$DATA/austria" ]] || return 1
    name="${path##*/}"
    [[ "$name" =~ ^([[:alnum:]][[:alnum:]_-]*)-([0-9]{4})\.zip$ ]] || return 1
    source_id="${BASH_REMATCH[1]}"
    year="${BASH_REMATCH[2]}"
    target="$(readlink -m -- "$path" 2>/dev/null || true)"
    expected_directory="$(readlink -m -- "$GTFS_CACHE_ROOT/austria/$source_id-$year" 2>/dev/null || true)"
    legacy_directory="$(readlink -m -- "$GTFS_CACHE_ROOT/austria/$source_id" 2>/dev/null || true)"
    [[ -n "$target" && -n "$expected_directory" &&
       ( "$(dirname "$target")" == "$expected_directory" ||
         "$(dirname "$target")" == "$legacy_directory" ) &&
       "${target##*/}" =~ ^[0-9a-f]{64}\.zip$ ]]
}

enqueue_data_symlinks() {
    local symlink_path
    while IFS= read -r -d '' symlink_path; do
        # These aliases identify raw inputs. Explicit runtime dependencies below
        # still pass through dependency_enqueue and must resolve successfully.
        if is_austrian_gtfs_input_alias "$symlink_path"; then
            [[ -e "$symlink_path" ]] || echo "WARNING $symlink_path reason=missing-provenance-source"
            continue
        fi
        dependency_enqueue "$symlink_path" "active-symlink:$symlink_path"
    done < <(find "$DATA" -path "$RELEASES" -prune -o -type l -print0)
}

enqueue_data_symlinks

while IFS= read -r -d '' symlink_path; do
    if [[ "$symlink_path" == "$RELEASES/pilot-current" ]]; then
        dependency_enqueue "$symlink_path" "protected-by-pilot-current"
    else
        dependency_enqueue "$symlink_path" "protected-pointer:$symlink_path"
    fi
done < <(find "$RELEASES" -mindepth 1 -maxdepth 1 -type l -print0)

dependency_build_graph
if (( DEPENDENCY_GRAPH_UNRESOLVED == 1 )); then
    emit_unresolved_dependency_keeps
    echo "CLEANUP_SKIPPED reason=dependency-graph-unresolved"
    exit 0
fi

rollback_release_is_referenced() {
    local release_name="$1"
    local index
    for index in "${!KEEP_NAMES[@]}"; do
        if [[ "${KEEP_NAMES[$index]}" == "$release_name" ]]; then
            return 0
        fi
    done
    return 1
}

rollback_marker_metadata_state() {
    local rollback_path="$1"
    local metadata contents
    local saw_metadata=0
    local saw_completed=0

    while IFS= read -r -d '' metadata; do
        saw_metadata=1
        if ! contents="$(head -c 4096 -- "$metadata" 2>/dev/null | tr '[:upper:]' '[:lower:]')"; then
            printf '%s\n' "unknown"
            return 0
        fi
        if printf '%s' "$contents" | grep -Eiq '(^|[^[:alpha:]])(active|prepared|staged|pending|running|in-progress|incomplete|rollback-required)([^[:alpha:]]|$)'; then
            printf '%s\n' "unfinished"
            return 0
        fi
        if printf '%s' "$contents" | grep -Eiq '(^|[^[:alpha:]])(completed|finalized|success|succeeded|committed)([^[:alpha:]]|$)'; then
            saw_completed=1
            continue
        fi
        printf '%s\n' "unknown"
        return 0
    done < <(
        find "$rollback_path" -mindepth 1 -maxdepth 1 -type f \
            \( -iname '*rollback*' -o -iname '*transaction*' -o -iname '*state*' \) -print0
    )

    if (( saw_metadata == 0 )); then
        printf '%s\n' "none"
    elif (( saw_completed == 1 )); then
        printf '%s\n' "completed"
    else
        printf '%s\n' "unknown"
    fi
}

remove_stale_rollback_marker() {
    local rollback_path="$1"
    local age_seconds

    if [[ "$DRY_RUN" == "1" ]]; then
        if age_seconds="$(artifact_age_seconds "$rollback_path")"; then
            emit_would_delete "$rollback_path" "stale-rollback-marker" "$age_seconds"
        else
            echo "WOULD_DELETE $rollback_path reason=stale-rollback-marker"
        fi
        return 0
    fi

    echo "DELETE $rollback_path reason=stale-rollback-marker"
    remove_cleanup_path -rf "$rollback_path"
}

for rollback_path in "$ROLLBACK_ROOT"/*; do
    [[ -d "$rollback_path" && ! -L "$rollback_path" ]] || continue
    [[ "$(dirname "$rollback_path")" == "$ROLLBACK_ROOT" ]] || {
        echo "KEEP   $rollback_path reason=rollback-path-check"
        continue
    }
    if ! path_is_strictly_inside "$rollback_path" "$ROLLBACK_ROOT"; then
        echo "KEEP   $rollback_path reason=rollback-path-check"
        continue
    fi

    rollback_name="${rollback_path##*/}"
    metadata_state="$(rollback_marker_metadata_state "$rollback_path")"
    if rollback_release_is_referenced "$rollback_name" ||
       rollback_release_is_referenced "incremental/$rollback_name"; then
        echo "KEEP   $rollback_path reason=active-release-reference"
        continue
    fi
    if [[ "$metadata_state" == "unfinished" || "$metadata_state" == "unknown" ]]; then
        for rollback_release_path in "$RELEASES/$rollback_name" "$RELEASES/incremental/$rollback_name"; do
            if [[ -d "$rollback_release_path" ]]; then
                rollback_release_key="$(release_name_for_path "$rollback_release_path")"
                append_reason "$rollback_release_key" "rollback-release:$rollback_path"
            fi
        done
        echo "KEEP   $rollback_path reason=unfinished-or-unknown-rollback-state"
        continue
    fi

    remove_stale_rollback_marker "$rollback_path"
done

is_release_name() {
    [[ "$1" =~ ^((scoped-)?[0-9]{8}T[0-9]{6}(Z|CET|CEST)-[[:alnum:]]+|vbb-refresh-[0-9]{8}T[0-9]{6}Z-[[:alnum:]]+-[[:alnum:]]+)$ ]]
}

release_sort_timestamp() {
    python3 - "$1" <<'PYTHON'
from datetime import datetime, timedelta, timezone
import sys

timestamp = sys.argv[1]
for suffix, offset in (("CEST", 2), ("CET", 1), ("Z", 0)):
    if timestamp.endswith(suffix):
        local = datetime.strptime(timestamp[:-len(suffix)], "%Y%m%dT%H%M%S")
        moment = local.replace(tzinfo=timezone(timedelta(hours=offset)))
        print(moment.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
        break
else:
    raise SystemExit("Unrecognized release timestamp")
PYTHON
}

is_published_release() {
    local release_path="$1"
    [[ -d "$release_path/stop-data" ]] || return 1
    [[ -f "$release_path/departures.sqlite" ]] || return 1
    [[ -f "$release_path/release-metadata.json" ]] || return 1
    return 0
}

is_published_incremental_release() {
    local release_path="$1"
    [[ "$(dirname "$release_path")" == "$RELEASES/incremental" &&
       -f "$release_path/release.json" &&
       -f "$release_path/validation-receipt.json" &&
       ( -e "$release_path/stop-data" || -L "$release_path/stop-data" ) ]] || return 1
    python3 - "$release_path" <<'PY'
import json
import sys
from pathlib import Path

release_path = Path(sys.argv[1])
try:
    release = json.loads((release_path / "release.json").read_text(encoding="utf-8"))
    receipt = json.loads((release_path / "validation-receipt.json").read_text(encoding="utf-8"))
except (OSError, UnicodeDecodeError, json.JSONDecodeError):
    raise SystemExit(1)
# A historical PASS generation can retain a dangling legacy stop-data symlink.
# Protected runtime dependencies are resolved separately by the cleanup preflight.
raise SystemExit(0 if isinstance(release, dict) and isinstance(receipt, dict)
                 and release.get("releaseID") == release_path.name
                 and receipt.get("releaseID") == release_path.name
                 and receipt.get("result") == "PASS" else 1)
PY
}

is_published_release_candidate() {
    is_published_release "$1" || is_published_incremental_release "$1"
}

release_key_for_path() {
    release_name_for_path "$1"
}

is_known_abandoned_build_name() {
    case "$1" in
        build-*|candidate-*|staging-*|rehearsal-*|verification-*|incremental|incremental-*)
            return 0
            ;;
    esac
    return 1
}

# All pipeline services are inactive and their locks are held before this check.
# A persisted pre-commit stage identifies a stopped, unpublished pipeline build.
# Unknown, malformed, mismatched, or committed state remains protected by TTL.
is_stopped_pipeline_build() {
    local build_path="$1"
    [[ -f "$build_path/release-state.json" && ! -L "$build_path/release-state.json" ]] || return 1
    [[ ! -e "$build_path/departures.sqlite" ]] || return 1
    [[ ! -e "$build_path/departures-next.sqlite.resume" &&
       ! -L "$build_path/departures-next.sqlite.resume" &&
       ! -e "$build_path/departures-next.sqlite.resume.json" &&
       ! -L "$build_path/departures-next.sqlite.resume.json" ]] || return 1
    python3 - "$build_path" <<'PY_STATE'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
try:
    state = json.loads((root / "release-state.json").read_text())
    valid = (
        isinstance(state, dict)
        and state.get("schemaVersion") == 1
        and state.get("releaseID") == root.name
        and state.get("completedStage") in {
            "build", "candidate-validation", "static-departures", "handoff-readiness"
        }
    )
except (OSError, ValueError):
    valid = False
sys.exit(0 if valid else 1)
PY_STATE
}

build_state_for() {
    local build_path="$1"
    local metadata contents
    local saw_metadata=0
    local saw_incomplete=0
    local saw_success=0

    while IFS= read -r -d '' metadata; do
        saw_metadata=1
        contents="$(head -c 65536 -- "$metadata" 2>/dev/null | tr '[:upper:]' '[:lower:]')"
        if printf '%s' "$contents" | grep -Eiq '(^|[^[:alpha:]])(failed|failure|incomplete|partial|aborted|cancelled|canceled|interrupted)([^[:alpha:]]|$)'; then
            saw_incomplete=1
        fi
        if printf '%s' "$contents" | grep -Eiq '(^|[^[:alpha:]])(published|success|succeeded|completed|finalized|committed|ready)([^[:alpha:]]|$)'; then
            saw_success=1
        fi
    done < <(
        find "$build_path" -type f \
            \( -iname '*manifest*' -o -iname '*metadata*' -o -iname '*state*' -o -iname '*status*' -o -iname '*result*' \) -print0
    )

    if is_published_release "$build_path" || (( saw_success == 1 )); then
        printf '%s\n' "published"
    elif (( saw_incomplete == 1 )); then
        printf '%s\n' "incomplete"
    elif (( saw_metadata == 0 )); then
        printf '%s\n' "absent"
    else
        printf '%s\n' "unknown"
    fi
}

open_files_for() {
    local build_path="$1"
    command -v "$LSOF_BIN" >/dev/null 2>&1 || return 2
    "$LSOF_BIN" -nP -w +D -- "$build_path" 2>/dev/null || true
}

classify_nonstandard_release() {
    local release_path="$1"
    local release_name="${release_path##*/}"
    local age_seconds build_state open_files reason bytes

    if reason="$(dependency_reason_for_path "$release_path" 2>/dev/null)"; then
        echo "KEEP   $release_path reason=$reason"
        return 0
    fi

    reason="$(reason_for "$release_name" 2>/dev/null || true)"
    if [[ -n "$reason" ]]; then
        echo "KEEP   $release_path reason=$reason"
        return 0
    fi
    if ! is_known_abandoned_build_name "$release_name"; then
        echo "KEEP   $release_path reason=unknown-state"
        return 0
    fi
    if ! path_is_strictly_inside "$release_path" "$RELEASES"; then
        echo "KEEP   $release_path reason=unknown-state"
        return 0
    fi
    if ! age_seconds="$(artifact_age_seconds "$release_path")"; then
        echo "KEEP   $release_path reason=unknown-state"
        return 0
    fi
    if (( age_seconds < $(ttl_seconds_from_hours "$ABANDONED_RELEASE_MAX_AGE_HOURS") )); then
        echo "KEEP   $release_path reason=recent-abandoned-build age=$(format_age_hours "$age_seconds")h"
        return 0
    fi

    build_state="$(build_state_for "$release_path")"
    if [[ "$build_state" == "published" ]]; then
        echo "KEEP   $release_path reason=published-state"
        return 0
    fi
    if [[ "$build_state" == "unknown" ]]; then
        echo "KEEP   $release_path reason=unknown-state"
        return 0
    fi

    if ! command -v "$LSOF_BIN" >/dev/null 2>&1; then
        echo "KEEP   $release_path reason=unknown-state"
        return 0
    fi
    open_files="$(open_files_for "$release_path")"
    if [[ -n "$open_files" ]]; then
        echo "KEEP   $release_path reason=open-by-process"
        return 0
    fi

    if [[ "$DRY_RUN" == "1" ]]; then
        bytes="$(path_size_bytes "$release_path")"
        [[ "$bytes" =~ ^[0-9]+$ ]] || bytes=0
        RECLAIMABLE_BYTES=$((RECLAIMABLE_BYTES + bytes))
        echo "DELETE-CANDIDATE $release_path reason=abandoned-build age=$(format_age_hours "$age_seconds")h size=$(format_size "$bytes")"
    else
        echo "DELETE $release_path reason=abandoned-build age=$(format_age_hours "$age_seconds")h"
        remove_cleanup_path -rf "$release_path"
    fi
}

ordered_candidates="$(mktemp "${TMPDIR:-/tmp}/haltewecker-release-retention.XXXXXX")"

shopt -s nullglob
release_entries=("$RELEASES"/*)
if [[ -d "$RELEASES/incremental" && ! -L "$RELEASES/incremental" ]]; then
    release_entries+=("$RELEASES/incremental"/*)
fi
current_release_target="$(readlink -f -- "$DATA/current-release" 2>/dev/null || true)"
current_release_key=""
if [[ -n "$current_release_target" ]]; then
    current_release_key="$(release_key_for_path "$current_release_target" || true)"
fi
declare -a ORDERED_CANDIDATE_IDS=()
declare -a ORDERED_CANDIDATE_KEYS=()
declare -a ORDERED_CANDIDATE_TIMESTAMPS=()
for release_path in "${release_entries[@]-}"; do
    [[ -L "$release_path" || -d "$release_path" ]] || continue
    [[ -L "$release_path" ]] && continue
    release_name="${release_path##*/}"
    release_key="$(release_key_for_path "$release_path" || true)"
    is_release_name "$release_name" || continue
    is_published_release_candidate "$release_path" || continue
    sortable_name="$release_name"
    case "$sortable_name" in
        scoped-*) sortable_name="${sortable_name#scoped-}" ;;
        vbb-refresh-*) sortable_name="${sortable_name#vbb-refresh-}" ;;
    esac
    if ! sortable_timestamp="$(release_sort_timestamp "${sortable_name%%-*}")"; then
        append_reason "$release_key" "invalid-release-timestamp"
        continue
    fi
    duplicate_index=-1
    for index in "${!ORDERED_CANDIDATE_IDS[@]}"; do
        if [[ "${ORDERED_CANDIDATE_IDS[$index]}" == "$release_name" ]]; then
            duplicate_index="$index"
            break
        fi
    done
    if (( duplicate_index >= 0 )); then
        if [[ "$release_key" == "$current_release_key" ]]; then
            ORDERED_CANDIDATE_KEYS[$duplicate_index]="$release_key"
        fi
        continue
    fi
    ORDERED_CANDIDATE_IDS+=("$release_name")
    ORDERED_CANDIDATE_KEYS+=("$release_key")
    ORDERED_CANDIDATE_TIMESTAMPS+=("$sortable_timestamp")
done
for index in "${!ORDERED_CANDIDATE_IDS[@]}"; do
    printf '%s\t%s\t%s\n' "${ORDERED_CANDIDATE_TIMESTAMPS[$index]}" \
        "${ORDERED_CANDIDATE_IDS[$index]}" "${ORDERED_CANDIDATE_KEYS[$index]}" >> "$ordered_candidates"
done

ordered_release_names=()
ordered_release_keys=()
while IFS=$'\t' read -r sortable_timestamp release_name release_key; do
    [[ -n "$release_name" ]] || continue
    ordered_release_names+=("$release_name")
    ordered_release_keys+=("$release_key")
done < <(sort -r -k1,1 -k2,2 "$ordered_candidates")

if [[ -n "$current_release_key" ]]; then
    for index in "${!ordered_release_keys[@]}"; do
        if [[ "${ordered_release_keys[$index]}" == "$current_release_key" ]]; then
            RETAINED_RELEASE_IDS+=("${ordered_release_names[$index]}")
            RETAINED_RELEASE_KEYS+=("$current_release_key")
            break
        fi
    done
fi
for index in "${!ordered_release_names[@]}"; do
    (( ${#RETAINED_RELEASE_IDS[@]} >= retention_count )) && break
    release_name="${ordered_release_names[$index]}"
    release_key="${ordered_release_keys[$index]}"
    [[ " ${RETAINED_RELEASE_IDS[*]-} " == *" $release_name "* ]] && continue
    RETAINED_RELEASE_IDS+=("$release_name")
    RETAINED_RELEASE_KEYS+=("$release_key")
done

echo "Release retention: configured=$configured_retention effective=$retention_count"

for release_path in "${release_entries[@]-}"; do
    [[ -L "$release_path" || -d "$release_path" ]] || continue
    release_name="${release_path##*/}"
    release_key="$(release_key_for_path "$release_path" || true)"

    if [[ -L "$release_path" ]]; then
        echo "KEEP   $release_path reason=protected-pointer/symlink"
        continue
    fi
    if [[ ! -d "$release_path" ]]; then
        continue
    fi
    if [[ "$release_path" == "$RELEASES/incremental" ]]; then
        echo "KEEP   $release_path reason=managed-release-container"
        continue
    fi
    if reason="$(dependency_reason_for_path "$release_path" 2>/dev/null)"; then
        echo "KEEP   $release_path reason=$reason"
        continue
    fi
    reason="$(reason_for "$release_key" 2>/dev/null || true)"
    if [[ -n "$reason" ]]; then
        echo "KEEP   $release_path reason=$reason"
        continue
    fi
    if ! is_release_name "$release_name"; then
        classify_nonstandard_release "$release_path"
        continue
    fi
    if ! is_published_release_candidate "$release_path"; then
        if [[ "$(dirname "$release_path")" == "$RELEASES/incremental" ]]; then
            echo "KEEP   $release_path reason=unvalidated-incremental-generation"
            continue
        fi
        if ! path_is_strictly_inside "$release_path" "$RELEASES"; then
            echo "KEEP   $release_path reason=outside-root-or-symlink-escape"
            continue
        fi
        if is_stopped_pipeline_build "$release_path"; then
            # Defer deletion to the shared dependency/open-inode safety preflight.
            RELEASE_DELETE_PATHS+=("$release_path")
            echo "DELETE-CANDIDATE $release_path reason=stopped-unpublished-pipeline-build"
            continue
        fi
        if ! age_seconds="$(artifact_age_seconds "$release_path")"; then
            echo "KEEP   $release_path reason=unreliable-mtime"
            continue
        fi
        if (( age_seconds < $(ttl_seconds_from_hours "$ABANDONED_RELEASE_MAX_AGE_HOURS") )); then
            echo "KEEP   $release_path reason=recent-unpublished age=$(format_age_hours "$age_seconds")h"
            continue
        fi
        if [[ "$DRY_RUN" == "1" ]]; then
            emit_would_delete "$release_path" "abandoned-unpublished" "$age_seconds"
        else
            echo "DELETE $release_path reason=abandoned-unpublished age=$(format_age_hours "$age_seconds")h"
            remove_cleanup_path -rf "$release_path"
        fi
        continue
    fi
    retained=0
    for retained_key in "${RETAINED_RELEASE_KEYS[@]-}"; do
        if [[ "$retained_key" == "$release_key" ]]; then
            retained=1
            break
        fi
    done
    if (( retained == 1 )); then
        echo "KEEP   $release_path reason=retention-slot"
        continue
    fi
    if [[ "$(dirname "$release_path")" != "$RELEASES" && "$(dirname "$release_path")" != "$RELEASES/incremental" ]]; then
        echo "KEEP   $release_path reason=safety-path-check"
        continue
    fi
    if ! command -v "$LSOF_BIN" >/dev/null 2>&1; then
        echo "KEEP   $release_path reason=open-process-check-unavailable"
        continue
    fi
    open_files="$(open_files_for "$release_path" 2>/dev/null || true)"
    if [[ -n "$open_files" ]]; then
        echo "KEEP   $release_path reason=open-by-process"
        continue
    fi
    RELEASE_DELETE_PATHS+=("$release_path")
    if [[ "$DRY_RUN" == "1" ]]; then
        echo "WOULD_DELETE $release_path reason=outside-retention-and-unreferenced"
    else
        echo "DELETE-CANDIDATE $release_path reason=outside-retention-and-unreferenced"
    fi
done

cleanup_unused_artifacts() {
    local root="$1"
    local reason="$2"
    local entry age_seconds state open_files

    if [[ ! -d "$root" ]]; then
        echo "Artifact retention: directory-missing path=$root"
        return 0
    fi

    echo "Artifact retention: directory=$root policy=unused-without-age-delay"
    while IFS= read -r -d '' entry; do
        if dependency_reason="$(dependency_reason_for_path "$entry" 2>/dev/null)"; then
            echo "KEEP   $entry reason=$dependency_reason"
            continue
        fi
        if [[ -L "$entry" ]]; then
            echo "KEEP   $entry reason=symlink-entry"
            continue
        fi
        if [[ ! -e "$entry" ]]; then
            echo "KEEP   $entry reason=missing-entry"
            continue
        fi
        if [[ -d "$entry" ]]; then
            if ! command -v "$LSOF_BIN" >/dev/null 2>&1; then
                echo "KEEP   $entry reason=open-process-check-unavailable"
                continue
            fi
            open_files="$(open_files_for "$entry" 2>/dev/null || true)"
        else
            if ! command -v "$LSOF_BIN" >/dev/null 2>&1; then
                echo "KEEP   $entry reason=open-process-check-unavailable"
                continue
            fi
            open_files="$("$LSOF_BIN" -nP -w -- "$entry" 2>/dev/null || true)"
        fi
        if [[ -n "$open_files" ]]; then
            echo "KEEP   $entry reason=open-by-process"
            continue
        fi
        if ! path_is_strictly_inside "$entry" "$root"; then
            echo "KEEP   $entry reason=outside-root-or-symlink-escape"
            continue
        fi
        if [[ "$reason" == "staging" ]]; then
            state="$(build_state_for "$entry")"
            case "$state" in
                published|incomplete|absent) ;;
                *)
                    echo "KEEP   $entry reason=unknown-staging-state"
                    continue
                    ;;
            esac
        fi
        age_seconds="$(artifact_age_seconds "$entry" || printf '0')"
        if [[ "$DRY_RUN" == "1" ]]; then
            emit_would_delete "$entry" "unused-$reason" "$age_seconds"
        else
            echo "DELETE $entry reason=unused-$reason age=$(format_age_hours "$age_seconds")h"
            remove_cleanup_path -rf "$entry"
        fi
    done < <(find "$root" -mindepth 1 -maxdepth 1 -print0)
}

cleanup_unused_artifacts "$DATA/validation" "validation"
cleanup_unused_artifacts "$DATA/staging" "staging"


staging_has_supported_resume() {
    local staging_path="$1"
    local release_name marker marker_contents
    release_name="$(basename "$(dirname "$staging_path")")"
    for marker in "$staging_path.resume" "$staging_path.resume.json"; do
        [[ -f "$marker" ]] || continue
        marker_contents="$(head -c 4096 -- "$marker" 2>/dev/null || true)"
        if [[ "$marker_contents" == *"$release_name"* ]] &&
           printf '%s' "$marker_contents" | rg -q -i '"resumeSupported"[[:space:]]*:[[:space:]]*true|resume[-_ ]supported[[:space:]]*=[[:space:]]*true'; then
            printf '%s\n' "$marker"
            return 0
        fi
    done
    return 1
}

staging_reference_for() {
    local staging_path="$1"
    local references
    references="$(
        rg -l --hidden \
            --glob '*.yml' --glob '*.yaml' --glob '*.env' \
            --glob '*.sh' --glob '*.service' \
            -F -- "$staging_path" \
            /etc/systemd/system /etc/haltewecker-stop-data.env /srv/haltewecker/pipeline \
            2>/dev/null || true
    )"
    [[ -n "$references" ]] || return 1
    printf '%s\n' "$references"
}

cleanup_release_scoped_staging() {
    local staging_path release_name release_state disposition open_pids resume_marker references bytes
    [[ -d "$RELEASES" ]] || return 0

    while IFS= read -r -d '' staging_path; do
        [[ -f "$staging_path" && ! -L "$staging_path" ]] || {
            echo "ACTIVE STAGING $staging_path status=KEEP reason=non-regular-entry"
            continue
        }
        if ! path_is_strictly_inside "$staging_path" "$RELEASES"; then
            echo "ACTIVE STAGING $staging_path status=KEEP reason=outside-root-or-symlink-escape"
            continue
        fi

        release_name="$(basename "$(dirname "$staging_path")")"
        if ! is_release_name "$release_name"; then
            echo "ACTIVE STAGING $staging_path status=KEEP reason=unrecognized-release"
            continue
        fi

        open_pids="$(lsof -nP -w -t -- "$staging_path" 2>/dev/null || true)"
        resume_marker="$(staging_has_supported_resume "$staging_path" || true)"
        references="$(staging_reference_for "$staging_path" || true)"
        if [[ -n "$open_pids" ]]; then
            echo "ACTIVE STAGING $staging_path status=KEEP reason=open-by-process pid=$open_pids"
            continue
        fi
        if [[ -n "$resume_marker" ]]; then
            echo "ACTIVE STAGING $staging_path status=KEEP reason=supported-resume-marker:$resume_marker"
            continue
        fi
        if [[ -n "$references" ]]; then
            echo "ACTIVE STAGING $staging_path status=KEEP reason=referenced:$references"
            continue
        fi

        if is_stopped_pipeline_build "$RELEASES/$release_name"; then
            # The entire build is handled after the full process scan below.
            echo "ACTIVE STAGING $staging_path status=KEEP reason=queued-with-stopped-build"
            continue
        fi
        release_state="$(build_state_for "$RELEASES/$release_name")"
        case "$release_state" in
            published)
                age_seconds="$(artifact_age_seconds "$staging_path" || printf '0')"
                disposition="successful-release-publication"
                ;;
            incomplete|absent)
                disposition="failed-or-interrupted-without-resume"
                ;;
            *)
                echo "ACTIVE STAGING $staging_path status=KEEP reason=unknown-release-state"
                continue
                ;;
        esac

        echo "ORPHANED STAGING $staging_path status=RECLAIMABLE reason=$disposition"
        bytes="$(path_size_bytes "$staging_path")"
        if [[ "$DRY_RUN" == "1" ]]; then
            age_seconds="$(artifact_age_seconds "$staging_path" || printf '0')"
            emit_would_delete "$staging_path" "$disposition" "$age_seconds"
        else
            echo "DELETE $staging_path size=$bytes reason=$disposition"
            remove_cleanup_path -f "$staging_path"
        fi
    done < <(find "$RELEASES" -mindepth 2 -maxdepth 2 -type f -name 'departures-next.sqlite' -print0)
}

cleanup_release_scoped_staging

declare -a KEEP_DEPARTURE_PATHS=()
declare -a KEEP_DEPARTURE_REASONS=()

append_departure_reason() {
    local departure_path="$1"
    local reason="$2"
    local index
    for index in "${!KEEP_DEPARTURE_PATHS[@]}"; do
        if [[ "${KEEP_DEPARTURE_PATHS[$index]}" == "$departure_path" ]]; then
            KEEP_DEPARTURE_REASONS[$index]+=";$reason"
            return 0
        fi
    done
    KEEP_DEPARTURE_PATHS+=("$departure_path")
    KEEP_DEPARTURE_REASONS+=("$reason")
}

departure_reason_for() {
    local departure_path="$1"
    local index
    for index in "${!KEEP_DEPARTURE_PATHS[@]}"; do
        if [[ "${KEEP_DEPARTURE_PATHS[$index]}" == "$departure_path" ]]; then
            printf '%s\n' "${KEEP_DEPARTURE_REASONS[$index]}"
            return 0
        fi
    done
    return 1
}

protect_departure_reference() {
    local path="$1"
    local resolved
    resolved="$(readlink -f -- "$path" 2>/dev/null || true)"
    case "$resolved" in
        "$DEPARTURE_RELEASES"/*.sqlite)
            append_departure_reason "$resolved" "active-reference:$path"
            ;;
    esac
}

departure_is_open() {
    local departure_path="$1"
    local open_pids
    open_pids="$(lsof -nP -w -t -- "$departure_path" 2>/dev/null || true)"
    [[ -n "$open_pids" ]]
}

departure_is_valid() {
    local departure_path="$1"
    [[ -f "$departure_path" &&
       ! -L "$departure_path" &&
       "$departure_path" == "$DEPARTURE_RELEASES"/*.sqlite &&
       -s "$departure_path" ]]
}

if [[ -d "$DEPARTURE_RELEASES" ]]; then
    protect_departure_reference "$DATA/departures-current.sqlite"

    while IFS= read -r -d '' reference_path; do
        protect_departure_reference "$reference_path"
    done < <(find "$DATA" -path "$DEPARTURE_RELEASES" -prune -o -type l -print0)

    while IFS= read -r -d '' configured_path; do
        [[ -e "$configured_path" || -L "$configured_path" ]] || continue
        protect_departure_reference "$configured_path"
    done < <(
        rg -l --glob '*.yml' --glob '*.yaml' --glob '*.env' --glob '*.sh' \
            'departures-current\.sqlite|current-release/departures\.sqlite|current-rollback|DEPARTURES_DATABASE' \
            "$DATA" /etc/systemd/system /srv/haltewecker/pipeline 2>/dev/null || true
    )

    departure_entries=("$DEPARTURE_RELEASES"/*.sqlite)
    echo "Legacy standalone departure retention: directory=$DEPARTURE_RELEASES policy=unused-without-age-delay"
    for departure_path in "${departure_entries[@]}"; do
        [[ -e "$departure_path" || -L "$departure_path" ]] || continue

        if reason="$(departure_reason_for "$departure_path")"; then
            echo "LEGACY EXTRA BACKUP $departure_path status=KEEP reason=$reason"
            continue
        fi
        if departure_is_open "$departure_path"; then
            append_departure_reason "$departure_path" "open-by-process"
            echo "LEGACY EXTRA BACKUP $departure_path status=KEEP reason=open-by-process"
            continue
        fi
        if ! departure_is_valid "$departure_path"; then
            echo "LEGACY EXTRA BACKUP $departure_path status=KEEP reason=invalid-or-nonregular"
            continue
        fi
        departure_age_seconds="$(artifact_age_seconds "$departure_path" || printf '0')"

        echo "LEGACY EXTRA BACKUP $departure_path status=RECLAIMABLE reason=obsolete-unbound-departures-backup age=$(format_age_hours "$departure_age_seconds")h"
        bytes="$(path_size_bytes "$departure_path")"
        if [[ "$DRY_RUN" == "1" ]]; then
            emit_would_delete "$departure_path" "obsolete-unbound-departures-backup" "$departure_age_seconds"
        else
            echo "DELETE $departure_path size=$bytes reason=obsolete-unbound-departures-backup"
            remove_cleanup_path -f "$departure_path"
        fi
    done
else
    echo "Departure retention: directory-missing path=$DEPARTURE_RELEASES"
fi

cleanup_gtfs_cache() {
    local helper="$PIPELINE_REPO/scripts/gtfs_source_cache.py"
    local output reclaimed
    if [[ ! -f "$helper" ]]; then
        echo "GTFS cache cleanup skipped reason=helper-missing path=$helper"
        return 0
    fi

    echo "GTFS cache cleanup root=$GTFS_CACHE_ROOT"

    local -a command=(
        python3 "$helper" cleanup
        --cache-root "$GTFS_CACHE_ROOT"
        --orphan-temp-max-age-hours "$GTFS_ORPHAN_TEMP_MAX_AGE_HOURS"
    )
    if [[ "$DRY_RUN" == "1" ]]; then
        command+=(--dry-run)
    fi
    if ! output="$("${command[@]}")"; then
        echo "GTFS cache cleanup skipped reason=helper-failed"
        return 0
    fi
    printf '%s\n' "$output"
    reclaimed="$(printf '%s\n' "$output" | sed -n 's/.*reclaimed_bytes=\([0-9][0-9]*\).*/\1/p' | tail -n 1)"
    if [[ "$reclaimed" =~ ^[0-9]+$ ]]; then
        RECLAIMABLE_BYTES=$((RECLAIMABLE_BYTES + reclaimed))
    fi
}

cleanup_gtfs_cache

cleanup_published_artifacts() {
    local helper="$PIPELINE_REPO/scripts/published_artifact_retention.py"
    local output="" summary="" reclaimed index provider physical_reclaimable errors_json
    local -a preflight_command=()
    if [[ ! -f "$helper" ]]; then
        echo "Published artifact retention skipped reason=helper-missing path=$helper"
        return 0
    fi
    local -a command=(
        python3 "$helper" --data-root "$DATA"
        --cache-root "$GTFS_CACHE_ROOT/external-departure-partitions"
        --cache-ttl-hours "$PARTITION_MAX_AGE_HOURS"
    )
    if (( ${#LOCK_FDS[@]} == 3 )) && [[ -d "$GTFS_CACHE_ROOT" && -z "${HALTEWECKER_CLEANUP_RETIRED_PROVIDERS:-}" ]]; then
        command+=(--expired-schedules --docker-bin "$DOCKER_BIN")
        for index in "${LOCK_FDS[@]}"; do
            command+=(--pipeline-lock-fd "$index")
        done
    fi
    if [[ -n "${HALTEWECKER_CLEANUP_RETIRED_PROVIDERS:-}" ]]; then
        local -a retired_providers=()
        local scoped_environment
        if (( ${#LOCK_FDS[@]} == 3 )) &&
            scoped_environment="$("$SYSTEMCTL_BIN" show --property=Environment --value haltewecker-stop-data.service)"; then
            IFS=, read -r -a retired_providers <<< "$HALTEWECKER_CLEANUP_RETIRED_PROVIDERS"
            command+=(--docker-bin "$DOCKER_BIN")
            for index in "${LOCK_FDS[@]}"; do
                command+=(--pipeline-lock-fd "$index")
            done
            for provider in "${retired_providers[@]}"; do
                if [[ "$scoped_environment" == *"$provider"* ]]; then
                    echo "[ArtifactRetention] retirement-blocked provider=$provider reason=service-environment-reference"
                else
                    command+=(--retired-provider "$provider")
                fi
            done
        else
            echo "[ArtifactRetention] retirement-blocked reason=pipeline-locks-or-service-environment-unavailable"
        fi
    fi
    for index in "${!PROTECTED_DEPENDENCY_PATHS[@]}"; do
        command+=(--runtime-path "${PROTECTED_DEPENDENCY_PATHS[$index]}")
    done
    if (( ${#RELEASE_DELETE_PATHS[@]} > 0 )); then
        for release_path in "${RELEASE_DELETE_PATHS[@]}"; do
            command+=(--physical-root "$release_path")
        done
    fi
    if [[ "$DRY_RUN" != "1" ]]; then
        preflight_command=("${command[@]}" --dry-run)
        if ! output="$("${preflight_command[@]}")"; then
            echo "Published artifact retention skipped reason=preflight-failed"
            return 0
        fi
        summary="$(printf '%s\n' "$output" | sed -n 's/^\[ArtifactRetention\] summary=//p' | tail -n 1)"
        errors_json="$(printf '%s\n' "$summary" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin).get("errors", [])))')"
        if [[ "$errors_json" != "[]" ]]; then
            printf '%s\n' "$output"
            echo "CLEANUP_SKIPPED reason=physical-accounting-or-retention-errors errors=$errors_json"
            return 0
        fi
        command+=(--apply)
    else
        command+=(--dry-run)
    fi
    if ! output="$("${command[@]}")"; then
        echo "Published artifact retention skipped reason=helper-failed"
        return 0
    fi
    summary="$(printf '%s\n' "$output" | sed -n 's/^\[ArtifactRetention\] summary=//p' | tail -n 1)"
    if [[ -z "$summary" ]]; then
        echo "Published artifact retention skipped reason=summary-missing"
        return 0
    fi
    errors_json="$(printf '%s\n' "$summary" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin).get("errors", [])))')"
    if [[ "$errors_json" != "[]" ]]; then
        echo "CLEANUP_SKIPPED reason=physical-accounting-or-retention-errors errors=$errors_json"
        return 0
    fi
    RELEASE_APPLY_ALLOWED=1
    printf '%s\n' "$output"
    reclaimed="$(printf '%s\n' "$summary" | python3 -c 'import json,sys; print(json.load(sys.stdin)["reclaimable_bytes"])')"
    physical_reclaimable="$(printf '%s\n' "$summary" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("physical_accounting", {}).get("union_reclaimable_bytes", 0))')"
    if [[ "$physical_reclaimable" =~ ^[0-9]+$ ]]; then
        echo "Combined physical reclaimable estimate (inode union): $physical_reclaimable bytes"
    fi
    if [[ "$reclaimed" =~ ^[0-9]+$ ]]; then
        RECLAIMABLE_BYTES=$((RECLAIMABLE_BYTES + reclaimed))
    fi
}

cleanup_published_artifacts

enqueue_data_symlinks
while IFS= read -r -d '' symlink_path; do
    if [[ "$symlink_path" == "$RELEASES/pilot-current" ]]; then
        dependency_enqueue "$symlink_path" "protected-by-pilot-current"
    else
        dependency_enqueue "$symlink_path" "protected-pointer:$symlink_path"
    fi
done < <(find "$RELEASES" -mindepth 1 -maxdepth 1 -type l -print0)
dependency_build_graph
if (( DEPENDENCY_GRAPH_UNRESOLVED == 1 )); then
    emit_unresolved_dependency_keeps
    RELEASE_APPLY_ALLOWED=0
    echo "CLEANUP_SKIPPED reason=dependency-graph-unresolved-before-release-delete"
fi

if (( ${#RELEASE_DELETE_PATHS[@]} > 0 )); then
for release_path in "${RELEASE_DELETE_PATHS[@]}"; do
    canonical_path="$(readlink -f -- "$release_path" 2>/dev/null || true)"
    parent_path="$(dirname "$release_path")"
    canonical_parent="$(readlink -f -- "$parent_path" 2>/dev/null || true)"
    if (( RELEASE_APPLY_ALLOWED != 1 )); then
        echo "KEEP   $release_path reason=retention-preflight-not-complete"
        continue
    fi
    release_delete_reason=outside-retention-and-unreferenced
    if is_stopped_pipeline_build "$release_path"; then
        release_delete_reason=stopped-unpublished-pipeline-build
    elif ! is_published_release_candidate "$release_path"; then
        echo "KEEP   $release_path reason=release-candidate-recheck-failed"
        continue
    fi
    if ! path_is_strictly_inside "$release_path" "$RELEASES"; then
        echo "KEEP   $release_path reason=release-candidate-recheck-failed"
        continue
    fi
    if [[ -z "$canonical_path" || "$canonical_path" != "$release_path" || ! -d "$canonical_path" ||
          "$canonical_parent" != "$parent_path" ||
          ( "$(dirname "$release_path")" != "$RELEASES" && "$(dirname "$release_path")" != "$RELEASES/incremental" ) ||
          -n "$(dependency_reason_for_path "$release_path" 2>/dev/null || true)" ]]; then
        echo "KEEP   $release_path reason=release-candidate-recheck-failed"
        continue
    fi
    if ! command -v "$LSOF_BIN" >/dev/null 2>&1; then
        echo "KEEP   $release_path reason=open-process-check-unavailable"
        continue
    fi
    open_files="$(open_files_for "$release_path" 2>/dev/null || true)"
    if [[ -n "$open_files" ]]; then
        echo "KEEP   $release_path reason=open-by-process"
        continue
    fi
    if [[ "$DRY_RUN" == "1" ]]; then
        echo "WOULD_DELETE $release_path reason=$release_delete_reason"
    else
        echo "DELETE $release_path reason=$release_delete_reason"
        remove_cleanup_path -rf "$release_path"
    fi
done
fi

cleanup_verified_rollback_image() {
    local image_id="$1"
    local revision="$2"
    local candidate_container_id="$3"
    local static_container="$4"
    local active_image image_tags safe_image_tags referenced_containers referenced_id
    local referenced_name
    local -a safe_tags=()

    active_image="$("$DOCKER_BIN" inspect --format '{{.Image}}' "$static_container" 2>/dev/null || true)"
    if [[ -z "$active_image" || "$active_image" == "$image_id" ]]; then
        echo "KEEP_IMAGE $image_id reason=active-or-unverifiable-static-image"
        return 0
    fi

    referenced_containers="$("$DOCKER_BIN" ps -a --filter "ancestor=$image_id" --format '{{.ID}} {{.Names}}' 2>/dev/null || true)"
    while read -r referenced_id referenced_name; do
        [[ -n "$referenced_id" && "$referenced_id" != "$candidate_container_id" ]] || continue
        if [[ -z "$candidate_container_id" && "$DRY_RUN" == "1" &&
              "$referenced_name" == "static-departures-api-verified-rollback-$revision" ]]; then
            return 0
        fi
        echo "KEEP_IMAGE $image_id reason=referenced-by-other-container"
        return 0
    done <<< "$referenced_containers"

    image_tags="$("$DOCKER_BIN" image inspect --format '{{json .RepoTags}}' "$image_id" 2>/dev/null || true)"
    safe_image_tags="$(python3 - "$image_tags" "$revision" <<'PY'
import json
import sys

try:
    tags = json.loads(sys.argv[1])
except (IndexError, json.JSONDecodeError):
    raise SystemExit(1)
revision = sys.argv[2]
expected = {
    f"haltewecker-static-departures:board-{revision}",
    f"haltewecker-static-departures:verified-rollback-{revision}",
}
if (
    not isinstance(tags, list)
    or not tags
    or not set(tags).issubset(expected)
    or f"haltewecker-static-departures:verified-rollback-{revision}" not in tags
):
    raise SystemExit(1)
for tag in sorted(set(tags)):
    print(tag)
PY
    )" || {
        echo "KEEP_IMAGE $image_id reason=image-tags-not-temporary-verified-rollback"
        return 0
    }
    while IFS= read -r safe_tag; do
        [[ -n "$safe_tag" ]] && safe_tags+=("$safe_tag")
    done <<< "$safe_image_tags"
    if (( ${#safe_tags[@]} == 0 )); then
        echo "KEEP_IMAGE $image_id reason=image-tags-not-temporary-verified-rollback"
        return 0
    fi

    if [[ "$DRY_RUN" == "1" ]]; then
        echo "WOULD_DELETE_IMAGE $image_id reason=unreferenced-verified-rollback tags=$image_tags"
    elif "$DOCKER_BIN" image rm "${safe_tags[@]}" >/dev/null; then
        echo "DELETE_IMAGE $image_id reason=unreferenced-verified-rollback tags=$image_tags"
    else
        echo "KEEP_IMAGE $image_id reason=image-remove-failed"
    fi
}

cleanup_orphan_verified_rollback_images() {
    local static_container="$1"
    local image_rows image_short_id image_id image_tag revision

    image_rows="$("$DOCKER_BIN" image ls --format '{{.ID}} {{.Repository}}:{{.Tag}}' 2>/dev/null || true)"
    while read -r image_short_id image_tag; do
        [[ "$image_tag" =~ ^haltewecker-static-departures:verified-rollback-([A-Za-z0-9][A-Za-z0-9._-]*)$ ]] || continue
        revision="${BASH_REMATCH[1]}"
        image_id="$("$DOCKER_BIN" image inspect --format '{{.Id}}' "$image_tag" 2>/dev/null || true)"
        if [[ ! "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]; then
            echo "KEEP_IMAGE $image_tag reason=image-identity-unavailable"
            continue
        fi
        cleanup_verified_rollback_image "$image_id" "$revision" "" "$static_container"
    done <<< "$image_rows"
}

cleanup_pipeline_rollback_containers() {
    if (( RELEASE_APPLY_ALLOWED != 1 )); then
        echo "Docker rollback-container cleanup skipped reason=retention-safety-preflight-incomplete"
        return 0
    fi
    if ! command -v "$DOCKER_BIN" >/dev/null 2>&1; then
        echo "Docker rollback-container cleanup skipped reason=docker-unavailable"
        return 0
    fi

    local active_release active_release_id
    active_release="$(readlink -f -- "$DATA/current-release" 2>/dev/null || true)"
    if [[ -z "$active_release" || ! -d "$active_release" || ! -f "$active_release/release-metadata.json" ]]; then
        echo "Docker rollback-container cleanup skipped reason=active-release-unavailable"
        return 0
    fi
    active_release_id="$(python3 - "$active_release/release-metadata.json" <<'PY'
import json
import sys
from pathlib import Path

try:
    value = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")).get("releaseID", "")
except (OSError, UnicodeDecodeError, json.JSONDecodeError):
    raise SystemExit(1)
if not isinstance(value, str) or not value:
    raise SystemExit(1)
print(value)
PY
)" || {
        echo "Docker rollback-container cleanup skipped reason=active-release-id-unavailable"
        return 0
    }

    local static_container route_container
    static_container="${HALTEWECKER_STATIC_API_CONTAINER:-static-departures-api}"
    route_container="${HALTEWECKER_ROUTERECALL_CONTAINER:-routerecall-api}"
    if ! production_containers_ready_for_rollback_cleanup "$static_container" "$route_container" "$active_release" "$active_release_id"; then
        echo "Docker rollback-container cleanup skipped reason=production-readiness-check-failed"
        return 0
    fi

    local container_rows container_id container_name inspect_row status image_id writable_bytes
    local verified_rollback verified_revision
    if ! container_rows="$("$DOCKER_BIN" ps -a --format '{{.ID}} {{.Names}}' 2>/dev/null)"; then
        echo "Docker rollback-container cleanup skipped reason=container-list-failed"
        return 0
    fi
    if [[ -z "$container_rows" ]]; then
        cleanup_orphan_verified_rollback_images "$static_container"
        echo "Docker rollback-container cleanup status=PASS removed=0"
        return 0
    fi
    local removed=0
    while read -r container_id container_name; do
        [[ -n "$container_id" && -n "$container_name" ]] || continue
        verified_rollback=0
        verified_revision=""
        if [[ "$container_name" =~ ^static-departures-api-verified-rollback-([A-Za-z0-9][A-Za-z0-9._-]*)$ ]]; then
            verified_rollback=1
            verified_revision="${BASH_REMATCH[1]}"
        elif [[ ! "$container_name" =~ ^(static-departures-api|routerecall-api)-rollback-[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
            continue
        fi
        inspect_row="$("$DOCKER_BIN" inspect --size --format '{{.Name}}|{{.State.Status}}|{{.Image}}|{{.SizeRw}}' "$container_id" 2>/dev/null || true)"
        IFS='|' read -r inspect_name status image_id writable_bytes <<< "$inspect_row"
        if [[ "${inspect_name#/}" != "$container_name" || "$status" != "exited" || ! "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]; then
            echo "KEEP_CONTAINER $container_name reason=container-identity-or-state-changed"
            continue
        fi
        if [[ ! "$writable_bytes" =~ ^[0-9]+$ ]]; then
            writable_bytes=0
        fi
        if ! production_containers_ready_for_rollback_cleanup "$static_container" "$route_container" "$active_release" "$active_release_id"; then
            echo "KEEP_CONTAINER $container_name reason=production-readiness-changed"
            continue
        fi
        if [[ "$DRY_RUN" == "1" ]]; then
            echo "WOULD_DELETE_CONTAINER $container_name reason=stopped-pipeline-rollback-after-production-readiness writable_layer_bytes=$writable_bytes image=$image_id"
            if (( verified_rollback == 1 )); then
                cleanup_verified_rollback_image "$image_id" "$verified_revision" "$container_id" "$static_container"
            fi
            continue
        fi
        if "$DOCKER_BIN" rm "$container_id" >/dev/null; then
            echo "DELETE_CONTAINER $container_name reason=stopped-pipeline-rollback-after-production-readiness writable_layer_bytes=$writable_bytes image=$image_id"
            removed=$((removed + 1))
            if (( verified_rollback == 1 )); then
                cleanup_verified_rollback_image "$image_id" "$verified_revision" "$container_id" "$static_container"
            fi
        else
            echo "KEEP_CONTAINER $container_name reason=container-remove-failed"
        fi
    done <<< "$container_rows"
    cleanup_orphan_verified_rollback_images "$static_container"
    echo "Docker rollback-container cleanup status=PASS removed=$removed"
}

production_containers_ready_for_rollback_cleanup() {
    local static_container="$1"
    local route_container="$2"
    local expected_release_path="$3"
    local expected_release="$4"
    local current_release static_health route_health reported_release
    current_release="$(readlink -f -- "$DATA/current-release" 2>/dev/null || true)"
    [[ "$current_release" == "$expected_release_path" ]] || return 1
    static_health="$("$DOCKER_BIN" inspect --format '{{.State.Health.Status}}' "$static_container" 2>/dev/null || true)"
    route_health="$("$DOCKER_BIN" inspect --format '{{.State.Health.Status}}' "$route_container" 2>/dev/null || true)"
    [[ "$static_health" == "healthy" && "$route_health" == "healthy" ]] || return 1
    reported_release="$("$DOCKER_BIN" exec "$static_container" python3 -c '
import json
import os
import urllib.request

with urllib.request.urlopen("http://127.0.0.1:8080/static-departures/health", timeout=5) as response:
    if response.status != 200:
        raise SystemExit(1)
    payload = json.load(response)
database = payload.get("database", {})
runtime_mode = database.get("runtimeMode")
if runtime_mode is not None and runtime_mode != "legacy":
    raise SystemExit(1)
if database.get("fallbackReleaseID"):
    raise SystemExit(1)
if os.environ.get("DEPARTURES_DATABASE") != "/data/current-release/departures.sqlite":
    raise SystemExit(1)
print(database.get("releaseID", ""))
' 2>/dev/null || true)"
    [[ "$reported_release" == "$expected_release" ]] || return 1
    "$DOCKER_BIN" exec "$route_container" python3 -c '
import os
import sqlite3

path = "/data/haltewecker/current-release/departures.sqlite"
if os.environ.get("ROUTERECALL_DATABASE") != path or os.environ.get("ROUTERECALL_PROVIDER_RUNTIME") != "0":
    raise SystemExit(1)
connection = sqlite3.connect("file:" + path + "?mode=ro", uri=True, timeout=3)
try:
    connection.execute("PRAGMA query_only=ON")
    connection.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
finally:
    connection.close()
' >/dev/null 2>&1
}

cleanup_pipeline_rollback_containers

cleanup_archived_journals() {
    local machine_id directory before after
    [[ "$DATA" == /srv/haltewecker/data && ${#LOCK_FDS[@]} -eq 3 ]] || return 0
    if ! read -r machine_id < /etc/machine-id || [[ ! "$machine_id" =~ ^[0-9a-f]{32}$ ]]; then
        echo "[CleanupJournal] SKIP invalid-machine-id"
        return 0
    fi
    directory="/var/log/journal/$machine_id"
    if [[ ! -d "$directory" || "$(readlink -f -- "$directory")" != "$directory" ]]; then
        echo "[CleanupJournal] SKIP persistent-journal-unavailable"
        return 0
    fi
    if [[ "$DRY_RUN" == "1" ]]; then
        python3 -B - "$directory" <<'PYJOURNAL'
import os
import stat
import sys
import time

cutoff = time.time() - 72 * 3600
count = allocated = 0
with os.scandir(sys.argv[1]) as entries:
    for entry in entries:
        if "@" not in entry.name or not entry.name.endswith((".journal", ".journal~")):
            continue
        info = entry.stat(follow_symlinks=False)
        if stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_mtime < cutoff:
            count += 1
            allocated += info.st_blocks * 512
print(f"[CleanupJournal] dry-run retention=72h archived_files={count} "
      f"estimated_allocated_bytes={allocated} basis=mtime")
PYJOURNAL
        return
    fi
    if [[ "$EUID" != 0 || ! -x /usr/bin/journalctl ]]; then
        echo "[CleanupJournal] SKIP root-or-journalctl-unavailable"
        return 0
    fi
    before="$(available_bytes)"
    if ! /usr/bin/journalctl --directory="$directory" --vacuum-time=3d; then
        echo "[CleanupJournal] WARN journal-vacuum-failed" >&2
        return 0
    fi
    after="$(available_bytes)"
    echo "[CleanupJournal] retention=72h data_filesystem_delta_bytes=$((after - before)) includes_concurrent_io=true"
}

cleanup_archived_journals

echo "Cleanup reported reclaimable estimate (legacy mixed counters; not inode-union total): $(format_size "$RECLAIMABLE_BYTES") ($RECLAIMABLE_BYTES bytes)"

echo
echo "Temporary artifacts older than 2 days:"
find /tmp -maxdepth 1 \
    -type d \
    \( -name 'haltewecker-*' -o -name 'sweden-*' -o -name 'production-candidate*' -o -name 'stockholm-production-*' \) \
    -mtime +2 \
    -print

echo
df -h /
