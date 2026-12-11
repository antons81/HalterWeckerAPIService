# Phase 5.10 early incremental decision

`scripts/run_stop_data_pipeline.sh` checks incremental readiness before the
normal full importer when `HALTEWECKER_INCREMENTAL_PRODUCTION=1` and the run is
an activating unified build. The default remains `0`; resume, no-activate,
legacy, and stop-data-only runs always use the existing full path.

The early orchestrator verifies the active release's Bootstrap schema, source
inventory, pinned stop-data snapshot, and current upstream inputs. An
incompatible or incomplete baseline returns `FULL_FALLBACK` before import.
That result clears the flag for the current invocation and continues through
the existing full build and publication path. Planner errors remain failures;
they do not authorize a partial candidate.

The production executor currently accepts only two outcomes:

- `NOOP`: only when the planner reports an unchanged operation and has no
  source, rebuild, artifact, or geometry blockers. No SQLite staging or
  release assembly runs.
- `CALENDAR_ONLY`: only when every source operation is reuse, calendar-only,
  preserved-stale, or skipped-unavailable; output evidence is reusable; and
  there are no planner blockers. It creates one detached SQLite candidate,
  validates the candidate and source-freshness evidence, then uses the normal
  atomic release activation path.

All schedule, structural, geometry, provider-add/remove, artifact-rebuild, or
otherwise unsupported work returns `FULL_FALLBACK`. This keeps the normal full
pipeline as the compatibility path while allowing verified no-op and calendar
horizon runs to skip the expensive provider import. It does not enable
unsupported scoped operations.

The detached calendar candidate is written inside an owned `.phase510-upstream-`
workspace. The shared disk guard holds the operation locks, reserves 25 GiB,
enforces the 70 GiB additional-data ceiling, and terminates only its owned
process group if the runtime reserve is reached. The candidate database is
moved into the immutable release assembly without a hardlink. If assembly
fails, it is restored to the owned workspace before cleanup. The active
release pointer is not changed until the normal activation checks pass.

The online verifier seeds only configured sources, configured composite
components, their annual cache entries, and the shared BKG catalog. It works
from an isolated writable copy of cache heads. Temporary download, extraction,
SQLite, and semantic-fingerprint paths are scoped to the owned workspace and
restored when verification exits.

The current production Bootstrap baseline must carry the current semantic
fingerprint schema and complete source inventory before an incremental
operation can be planned. A legacy baseline safely falls back to the regular
full build. Leave `HALTEWECKER_INCREMENTAL_PRODUCTION=0` until a successful
full publication has produced and passed verification of that baseline.
