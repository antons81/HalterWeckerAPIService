# Phase 5.7.4E — Artifact Execution and Remaining Blockers

This report records the local implementation on top of `7c911d4`. The
115-position capability matrix is generated from the source registries by
`scripts/artifact_reuse_evidence.py` and is stored in
[`phase-5.7.4e-capability-matrix.csv`](phase-5.7.4e-capability-matrix.csv).
No production release or published baseline is modified by this phase.

## Artifact-only candidate execution

Artifact-only work keeps the existing unified `current-release` layout. The
executor first verifies the input manifest and package inventory, then creates
one independent `departures.sqlite` candidate through the existing SQLite
Backup API path. It rejects any SQLite provider operation other than `REUSE`,
does not run provider or calendar imports, and updates only the release-bound
metadata keys required to bind the database to the candidate stop-data
manifest. A streaming row/schema comparison proves logical equivalence; the
active and candidate files have separately recorded SHA-256 and size evidence.
Their physical SHA-256 values are allowed to differ.

The detached release is assembled as a complete candidate. Unchanged immutable
files may be hardlinked only when the source has one link and the file is
outside the mutable metadata contract. Changed outputs and release metadata
are copied through temporary siblings and atomically replaced. SQLite is
always an independent file. The assembled candidate must pass the existing
release consistency validator and the required consumer preflight. This path
does not switch `current-release`; activation remains with the existing
publisher. A NOOP returns before creating staging. Any worker, integrity,
consumer, or disk-budget failure discards the private staging workspace and
returns failure without requesting a full rebuild.

The callable local assembly entry point is `python3 -m
scripts.assemble_incremental_release`; the dry-run planner remains separate.
Packages must already contain the complete sealed candidate inventory, while
the executor verifies that only outputs owned by changed artifact adapters
differ from the baseline. This keeps artifact generation and publication
separate and does not enable the production incremental execution flag.

## RNV and Kyiv

RNV reuse still requires equal, valid published and candidate BKG municipality
and gateway dependency evidence, a sealed output, and a matching generator
receipt. A newly verified dependency change may be classified as
`ARTIFACT_REBUILD` only when the complete dependency proof, current input
provenance, semantic evidence, generator/config compatibility, and baseline
artifact operation authorization are present. Assembly rechecks the fresh
receipt and dependency fingerprint against the candidate. A changed
dependency never becomes REUSE merely because the source archive checksum is
unchanged.

The configured Kyiv GTFS source is both a unified-SQLite provider and the owner
of stop-data, radar topology, and the supplemental stop catalog. The catalog
has a supplemental role and is not modeled as an independent SQLite provider.
The current implementation does not prove an atomic scoped operation across
these outputs. A changed Kyiv surface therefore receives the explicit
`FULL_REBUILD_REQUIRED` blocker; unchanged Kyiv inputs do not block unrelated
artifact-only operations. Kyiv Systems remains a separate recurring/static
artifact with no invented effective dates.

## WMATA evidence boundary

This phase did not inspect the production raw GTFS cache because the production
pipeline and scheduled cleanup were active. No download or decompression was
performed. The local registry configures `wmata-bus` and `wmata-rail` as one
required `wmata` merge group, using the existing API-key environment setting.
The local external GTFS importer has no direct references to
`timepoints.txt` or `timepoint_times.txt`; the semantic fingerprint contract
classifies both as provider-specific dependencies. Their actual archive
schemas, foreign keys, presence, importer semantics, atomic group behavior,
and the release after the realtime identifier switch remain UNVERIFIED until
the cached official archives can be inspected read-only after cleanup.

## Resource contract

The existing estimator budgets one staging SQLite, retained changed-artifact
bytes, and the larger of pre-clone workspace or SQLite-plus-staging workspace:

`additional = artifacts + max(preparation, staging_sqlite + workspace)`

There is no SQLite journal allocation under the approved disposable staging
profile, no extra rollback database, and no VACUUM. The hard incremental peak
limit remains 70 GiB. The guard keeps 25 GiB available: the configured
20-GiB minimum plus the existing 5-GiB termination buffer. At the last known
active database size of about 42.34 GiB, up to 27.66 GiB remains for all other
budgeted allocations if the 70-GiB ceiling is reached. This is a forecast from
the last known database size, not a current production measurement; current
free disk and production artifact sizes were deliberately not read during the
active run. No production-sized copy was made.

## Capability and readiness

- The registry-derived matrix contains 115 positions and 7 configured shared
  merge groups with 40 unique participants.
- The executor supports local artifact-only whole-release assembly with one
  independent SQLite candidate and keeps NOOP staging-free.
- RNV changed-dependency rebuild is conditionally supported; REUSE remains
  stricter.
- Changed Kyiv inputs remain FULL_REBUILD_REQUIRED until a complete atomic
  SQLite-plus-dependent-artifact operation is proven.
- WMATA Bus/Rail production archive evidence and post-switch production
  release status are deferred; this phase does not infer them from local
  configuration.
- Paired full regression completed with no changed failure IDs or messages.
  Local Phase 5.7.5 development is GO. Production incremental staging and
  activation remain NO-GO until post-cleanup disk measurements and the missing
  WMATA/provider production evidence are available.

## Validation

The focused local Phase 5.7.4E suite passed: **196 tests and 384 subtests**,
including both consumer fixtures. A separate disposable SQLite fixture run
completed in **0.265 seconds** with a 135,168-byte active database and
135,168-byte staging database; observed additional allocated bytes were
143,360. The logical data digest matched while the active and staging physical
SHA-256 values differed. This tiny fixture verifies behavior only and is not a
throughput estimate for production.

The end-to-end artifact assembly fixture, including the real SQLite Backup API
stage, passed in **0.569 seconds**. It hardlinked one unchanged immutable file
(25 logical bytes), rebuilt one owned artifact, and copied five mutable
metadata files. It wrote 2,072 logical bytes and 24,576 allocated bytes.
Deleting the fixture baseline left the candidate artifact readable. These
values describe that fixture only.

Full pytest runs used the same pytest runner, Python dependency paths, RouteRecall
read-only checkout, and loopback access for all three revisions:

| Revision | JUnit testcases | Failed | Passed | Subtests passed | Skipped |
| --- | ---: | ---: | ---: | ---: | ---: |
| `b174ffc` | 1,454 | 104 | 1,356 | 418 | 0 |
| `7c911d4` | 1,585 | 104 | 1,487 | 875 | 0 |
| Phase 5.7.4E working tree | 1,592 | 104 | 1,494 | 875 | 0 |

JUnit failure IDs and messages were identical in all three runs: **zero new,
removed, or changed failures**. `bash -n` on both pipeline wrapper scripts
and `git diff --check` passed.

After the paired run, the end-to-end assembly fixture was strengthened to use
the real SQLite Backup API staging path. All six modified unittest modules
were rerun with the standard-library runner: **97 tests passed**. The current
system Python lacks pytest, so that final focused rerun used unittest; the
paired pytest comparison itself had already run in isolated environments.

All three full-suite JUnit directories were temporary Git-backed checkouts and
were removed automatically at process completion. RouteRecall was only read.
No production-sized SQLite, GTFS download, release, or candidate was created.
