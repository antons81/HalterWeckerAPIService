# Phase 4: local equivalence and regression

Created by Anton on 2026-11-30.

## Result

Local experimental coverage is reproducible. Full Phase 4 remains blocked
because the complete production corpus, complete release handoff and the
HalteWecker full-suite baseline are unresolved. There is no VPS staging or
deployment authorization in this change.

`requirements.txt` was installed unchanged into a disposable target using
the official PyPI index. This provided app-store-server-library 3.1.2.
Transitive versions were resolved by the installer from the existing
requirements. No dependency declaration or system environment was changed.

## Regression results

- HalteWecker full run before Phase 4 changes: 1,288 passed, 104 failed,
  299 subtests passed.
- HalteWecker full run with Phase 4: 1,294 passed, 104 failed, 335 subtests
  passed. The 104 failing IDs matched the initial run exactly, including
  subtest parameters. The large groups include legacy fixtures looking up
  the retired `israel-mot` input, plus existing static-trip fixtures,
  capability expectations and an Ireland fake HTTP handler. The suite
  remains blocked. No legacy failures were hidden or skipped.
- Targeted pipeline, timetable and retention suite: 113 passed and 80
  subtests passed. The final direct CLI handoff check also passed independently
  with 18 subtests.
- RouteRecall full local suite: 536 passed, one skipped, 362 subtests passed.
  No RouteRecall files were changed. Use the sibling checkout or set
  `HALTEWECKER_ROUTERECALL_CHECKOUT` for the cross-check fixtures.

## Inputs and semantic comparison

- The Germany fixture runs the canonical `import_static_departures_database`
  entry point twice on frozen local ZIPs, then compares all 18 tables and
  the SQLite schema and indexes with the experimental scoped result. It
  compares row values and multiplicity. Both builds see the same fixture stop
  packages, calendar dates and Berlin alias. The added transfer and pathway
  rows are nonempty in the resulting database.
- Exact HalteWecker and RouteRecall checkout handlers run on loopback against
  both databases. The test requires successful, nonempty payloads where
  appropriate and compares the actual JSON, including ordered coordinates
  and pattern results. The fixture compares HalteWecker city/stop packages,
  alias/line lookup, trip detail and overnight board. RouteRecall compares
  city search, route search, detail, pattern and geometry. Geometry in this
  fixture comes from the ordered stop fallback. The comparisons exclude the
  release/build IDs and generation/transport timestamp fields explicitly.
- Supplemental Vienna/Helsinki fixture tests use a fresh SQLite assembled
  with the same importer primitives as the comparison side. They run exact
  HalteWecker board HTTP for VOR and HSL at the same local instants using
  different UTC offsets, including past-midnight trips. The existing board
  window regressions exercise the absolute time and DST rules.
- In a separate two-provider Phase 1 → 1.1 → 2 → 3 integration fixture,
  the real Phase 2 receipt flows into the Phase 3 import. The scoped and fresh
  artifact preparations match byte-for-byte for shape/association CSV and
  semantically for JSON and normalized SQLite. The combined fixture also
  compares the resulting unified SQLite with a fresh SQLite assembled from
  the same archives. It produces detached outputs only. A production release
  assembler/validator for the combined outputs is still missing.

### Differences found

1. The canonical Germany loader uses the implicit default city mode where
   no explicit row exists. The experimental updater had inserted explicit
   modes. The updater now preserves the existing convention. All Germany
   fixture schema/table and HTTP comparisons pass.
2. The package normalizer may synthesize direction ID `0` when the native
   `trips.txt` omits it. That changes SQLite trip semantics and can affect
   RouteRecall. The Phase 3 normalized adapter reads native trip fields from
   the pinned ZIP and still reads the other normalized tables from the
   verified read-only SQLite. Compound and filtered normalization remain
   outside this adapter.
3. The canonical and detached builds have independent generation identities
   and timestamps. The harness uses the same fixed logical release ID where
   possible and excludes the named volatile metadata fields. Schedule dates,
   stop IDs, line IDs, directions and coordinate order remain in comparisons.
4. Phase 2 still refuses full production source inventories, for example
   German/Austrian package construction and shared-city merge groups. The
   successful boundary fixture does not certify publication readiness.
   Production-shaped release metadata, calendar window metadata when dates
   roll, all derived package families and RouteRecall production shapes must
   be validated in combination before any rollout.

## Production source coverage

The checked-in external manifest contains 100 entries across nine countries.
Main Germany/Austria and supplemental Swiss, Netherlands and custom inputs
have separate production paths.

| Domain | Local Phase 4 evidence | Remaining coverage |
| --- | --- | --- |
| Germany | Canonical SQL/schema and real HTTP on both consumers for Berlin | Full BKG, city packages, VBB/RNV and production shapes |
| Austria | VOR/Vienna fixture, actual calendar-only board, DST regression | Other Austrian providers and inter-provider Linz parity |
| FI (26) | HSL/Helsinki fixture, actual overnight board | Other FI feeds and full Helsinki shared-city packages/geometry |
| US (9), CA (4) | Chicago/Montreal combined Phase 2/3 fixture and artifact/SQLite parity, with nonempty HalteWecker boards. Phase 3 also has NYCT and agency-filtered MBTA fixtures | Full country source and HTTP parity, compound groups and real agency membership |
| PL (45), AU (12), SE (1), NO (1), IE (1), UA (1) | Existing test suites and Phase 3 adapter checks by type | No comprehensive pinned full-versus-incremental corpus for these entries |
| Switzerland, Netherlands, custom/supplemental | Present in the production build inputs | Full pipeline parity and affected artifact handling unverified |

## Consecutive builds and crash safety

Thirty consecutive fixture cycles exercise no-op, calendar window movement,
growth, shrink, repeat replacement, multi-source change, add/remove, stale and
recovery, and blocked ownership/importer changes. Each writing cycle compares
the database to a fresh reference with the same window and files. The fixture
then advances its own private pointer and removes its old private release.
It verifies the old database SHA-256 before adoption. This is a test-only
simulation. It does not execute the production cleanup shell or invoke
production activation. Existing retention regression tests exercise the
actual artifact-retention code against owned fixtures.

The emergency test sends SIGKILL to a local supervisor while its worker is
writing. A new worker watchdog terminates an orphaned writer if the owner of
its disk guard disappears. The unfinished private directory has no readiness
receipt and remains unpublishable. A subsequent build starts in another
workspace. Regression cases also cover worker SIGKILL, insufficient space,
generator abort, DELETE/INSERT faults, bad ZIP, missing/corrupt artifacts,
orphan foreign keys and SQLite integrity. The supervisor and machine death
paths may leave private bytes for later local cleanup. No state is resumable.

See [per-cycle measurements](incremental-phase4-cycles.json) for file size,
page count, freelist, disk samples, worker RSS, per-stage duration, reused
rows and separate HalteWecker/RouteRecall loopback timings. This workload is
small and its timings do not predict performance at production scale.


The 30 runs produced 25 detached databases, three NOOPs and two expected
blocked plans. The initial file had 33 pages. Growth took it to 135 pages,
and shrink left 102 free pages. It retained 135 pages through the final
cycle, including 19 consecutive small replacements with 82 free pages.
This fixture showed reuse, with the high-water file size retained. It does
not support a recurring VACUUM rule. Consider a rare planned full build only
if real measurements show sustained growth or spare pages jeopardize the
next build's disk budget.

The scoped SQLite worker's largest sampled disk delta was 1.54 MiB and peak
RSS was 49.41 MiB. Median local HTTP board and route search times were
8.15 ms and 7.00 ms respectively. These are loopback fixture timings.

## Production disk budget and Phase 5 measurement gates

The prior production diagnostics measured a 42.34 GiB active departures
SQLite and about 4.3 GiB stop-data. As the observed free bytes already exclude
baseline, count no extra full rollback copy. A clone still needs at least
42.34 GiB, and a full copy of the measured stop-data alone would reach about
46.64 GiB. The 60–70 GiB additional target leaves about 13.36–23.36 GiB beyond
that floor. This allowance must cover database growth, changed artifacts,
extra independent artifact copies, normalized files not already pinned,
GTFS bundle/agency/filter scratch, SQLite temp files and validation. The
actual overlap and peaks are unknown on the complete production input.
No linear projection from the fixture is used.

Keep the release guard threshold at 25 GiB, including the write buffer. On a
100 GiB free-volume budget, 70 GiB of writes require at least 95 GiB initial
free space. The remaining 5 GiB is margin above the guard. An estimate must
explicitly reserve the larger of preparation scratch and the staging phase
plus retained new artifacts, and count all files coexisting within each phase.
The temporary space and SQLite growth bounds remain unverified on the real
archive corpus.

Before any separately approved future staging run:

1. Freeze the published release identity, raw/source package manifests and
   versioned consumer builds. Inventory allocated blocks by inode on the data
   device and classify bytes that survive each stage.
2. Reconcile all global manifests and window metadata and complete the
   missing provider/shape tests before treating the output as a candidate
   for publication. Use the same input fingerprints and local dates for the
   canonical and scoped reference. Current unexplained regression failures
   must be resolved or demonstrated to be outside changed behavior.
3. Calculate both stage budgets from these measured inputs. Monitor actual
   free space, incremental allocations, RSS, named files and open unlinked
   SQLite temp space before and during each stage, maintaining existing guard
   and production priority. Run only one write-capable experimental worker.
4. Abort if the budget or reserve is insufficient. Discard the local
   candidate on any mismatch or interruption. Prove exact both-consumer
   responses on the complete candidate before requesting publication.

Phase 5 has not started.
