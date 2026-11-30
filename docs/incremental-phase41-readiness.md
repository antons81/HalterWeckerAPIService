# Phase 4.1 production readiness

**Decision: Phase 5 remains blocked.** The detached assembler consumes a
checksummed canonical package inventory and the Phase 1 input manifest. It
uses the Phase 3 worker once and then runs the existing release consistency
validator. The candidate is assembled outside the active release tree. Phase 2
receipts can still be read as normalized inputs. Production package and shape
generators are not replaced. The consistency receipt is not an activation
receipt. The fixture checks an independent candidate after deleting its
baseline and its supplied package tree.

Run locally with `python3 -B -m scripts.assemble_incremental_release` and
`--data-root`, `--inputs`, `--packages`, `--inventory`, and `--output`.
The JSON inventory maps release-relative paths to SHA-256 and byte size.
Source and calendar identifiers must match the Phase 1 input. Known artifact
path references must resolve inside the supplied inventory. Canonical
stop-data metadata is bound before the SQLite worker closes. For a German
window update, the shared database metadata is updated together with
active_services. Deployed full-consumer Docker preflight, complete
calendar assertions across mixed providers, and production packages with
rewritten self-contained references still require representative inputs.
A non-SQL package-only change currently cannot produce a release in this path.

The [source matrix](incremental-phase41-source-matrix.csv) distinguishes
potential adapter support from production evidence. No complete pinned corpus
was found in the local checkouts. RouteRecall's actual GTFS shape importer
tests cover coordinate order, shape/trip association, variants, directions,
and reuse of unchanged shapes on fixtures. They do not compare the production
full and incremental shape artifacts.

## HalteWecker regression baseline

Phase 4 preserved the complete list of 104 failing IDs across baseline and
comparison runs. The recorded failure trace categories are 21 explicit
references to retired israel-mot, 72 fixture lookup StopIteration failures,
seven static trip responses missing expected details, one static trip HTTP
404, two capability expectations and one Ireland fake-handler failure.
The lookup failures require fixture-level confirmation where the trace does
not identify the missing record. The eight trip failures are potentially
relevant API behavior and remain unresolved. The historical API suites were
not edited or disabled. Phase 4.1 ran targeted tests. A new whole-repository
failure-ID comparison is still required for approval.

## Disk and future staging

The 42.34 GiB measured SQLite plus approximately 4.3 GiB stop-data is a
46.64 GiB floor when copying those files. This leaves 13.36–23.36 GiB
for the other retained files, growth and concurrent temporaries in the
60–70 GiB target. No production peak has been measured. The assembler
includes copied bytes in the combined forecast and retains the 25 GiB floor.
The full unified package tree must be inventoried on the data filesystem
before setting a real budget.

With separate authorization, first check the active pointer, digest of the
published manifest, SQLite schema/ownership, free blocks, timers, build and
cleanup locks, mounts, and both API health responses read-only. Freeze inputs,
record allocated bytes per stage, and only then schedule one detached writer.
Require at least the validated peak plus 25 GiB at the start. Monitor RSS,
CPU, I/O, actual free blocks, and both API responses. Abort on guard,
baseline, continuity, coverage, or parity failure. Remove only the owned
detached candidate after proof no job or consumer uses it.

For a legacy baseline without proven fingerprints and ownership, create the
first eligible baseline using the existing full build and validators in a
separately approved run. Emit verified evidence from that generation. Budget
its single new SQLite and artifact workspace while the active generation stays
serving. Do not infer baseline compatibility from HTTP status or backfill
provenance from today’s cache. Continue to use the existing retention and
rollback lifecycle.

Exceptions clean the assembler's private directory. A supervisor SIGKILL
may leave a private orphan. Automatic orphan collection is still blocked
pending verified cross-process ownership and liveness, including child workers.
No production retention rule has been changed.
