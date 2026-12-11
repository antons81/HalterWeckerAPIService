# Incremental unified SQLite disk strategy

Created by Anton on 2026-11-30.

Phase 1.1 covers planning and local measurements. HalteWecker and RouteRecall
keep a single published `departures.sqlite`. The nightly executor, the active
database, rollback behavior, the disk guard and retention remain unchanged.

## Disposable candidate

Use a fresh private staging directory, a single SQLite destination and a single
writer. Pin the active generation under the existing coordination locks and
open the source read-only. Verify the destination is an independent inode with
one link. Before the SQLite Backup API writes to the destination, set and
verify `journal_mode=OFF` on the destination. Use `synchronous=FULL` and
`temp_store=FILE` on staging. Budget and monitor the filesystem used by
SQLite temporary files and use a bounded page cache. Treat temporary storage
as disk workspace, including temporary files unlinked while open.

OFF gives up SQLite statement and transaction rollback on the staging file.
Do not resume or retry any operation on that file after a SQL error, signal,
disk guard exit, worker loss, failed invariant or unsuccessful readiness check.
The owning run must invalidate its candidate and discard its private directory
using existing cleanup ownership checks. A subsequent run starts from the
published database. Any abandoned candidate is ineligible for activation.
This preserves whole-release atomicity at publication. If per-provider
recoverable transactions within staging are required, an independently
budgeted and tested journaled design must replace this profile.

Before publication, finish all SQL and close the writer. Verify a self-contained
database without journal/WAL sidecars, reopen read-only, run integrity and
semantic checks and all existing consumer preflight requirements, synchronize
the complete candidate and its containing directories, and follow the existing
publish/rollback sequence. Guard any handoff using the baseline identity and
the successful results of the current run. The old release remains the rollback
source using the existing lifecycle. There is no extra full copy or new retention
reference.

Do not run VACUUM as part of daily updates. Compare page count, freelist, file
size and page deltas after each successful update. A future decision to rebuild
a bloated database uses the existing full build and guard. It does not compact
the active inode.

The existing `common_catalog.py` VACUUM belongs to fresh auxiliary catalog
generation; it does not compact the active or candidate unified SQLite. This
phase leaves that full-pipeline behavior and its guard unchanged.

## Immutable files

For stop packages, shapes and static indexes, allow a hardlink only for locally
validated regular immutable files on the same filesystem. Compare content
identity, verify that the inode is shared, and account for shared blocks once.
Reuse may fall back to an independent copy only if that copy is in the disk plan.
An updated file must be written under a fresh name and atomically replaced.
The writer must never truncate, update or change metadata on the shared inode.
A symlink to a previous release does not satisfy this contract. Reject hardlinks
for SQLite files that will be written, including the candidate departures database.

`scripts/deduplicate_stop_data.py` already provides byte-checked link-and-replace
after generation. The local fixture proved that replacing one link leaves the
old package intact and removing the old release leaves the reused shape index
reachable through the new release. This fixture does not exercise the whole
retention command or classify all production artifact writers. Phase 2 must
audit those writers and verify retention under the real release structure.

## Peak and guard

1. Check sources and the published window first. NOOP allocates no SQLite copy.
2. Resolve and validate the necessary artifacts serially or with explicitly
   budgeted concurrency. Free exclusive preparation scratch before cloning.
   Any workspace that survives this barrier must be counted during SQLite work.
3. Create one staging database. CALENDAR_ONLY updates calendar-dependent data
   without parsing structural GTFS input again. Keep raw, decoded, sorted and
   derived representations together only while required and model that overlap.
4. Release per-source scratch after successful processing. If disk guard
   terminates the owned process group, use the discard path and keep the current
   release. Rerun capacity checks before heavy stages. Free-space sampling is a
   runtime backstop and the forecast must include temp spill and file growth.

All experimental incremental writers use one nonblocking lock set shared with
the full stop-data pipeline, static-departures pipeline and VBB refresh. A
concurrent build, refresh or protected cleanup therefore blocks incremental
work before it creates a candidate. Nested stages reuse the same in-process
budget; subprocess workers inherit the lock descriptors and workspace leases.

The contractual additional-write ceiling is 70 GiB. The planner reports the
capacity formula `min(70 GiB, available - 25 GiB)`. Runtime guards also retain
the existing 5 GiB write-stop margin, so the executable capacity is the lower
of that contractual figure and `available - 30 GiB`. The planner uses this
runtime figure when setting readiness; it cannot report a 70 GiB plan as ready
with only 95 GiB free when the worker would stop at 30 GiB remaining.

For a writing plan, required free bytes equal the larger of the two stage
peaks plus the runtime guard threshold:

```text
peak = new retained artifacts + max(pre-copy-only scratch, staging database + staging workspace)
required free = peak + configured minimum free + 5 GiB write-stop margin
```

Use a staging size estimate at least as large as the active file for a clone.
The SQLite disk journal is zero in the proposed executor because its staging
destination is explicitly journal-free. Existing disk consumers and rollback
are already reflected in available bytes. Uncertain component estimates block
a writing plan. Include unexpected retained raw inputs, copied artifacts,
validation work and named or unlinked temp files in the correct stage.

Example budget with a 25 GiB incremental reserve and the 5 GiB write-stop margin:

| Case | Staging SQLite | New artifacts | Staging workspace | Pre-copy scratch | Additional peak | Free required |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Calendar or scoped, lower planning example | 49 GiB | 3 GiB | 8 GiB | 14 GiB | 60 GiB | 90 GiB |
| Upper target | 55 GiB | 5 GiB | 10 GiB | 14 GiB | 70 GiB | 100 GiB |

These are capacity scenarios, based on a 42.34 GiB active database, a
synthetically observed growth case and explicit workspace allowances. They are
not upper bounds on real provider updates. The 100 GiB ceiling, 25 GiB reserve,
5 GiB write-stop margin and 70 GiB hard cap allow at most 70 GiB of writes.
Confirm provider growth and temp workspace with staged measurements before
enabling execution.

The runtime guard samples `f_bavail` and terminates only the owned worker
process group when the forecast or free-space boundary is crossed. A polling
guard is not a filesystem quota: an arbitrarily large write burst between
samples cannot be ruled out by software sampling alone. Readiness therefore
requires complete estimates, a 5 GiB stop margin, bounded single-writer stages
and per-write checks where the parent process writes synchronously. Treat an
unbounded writer as blocked until an enforceable storage limit is available.
Budget telemetry keeps the free-space value at operation entry separate from
the reconstructed baseline used to count already-written prior-stage inputs.
The peak from `f_bavail` is reported as observed net filesystem consumption;
it can include unrelated writers and is not labeled as per-process allocated
bytes. Input artifacts use `st_blocks` and deduplicated `(device, inode)` pairs.

## Runtime reserve and progress events

The regular full SQLite path keeps its 20 GiB minimum reserve and 5 GiB
runtime stop buffer. Bootstrap evidence hashing uses at least a 25 GiB reserve
and stops at 30 GiB free. Incremental production, migration and
no-activation proof paths now use at least 25 GiB even when the legacy
`HALTEWECKER_INCREMENTAL_MIN_FREE_GB=20` setting is present. The configured
value is retained for full-SQLite compatibility; incremental preflight logs
both the configured value and its effective 25 GiB floor. A writing plan still
uses the shared 70 GiB additional-write cap.

Commands supervised by `disk_budget.py` emit compact `[Pipeline]` JSON events
for `START`, 45-second `HEARTBEAT`, and terminal `PASS` or `FAIL`. Events carry
the release, current pipeline stage and operation, elapsed time, free bytes,
reserve and runtime stop threshold. Python child processes run unbuffered.
Bootstrap artifact hashing also emits measured byte and file progress with a
percentage only when the total byte count is known; provider evidence reports
the current provider and elapsed time without inventing a completion value.
MVO refresh, stop-data generation, SQLite import stages and isolated consumer
preflight use the same event format and report the active stage/provider where
known. Scheduled cleanup emits the same START/HEARTBEAT/PASS/FAIL events and
keeps its existing before/after filesystem balance report. Monitor processes
are stopped on normal completion, and operation monitor threads are joined on
both success and failure.

Owned workspaces use a regular-file lease protected by `flock`, inode and
filesystem identity checks, symlink/mount checks and release-pointer
protection. After SIGKILL, recovery removes only a recognized workspace whose
lease can be acquired and whose owner/path identity still matches. Active
workers, unknown directories, mount crossings, retained release paths and
uncertain ownership remain untouched. Geometry fingerprint spill and detached
geometry candidates use this same recovery and budget path.

## Reproduce locally

```sh
python3 -B scripts/benchmark_incremental_sqlite.py
python3 -B scripts/benchmark_incremental_sqlite.py --scale 4
```

The benchmark builds a synthetic indexed stop-times database on the Mac.
It repeats replacement of a small and a large provider on independent backups
using two equal-size updates, a 25% row expansion and another equal-size update.
It samples physical blocks of named files every 5 ms and records peak child RSS.
The sample may miss brief peaks or unlinked SQLite temp files. It measures
SQLite writes and a synthetic derived sort, without network, GTFS unpacking,
consumer preflight, or realistic RouteRecall geometry. Process-kill probes test
a worker crash, rather than power loss. The original database checksum is
verified before and after, and the benchmark removes its private directory.

For the 74.80 MiB baseline with 90,000 rows, SQLite 3.50.4 measured the following.
Times sum the four updates and include WAL checkpointing where applicable,
excluding copy and validation. Disk is peak allocated bytes for the candidate
and named sidecars, excluding the existing baseline.

| Journal / sync / temp | Small time | Large time | Small peak disk | Large peak disk | Large RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| DELETE / FULL / FILE | 0.24 s | 1.58 s | 83.57 MiB | 149.29 MiB | 38.20 MiB |
| WAL / FULL / FILE | 0.22 s | 1.32 s | 83.64 MiB | 149.68 MiB | 38.56 MiB |
| MEMORY / FULL / FILE | 0.19 s | 1.23 s | 75.84 MiB | 86.37 MiB | 97.45 MiB |
| OFF / FULL / FILE | 0.16 s | 0.88 s | 75.84 MiB | 86.37 MiB | 38.36 MiB |
| OFF / OFF / FILE | 0.07 s | 0.84 s | 75.84 MiB | 86.37 MiB | 38.13 MiB |
| OFF / FULL / MEMORY | 0.15 s | 0.82 s | 75.84 MiB | 86.37 MiB | 83.72 MiB |

All completed candidates passed `integrity_check` after reopening. DELETE and
WAL restored the pre-update row counts and passed integrity after SIGKILL.
MEMORY and OFF failed the integrity probe after SIGKILL, confirming that the
candidate must be discarded. MEMORY shifted about 59 MiB to RSS in the large case.
Turning off sync gave little benefit in that case, and memory-backed temporary
storage increased RSS by about 45 MiB. Keep FULL and FILE for the candidate.

Deleting the small and large providers initially freed 1,024 and 11,415 pages.
The first two equal-size updates ended at 19,153 and 19,168 pages against
19,150 initially. With the 25% row increase, the candidate grew to 19,416 or
22,111 pages and the fourth update reused free pages without further growth.
This shows page reuse under the fixture, with no guarantee about fragmentation
or growth over different real input sequences.

The repeat at 299.75 MiB with 360,000 rows showed the same advantage, with a
larger RAM cost for the in-memory alternatives:

| Journal / sync / temp | Small time | Large time | Small peak disk | Large peak disk | Large RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| DELETE / FULL / FILE | 1.04 s | 9.96 s | 342.34 MiB | 588.26 MiB | 38.55 MiB |
| WAL / FULL / FILE | 1.05 s | 10.04 s | 343.60 MiB | 588.22 MiB | 39.22 MiB |
| MEMORY / FULL / FILE | 0.86 s | 8.55 s | 319.90 MiB | 347.75 MiB | 275.02 MiB |
| OFF / FULL / FILE | 0.88 s | 7.97 s | 319.90 MiB | 347.75 MiB | 38.56 MiB |
| OFF / OFF / FILE | 0.64 s | 7.41 s | 303.90 MiB | 347.75 MiB | 38.55 MiB |
| OFF / FULL / MEMORY | 0.79 s | 7.57 s | 319.90 MiB | 347.75 MiB | 237.95 MiB |

In the large OFF/FULL/FILE case the backup took 0.32 s. It emitted no named
sidecars. The first two updates left the large candidate at 76,735 pages
and the +25% row update took it to 88,375 pages (+15.2%, 45.47 MiB). The
fourth update left the page count unchanged. SIGKILL outcomes matched the
small baseline for all four tested journal modes. Both fixture baselines had
unchanged SHA-256. The scaled result supports the disk model on synthetic
inputs. A real 42.34 GiB GTFS generation and its temporary workspace still
require measurement.
