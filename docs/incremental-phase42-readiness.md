# Phase 4.2 final integration and discovery

**Staging remains blocked.** VPS operations were read-only. The active release
is `20261129T141951CET-222417`. Its SQLite is 45,466,578,944 bytes, stop-data
allocated 4,544,696,320 bytes, free space was 106,239,770,624 bytes.
Production database schema is 1 and global service window is 2026-11-29 to
2026-12-13 (Europe/Berlin). Stop-data service was inactive with success.
The nightly timer next showed 2026-12-01 00:35 CET. The cleanup timer showed
2026-11-30 15:31 CET and the manifest timer 14:06:04 CET.

- HalteWecker: `sha256:54bf85ce7fff2849b39134ebbf48da06666b3c4d53e6a9f6aab959d405a014fb`.
- RouteRecall: `sha256:33234aa71ca786fc8ed4d8c411dc15a44f0fe25e1571bf04edabacb068a52c46`.
- Normalized cache allocation: 6,275,432,448 bytes. The retired provider's
  presence in a cache directory does not make it active.
- RouteRecall uses an external GTFS shapes mount of 1,324,675,072 allocated
  bytes and a separate OSM SQLite of 14,443,425,792 logical bytes.
- The companion inventory lists per-entry sizes and raw ZIP compressed and
  declared uncompressed lengths. Non-ZIP inputs and unreadable directories
  have no inferred unpacked size. This was central-directory inspection,
  with neither archive extraction nor production file transfer.

The published manifest carries source and supplemental digests but has no
`incrementalBuild` or per-provider window evidence. Its supplemental
`kyiv:supplemental-stop-catalog` is outside the 114-row local matrix. A
complete transition must account for it as an input dependency. Use the
next authorized ordinary full build to emit and verify provider fingerprints,
calendar windows, ownership and package provenance as part of the actual
published generation. Reuse its one canonical SQLite and current activation
and retention logic. Do not launch a separate full build for bootstrap or
manufacture evidence for the existing baseline.

## Handoff and recovery

The detached assembler runs the planner/SQLite worker and consistency check
and can call the existing consumer preflight explicitly with
`--consumer-preflight`. Phase 2 normalized receipts feed the same worker.
The package side still requires a verified canonical inventory. Production
currently has absolute archive references and external geometry mounts.
No complete generated production package tree or exact-image Docker
preflight has been demonstrated locally. A preflight refusal discards the
private candidate. This option was not run on the VPS.

Marked SQLite and assembly workspaces have inode-bound leases. The SQLite
worker inherits its lease descriptor. Cleanup skips unknown directories and
locked supervisors or nested workers. The interruption test kills the
supervisor, verifies the worker lease protects the directory, then kills the
worker and verifies collection. The published release retention path is
unchanged. An interruption before a directory is successfully marked can
leave an unrecognized directory, which is intentionally excluded from
automatic cleanup.

## API regression diagnosis

The eight static-trip failures are consistent with old fixtures omitting
`city_stops` and the provider ownership tables required for positive
city membership. The Berlin legacy fixture explicitly supplies a canonical
stop membership and exercises the legitimate fallback. Unknown city rejection
must be retained. This is fixture-level evidence, not a production-corpus
probe. The capability matrix and enablement cases still expect the retired
israel-mot provider. The Ireland handler test instantiates a fake without
the method field used by send_json to distinguish GET from HEAD.
No API or legacy test expectations were changed.

## Disk gate

The time-specific free space is about 98.94 GiB. After the 25 GiB guard the
physical allowance is about 73.94 GiB. The experimental 70 GiB ceiling
therefore remains stricter. The SQLite and stop-data alone cost at least
46.58 GiB if copied, leaving about 23.42 GiB for all other retained bytes
and peak workspace at that ceiling. Copying the measured shapes would
consume an additional ~1.23 GiB. The external OSM database is a runtime
dependency already on disk and should remain mounted using the current
consumer contract. Copying it would consume another ~13.45 GiB. Measure
SQLite growth, temporary unzip/merge and normalization allocations and
consumer preflight overlap before approving a real run. Block if total
additional peak is above 70 GiB or would leave less than 25 GiB.

A future authorized staging run must prove production archive/provenance
coverage, complete package output with canonical geometry, exact-image
preflight against both consumers, observed disk peak and site continuity.
No staging or activation was performed here.

## Regression and coverage reconciliation

The full HalteWecker run produced 1,295 passes and 104 failures (335 passing
subtests). Its failure IDs match the Phase 4 baseline exactly. The full
RouteRecall run produced 536 passes, one skip and 362 passing subtests.
The full runs started before the last local cleanup/preflight edits. Those
edits were verified with 31 targeted tests and the final two safety tests.
All 114 existing matrix entries occur in production provenance, with one
additional Kyiv supplemental record. See the Phase 4.2 matrix and inventory.
