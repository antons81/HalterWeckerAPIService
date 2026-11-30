# Phase 3: detached unified SQLite

Created by Anton on 2026-11-30.

## Local experiment

```sh
bash scripts/run_stop_data_pipeline.sh --stage-unified-sqlite \
  --data-root /path/to/local-fixture \
  --inputs /path/to/input-manifest.json \
  --output /path/to/new-detached-candidate
```

The result contains one `departures.sqlite` and a validation receipt. It is
outside the fixture's release data root, on the same filesystem, and does not
publish a release or update a pointer. A NOOP returns before staging. Phase 2
remains a separate artifact producer. This command does not materialize a
complete combined production release.

Use the Phase 1 manifest and Phase 1.1 stage estimates. A writing request needs:

- Local archive paths relative to the manifest. The accepted SHA-256 is checked.
  Compound providers supply each expected component in the configured order.
- For structural changes, `sqliteMemberships: {path, sha256}` refers to a
  verified JSON mapping of city IDs to internal stop IDs. This evidence comes
  from the corresponding completed package build. Scoped inputs must cover the
  provider's configured cities and the named stops must belong to that provider.
- Optional `phase2Receipt: {path, sha256}` for independent external providers
  supported by Phase 2. Its generator, normalization key and normalized database
  digest are checked. The normalized database is opened read-only at that path
  and is not copied or carried into the detached output.
- Calendar windows expressed as local service dates for each SQL provider.
  The builder applies no network requests or live-source refreshes.

## Safety and scope

The supervisor pins the active release pointer, manifest digest and database
inode identity. Baseline is opened read-only with SQLite Backup API and must be
sealed without sidecars. The destination has an independent inode and uses
OFF / FULL / FILE. The process guard preserves the existing reserve plus write
buffer and also caps the experimental peak. The forecast uses at most
100 GiB available, with 70 GiB the maximum additional planned writes.
Candidate size is checked independently. No hardlinks, global index rebuild,
VACUUM, resume, activation or automatic full rebuild are used.

The scoped ownership path only materializes foreign keys relevant to the
selected provider. Removal preserves rows claimed by another provider.
Ambiguous replacement of a shared ID, collisions, orphan relations and
incompatible shared-city modes/timezones fail the candidate. Old and new city
memberships are projected again, and canonical stops are recalculated for
changed stops and their dependent children. The unchanged importer retains
existing agency and transfer parsing rules. A stage-only agency guard prevents
overwriting a shared name used by retained routes.

The worker closes and reopens the database before checking schema, integrity,
foreign keys, explicit relationship checks and ownership. Only a successful
worker may write the detached validation receipt. Failure, including a killed
worker or an exhausted disk guard, discards the whole private workspace. An
unconditional kill of the supervisor or host outage can leave an orphaned
private directory. This directory has no activation or resume path and cleanup
is owned by the local experiment/operator, outside production retention.

CALENDAR_ONLY uses existing calendar rows, dates and exception types and updates
only the selected provider's active service dates. It includes enough previous
service dates for 24:00+ and multi-day departures plus the DST margin. The fixture
checks Vienna's autumn DST conversion with the actual board-window helper.
A date with no trip witness and conflicting shared service ownership fail closed.
Only geometry dependency changes produce no SQLite writes.

## Source matrix

| Family | Supported in the detached executor | Remaining evidence or guard |
| --- | --- | --- |
| Independent external GTFS | Raw scoped update, insert, explicit remove and calendar update. Optional Phase 2 normalized input. | Verified local archives and city-to-stop memberships required. |
| Germany | Raw scoped importer with existing native ID rules and supplied city memberships. | Synthetic full-vs-incremental comparison. Regional production packages and the complete BKG corpus still need parity measurement. |
| Austria | Existing registry prefixes and native-stop exceptions. | VOR exercised with Vienna/St. Pölten fixtures. The other Austrian providers and Linz cross-source assembly still need corpus-level validation. |
| Compound | Ordered merge using the existing merge function and one temporary archive. | NYCT adapter exercised with fixture components. Compound plus agency filtering is blocked pending a bounded implementation. |
| Shared cities/stops | Preserve common owners on removal. Materialize per-provider memberships using the pinned input. | Shared ID replacement or conflicting modes/timezones blocks. Production merge groups still need parity checks. |
| Agency filter | Existing agency-scoped archive, staged privately. | MBTA filter exercised on a synthetic archive. Production agency corpus and memory peak unmeasured. |
| Global/version/schema change or unknown structural provider | Plan blocks and reports the need for a full rebuild/incomplete proof. | No fallback triggers automatically. Non-SQL dependencies need a separate artifact plan. |

## Local measurement

Synthetic Germany archive updated from 50,000 to 65,000 trips, with three
other fixture providers retained. The Mac had the same Phase 1.1 guard.
The measurements do not predict elapsed time or peak usage at production scale.

| Metric | Result |
| --- | ---: |
| Copy | 0.015 s |
| Scoped delete | 0.118 s |
| Import | 0.748 s |
| Derived tables | 0.200 s |
| Calendar | 0.021 s |
| Reopen and validation | 0.179 s |
| SQLite bytes before / after | 13,361,152 / 17,477,632 |
| Page count before / after | 3,262 / 4,267 |
| Freelist before / after | 0 / 0 pages |
| Observed disk peak | 19,238,912 B |
| Peak worker RSS | 83,165,184 B |
| Stop times reused / deleted / inserted | 12 / 100,000 / 130,000 |

The profiler reports the larger of sampled free-space delta and measured named
candidate allocation. Samples can include unrelated filesystem activity. A
preliminary full-versus-incremental comparison checked eleven tables with the
same archive inputs. Separate fixtures check sequential updates, errors across
DELETE and INSERT, actual SIGKILL during a staged DELETE and baseline SHA-256.
Whole-release HTTP and geometry equivalence on matching real inputs remains a
separate validation phase.
