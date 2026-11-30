# Initial incremental baseline from full SQLite

The opt-in hook runs after canonical full import renames the only SQLite and
before the existing full consumer preflight. Enable it for an explicitly
authorized ordinary full run with `HALTEWECKER_INCREMENTAL_BASELINE_BOOTSTRAP=1`.
The default leaves the full pipeline behavior unchanged. This option never
selects the incremental executor. No Docker, API, timer, retention, or
publication changes are required. An enabled hook error blocks that candidate.

Deliver the checkout containing the shell hook, bootstrap module and planner
change through the normal Git fast-forward path after authorization. For a
single run, supply the flag through the existing service environment mechanism
after checking its scope. Leave it unset if readiness cannot be established
before the ordinary run. Do not trigger an extra build for bootstrap.

The hook reuses accepted archive SHA-256 and recorded stale status (where
provided), includes compound component checksums and identifies the Kyiv
supplemental catalog as a non-GTFS dependency. It reads SQLite schema,
ownership schema and per-provider trip witnesses from the completed database.
The recorded contiguous window is a suffix of actual witnessed service dates.
Holes and non-SQL schedules are not certified by these SQL witnesses.
Per-source operation restrictions fail closed. Scoped eligibility is limited
to the existing Chicago and Montreal fixture-backed adapter path. It does
not certify all production data for these adapters. No manifest is used to
approve activation of a scoped candidate.

The hook hashes the completed SQLite and the canonical local artifact trees
sequentially, without copying them. The extra durable allocation is one
atomic JSON replacement. This adds I/O, including a read of the approximately
42.34 GiB database. At 104 MB/s that database read alone would take about
7.3 minutes. Actual throughput under the existing background I/O priority
and the rest of the artifact scan must be measured. The hook runs under the
existing 25 GiB guard. It does not change the overall full-build disk forecast.
There is no extra SQLite or repeated normalization/import for metadata.

RouteRecall's production GTFS shapes and OSM geometry are separate runtime
mounts. The emitted metadata explicitly marks that geometry evidence as
outside this build; it must not be inferred from stop-data digests or the
generator fingerprint. Nor does this hook provide a live candidate-input
manifest resolver for every production source. Evidence from the actual next
build and the exact runtime geometry still need verification.

After an authorized ordinary build, verify the published release ID, presence
of incrementalBuild, accepted source/component hashes and UTC-independent
service dates, schema/ownership and asset digests. Match the observed source
inventory to the known 114 entries plus the supplemental Kyiv record, allowing
explicit source changes. Inspect unsupported operations and missing evidence.
Run the existing consumer checks as usual. Use the planner locally with
freshly verified input evidence; the bootstrap snapshot alone is not evidence
that upstream archives or external geometry are unchanged.
