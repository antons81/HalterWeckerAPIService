# Published artifact evidence for incremental planning

The planner verifies the shared SQLite hash and size and checks the sealed
stop-data tree when consuming a verified upstream manifest. The committed
checkpoint binds the release metadata and uses the immutable stop-data hash.
The runtime radar file does not change this seal. Verification reads the active
release and keeps recovered decisions in memory.

The supplemental Kyiv stop catalog can reuse the sealed Kyiv stop package with
matching upstream and structural fingerprints. The Kyiv systems artifact has
timetable data and requires separate calendar evidence.

The Dutch adapter verifies the recorded generator input checksum, presence of
city route packages and published dates in scheduled departures for every
configured city. The full builder records the checksum after producing the
Dutch artifacts. The fallback removes that receipt if it replaces the outputs.
Historical releases without a Dutch generator receipt remain blocked.

RNV and VBB retain their existing restrictions until the overlay outputs have
validated source-specific calendar evidence. Swiss retains its restrictions
until stop-level index dates are reconciled with the city package coverage.
Phase 5.5 grants no new scoped imports, adds, removals or calendar rebuilds.

Generate the source matrix from the repository root with:

```bash
python3 -B -m scripts.artifact_reuse_evidence
```

The matrix describes policy and prerequisites. Its rows are not production
compatibility attestations. The checkpoint, source receipts and calendar
coverage must be verified against real published artifacts before a staging
decision.
