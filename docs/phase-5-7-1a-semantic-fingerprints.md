# Phase 5.7.1A — Semantic GTFS Fingerprints

The semantic fingerprint layer records evidence about verified source bytes. It
does not authorize REUSE, SCOPED_UPDATE, or any other planner operation. Raw ZIP
checksums, cache keys, external-build cache behavior, and planner allowlists
remain unchanged.

## Evidence contract

semanticFingerprintSchemaVersion is 1. Each supported upstream source has a
semanticFingerprints object with:

- schemaVersion, status, and raw archive SHA-256 provenance;
- memberSetFingerprint and contentFingerprint;
- independent structureFingerprint, scheduleFingerprint,
  calendarFingerprint, geometryFingerprint, metadataFingerprint, and
  providerSpecificFingerprint;
- compact per-member SHA-256 and row-count records;
- providerDependenciesFingerprint, component fingerprints, and
  unsupportedDependencies.

The manifest keeps the existing raw archive SHA-256 as the transport and
provenance identity. Semantic evidence is separate. A missing, unsupported, or
older fingerprint schema is UNVERIFIED; it is never reconstructed from the raw
checksum alone.

## Normalization and classification

GTFS CSV headers are normalized using the project's existing GTFS reader.
Rows are represented by SHA-256 digests and externally sorted in bounded
100,000-row chunks. Sorting makes row order irrelevant while retaining duplicate
rows and every row value. Sequence fields such as stop_sequence and
shape_pt_sequence remain part of the row content. ZIP timestamps, compression
and member order are excluded from semantic groups. Raw checksums remain
available to identify provenance-only repacks.

Reviewed members are assigned to domains:

| Domain | Reviewed inputs |
| --- | --- |
| Structure | agency identity, routes, stops, trips, pathways and transfers |
| Schedule | stop_times and frequencies |
| Calendar | calendar and calendar_dates |
| Geometry | shapes |
| Metadata | feed_info, attributions, translations and reviewed display fields |
| Provider-specific | known input extensions; entries without a reviewed column contract remain unverified |

Unknown files, nested GTFS tables, duplicate ZIP member names, malformed CSV,
unreviewed columns, and recognized tables without a reviewed column contract
make the source UNVERIFIED. They are still fingerprinted for diagnostics.
This intentionally prevents a checksum match or partial semantic match from
being mistaken for complete compatibility.

Composed sources seal the primary archive and every configured component by
component ID. A missing or extra component makes the semantic evidence
unverified.

Change classifications are evidence only:

- ZIP_REPACK_ONLY
- SEMANTICALLY_UNCHANGED
- METADATA_ONLY
- CALENDAR_ONLY
- SCHEDULE_CHANGED
- STRUCTURE_CHANGED
- SOURCE_ADDED_OR_REMOVED
- UNVERIFIED

Changing generator/importer/configuration dependencies also makes comparison
UNVERIFIED. The planner continues to apply its existing operation support,
ownership, artifact, calendar and disk-budget gates.

## Integration and compatibility

validate_gtfs_archive(..., include_semantic_fingerprints=True) enables the
streaming fingerprint pass for verified-manifest and bootstrap callers. The
default archive-cache validation path is unchanged. Upstream verification
attaches fingerprints to each source; bootstrap recomputes them only from the
published accepted input path after checking the recorded SHA-256 and size.
Unavailable bytes, unavailable components, and legacy baseline entries without
fingerprints remain UNVERIFIED.

Bootstrap spill files are created in a disposable directory within the
candidate release and removed on success or error. Its per-input spill cap is
the currently available space above the existing 25 GiB guard threshold.
Upstream verification keeps its spill files under the already guarded isolated
workspace. The 100,000-row chunk size bounds row-hash memory; the disk cap
refuses a fingerprint pass rather than crossing its budget.

No new production cache key is read or written. External-build cache
invalidation is deliberately outside this change.

## Local benchmark

On the local Mac, a standalone Python 3.13 child process fingerprinted a
synthetic ZIP containing 500,000 stop_times rows and one agency row:

| Metric | Result |
| --- | ---: |
| Compressed archive | 1,387,177 bytes |
| Elapsed time | 2.519 s |
| Peak RSS | 43,319,296 bytes |
| Peak external-sort files | 32,000,000 bytes |
| Remaining sort files | 0 bytes |
| Fingerprint JSON | 1,751 bytes |

A separate 12-member fixture emitted 6,012 bytes of fingerprint JSON; the same
fixture replicated across 115 source slots projects to about 691,380 bytes.
These are synthetic local measurements, not measurements of the production
feeds. Real member counts, provider extensions and row distributions will
change the result.

Run the focused checks with: python3 -m unittest tests.test_normalized_provider_artifact tests.test_verified_upstream_manifest tests.test_bootstrap_incremental_baseline tests.test_incremental_build_planner tests.test_gtfs_source_cache
