# Phase 5.7.4: RouteRecall Geometry Evidence

## Scope and evidence source

Geometry provider inventory is read from the RouteRecall geometry registry named by the verification contract. Enabled registry entries must be represented exactly once and bound to a verified upstream source or composite component. No provider IDs are embedded in the geometry planner.

The fingerprint follows the current `GTFSShapesImporter` behavior: selected bus routes, agency metadata, imported stops, eligible trips, valid ordered stop-time rows, referenced shapes, provider import settings, and the exact importer fingerprint. Unknown or duplicate importer inputs fail closed. Calendar/service selection, feed metadata, departure times, and whole-ZIP content have separate fingerprints.

Fingerprints are computed in one streaming pass per recognized GTFS member. Row-multiset hashing uses bounded sorted chunks in a private temporary directory. Chunks are removed on success or exception; the configured 70 GiB temporary ceiling and 25 GiB free-space reserve are enforced.

## Operations and readiness

The planner reports independent fields:

- `sqliteOperation`: unified `departures.sqlite` work; external geometry evidence never changes this operation.
- `geometryOperation`: reuse of current geometry or a detached geometry rebuild.
- `runtimeIndexOperation`: reuse or detached refresh when calendar, feed identity, or provider runtime metadata is stale.
- `candidateReadiness`: consumer preflight requirement or a specific fail-closed blocker.

Calendar, schedule-time, feed metadata, provider runtime configuration, and ZIP packaging changes do not by themselves change the geometry fingerprint. A changed trip-to-pattern or ordered trip-to-stop mapping is structural and requires a detached index rebuild. A calendar or feed identity change may reuse the geometry component while requiring a detached runtime-index refresh.

## Missing or empty candidate geometry

A missing `shapes.txt`, or one with no points for the candidate's referenced shape IDs, is recorded as `GEOMETRY_UNAVAILABLE`. It never replaces the mounted index. `PRESERVED_COMPATIBLE` is allowed only when the current index has a valid seal, the baseline geometry and runtime evidence match that seal, and every non-shape geometry input, trip-to-pattern mapping, importer setting, and runtime fingerprint is unchanged. The result remains `REQUIRES_CONSUMER_PREFLIGHT`; it is not an activation approval.

When those proofs do not match, the planner reports `PRESERVED_UNVERIFIED`, keeps the current index untouched, and blocks candidate readiness. Geometry evidence is kept separate from SQLite blockers, so the planner can still classify independent `departures.sqlite` work without requesting a full rebuild solely because shape points are missing. Release activation stays blocked until a detached index is compatible or an explicit degraded consumer check is implemented and passes.

RouteRecall's existing resolver can continue from unavailable provider geometry to its configured OSM geometry store and, if that cannot produce a line, to ordered stop coordinates. This fallback is diagnostic evidence only. A degraded release may be considered only after the actual RouteRecall API confirms the expected route and stop pattern and returns an acceptable fallback source and quality for every required probe. This planner does not automatically approve degraded activation.

`ZIP_REPACK_ONLY` is emitted only when uncompressed member names and contents match while archive bytes differ. Otherwise, a semantic no-op is reported as `SEMANTICALLY_UNCHANGED`; raw archive SHA remains provenance evidence.

## Index trust

The mounted SQLite and its artifact manifest must be sealed. Reuse additionally requires importer-produced evidence binding the index to geometry, trip-pattern mapping, importer/configuration, calendar/runtime metadata, the reference archive, and `shapes.txt` fingerprints. Matching a candidate archive SHA alone is insufficient.

The current RouteRecall artifact writer does not persist this Phase 5.7.4 evidence. Existing indexes therefore remain `UNVERIFIED` until a later RouteRecall change emits the sealed evidence or a detached build creates a new independently verified artifact. No published index or production mount is modified by this code.

## Detached geometry path

When geometry or mapping changes, the planner proposes `REBUILD_DETACHED` and leaves unified SQLite unchanged. A future approved geometry-only operation can use RouteRecall's existing GTFS shapes importer and immutable artifact manager to build an inactive provider artifact, validate the artifact and consumer contract, and only then separately approve activation. This Phase does not implement or execute activation.

## Contract requirements

The external geometry contract identifies the registry path and SHA-256, one item for every enabled provider, index path, reference and candidate ZIP paths, namespaces, upstream source/component binding, exact importer fingerprint, and optional importer profile. The verified upstream manifest must prove that the candidate archive SHA equals the bound source/component SHA. The generated manifest records compact fingerprints, classifications, operations, readiness, and provenance without copying the input ZIPs or SQLite indexes.
