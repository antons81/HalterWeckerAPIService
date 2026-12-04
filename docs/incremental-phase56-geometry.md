# Phase 5.6 external RouteRecall geometry

## Production snapshot on 4 December 2026

The active unified release was `20261204T003509CET-3383975`. Its pointer remained
stable during the read-only API probes. RouteRecall mounted the regional shapes
store and OSM separately and read-only. The shared SQLite `trips` table has no
`shape_id` column. A direct join on unified trip IDs cannot attest geometry.

| Provider | Mounted generation | Schema | Live route and selected shape | Mount-wide candidate verdict |
| --- | --- | --- | --- | --- |
| VRR | `vrr-20261016` | 1 | Wuppertal 635, direction 0, `de:vrr:635:WSW-66-635-1-5-H-6-wsw-1`, 23 stops, 425 points | UNVERIFIED |
| VBB | `8255349c4cd3621e9c37-schema2` | 2 | Berlin 100, direction 0, `4422`, 19 stops, 255 points | UNVERIFIED |
| VRS | `3a050ea20ac239d0f12a-schema2` | 2 | Köln 132, direction 1, `3415`, 20 stops, 83 points | UNVERIFIED |

Each control route returned `gtfsShapes` from the expected provider. The
selected shape and point count matched the mounted SQLite pattern and the
stored coordinate blob matched its checksum. Search and route details found
the expected pattern. The v1 pattern and v2 geometry responses returned the
same ordered stop IDs. The VRR and VRS route namespaces differed from the
shared route IDs. VBB used native IDs in the independent index.

Recorded metadata in the mounted indexes:

| Provider | Archive SHA-256 | shapes.txt SHA-256 |
| --- | --- | --- |
| VRR | `a917af45878901a41426567a3bd35c5db02054a402d25b6fc032db9fb6ca20d2` | `2926b75491ffad669c7b005efec1ea196aef5d279ebfc443b3c7187d4d6d727e` |
| VBB | `8255349c4cd3621e9c372bbc14485cb73c4cb77bc7081cfbcb5f256f80df4c98` | `01a21c1548e81ae611da4be14705f8c0bffacd423503e918ac8d40f262e1c65f` |
| VRS | `3a050ea20ac239d0f12a9888a16fbed62e5ae097784215fff602ef09f65554d5` | `ac885b36ab4b765bc68f7db8e994c822a39484bd780c65e903f459cce4371d2a` |

These are archive hashes recorded at import. They were not recomputed from
production ZIPs in this pass. The weekly updater works with disposable raw ZIP
downloads. Exact historical reference ZIPs and a verified candidate input set
have not been established for all three mounts. A successful current API
sample does not establish a mount-wide verdict for a future candidate.

## Contract and planning

Run the structural comparison with both the original archive that produced
the mounted SQLite and the verified candidate archive for that same role.

```bash
python3 -B -m scripts.external_geometry_compatibility \
  --provider vbb --index /local/vbb/current/geometry.sqlite \
  --reference-zip /local/vbb-published.zip --candidate-zip /local/vbb-candidate.zip \
  --reference-namespace vbb-native --candidate-namespace vbb-native
```

The supplied namespace must describe the actual IDs delivered to the consumer.
The checker verifies read-only SQLite integrity, provider and schema versions,
shape checksums, and validated route, direction, trip and stop associations.
It binds the old ZIP and shapes table to the mount's recorded provenance. It
compares geometry-related tables and ordered trip/stop identifiers. Repacking
the ZIP or changing calendar files and departure times does not invalidate
this structural comparison. It is conservative about changes in raw geometry
tables and does not infer equivalence across namespaces.

With a verified manifest, pass `--external-geometry-contract` to the planner.
The JSON object has one entry each for `nrw-openvrr`, `vbb`, and `vrs-gtfs`.
Each entry provides `index`, `referenceZIP`, `candidateZIP`,
`referenceNamespace`, and `candidateNamespace`. VBB's candidate ZIP must
match the SHA-256 from the verified manifest. VRR and VRS do not stand in for
HalteWecker's German input. Their independent provider evidence is checked
separately. A geometry failure makes the result unready without rewriting the
SQLite operation as FULL_REBUILD.

The contract reads existing files and makes no geometry, OSM or SQLite
copies. The 25 GiB reserve and existing additional-disk limits are unchanged.

## Candidate consumer preflight

The detached incremental assembly CLI requires the geometry contract and
`--geometry-probes` when running `--consumer-preflight`. The latter reads an
array of pinned probes with `providerID`, `city`, `line`, `routeID`,
`patternID`, `date`, `direction`, `stopIDs`, `shapeID`, and
`coordinatesSHA256`. The last is SHA-256 of the UTF-8 compact JSON point array
with object keys sorted. It must come from an accepted reference response.

Preflight checks the actual mounted generations against the verified index
identities. It queries search, route details, pattern stops, and geometry v2.
It fails on a changed stop order, direction, shape, coordinate checksum, or
fallback. It needs a representative service date since RouteRecall applies
the independent geometry feed calendar when resolving service trips. A
calendar-only shared release does not itself require regenerating a geometry
mount. Candidate and reference service behavior still require these probes.

When inputs require a new geometry generation, use the existing independent
RouteRecall geometry builder and require the same coverage checks for the
affected provider. Automatic geometry activation is outside this contract.
The existing scheduled production full-build invocation remains unchanged.
