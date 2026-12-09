# Phase 5.7.5F — Austrian Cross-Year Identity Resolution

Run date: 2026-12-09. Starting revision: `2d8f8f0a32ecd84cf28f07942515b7e2ee94b44`.

## Real input inventory

The paired 2026 production-cache archives and official MVO 2027 archives were acquired and checked one provider at a time. Both local copies were SHA-256 checked, and `ZipFile.testzip()` passed for every archive. These inputs were deleted after their provider scan as required. The table records the exact source provenance retained from that scan.

| Provider | Dataset | 2026 archive bytes / SHA-256 | 2027 MVO version / created UTC | 2027 archive bytes / SHA-256 |
| --- | ---: | --- | --- | --- |
| VOR | 52 | 297,111,120 / `3a3c3aafca3657663e42761815f19c1d8f849bf1a01f4cfa05e0622279a318d6` | `29997` / 2026-12-04 04:30:33 | 125,263,280 / `89ca95bfd8b16ead88b244cf6ce9fda833ed573b57e854ee10f48e7b7d3b42ee` |
| Steiermark | 53 | 132,639,310 / `1cbfae3165dd493e880058eaee5359b76121d911aafa398450b29f814d21f8ac` | `30146` / 2026-12-09 04:30:57 | 63,802,280 / `5d14f21e4961418334550ecfe82c3a32cabce031d48f6bd7d54e0f6aee6aad15` |
| Salzburg | 54 | 56,975,731 / `62934d519d3f4691e0689c7e886e9d9c5a46b549a614da55c1b43d3a2df04aa9` | `30113` / 2026-12-08 04:30:44 | 23,511,314 / `0411f4bfa768b301e4daec402958989aa265e37281365f973855f24cc445b801` |
| Kärnten | 55 | 103,793,083 / `22c40991c517bf9639a93d8d047c7a5aff594fcd5e8d84eb925e93d102225db9` | `30039` / 2026-12-05 04:31:02 | 22,216,002 / `c6849b28fdce51fb15da38338232c2497a694bff83ae2cafcf00b24e70e3b070` |
| OÖVV | 56 | 103,769,474 / `6dedc7b06d0a8a7637876f959c01cc2052d0f6eed2f83e9bea6bdcda32128a4d` | `29624` / 2026-11-25 04:31:15 | 50,900,000 / `e04926a4125670f60c8d44239f08df152b8e2845a6f6043d357f396f8c3bc295` |
| Tirol | 57 | 167,053,323 / `7403e86cf2b1263aebc7c2bc4f56c88c0be68aa2daccc8d5440e73cd3970836a` | `30136` / 2026-12-09 04:30:28 | 71,549,757 / `24875476a535aaa2d71f6b78b75f39bf1a4582e77e486fb22f21af69d18c9a52` |
| Vorarlberg | 58 | 26,028,390 / `52becf76c9047dab803e3d9c766e879ad8af16b8efbb65efbddc3b9a378a8552` | `30126` / 2026-12-09 04:30:11 | 18,151,684 / `f38451d7b23c648e2c228040c602873508988a16fe1d3de1dfa7cfead52f364d` |
| Linz AG | 69 | 2,552,455 / `1384ed2bd18702a4bceffea21d2adcc13a471df8de2ae3c39893ce2c84eb43ff` | `29837` / 2026-11-30 04:30:27 | 4,559,267 / `72bb4017960ab269b0636bb13a9b72c7ec5e7b3d1d461f8ce93f9f93f4f8545d` |

## Conflict inventory from the real pair scan

This inventory reports the observed row deltas, not an assertion that the changed rows all participate in every requested window. The post-fix builder must still be run against the real archives to determine which scoped rows are selected.

| Provider | `calendar.txt` changed rows (date range / weekday pattern) | Changed routes | Changed stops | Other observed changes | Trip identity |
| --- | ---: | --- | --- | --- | --- |
| VOR | 319 (235 / 84) | 88 display metadata rows; samples include `route_long_name`, `route_color`, `route_text_color` | 9 `stop_name` only | 1 agency phone; `feed_info`, levels, and shapes changed | 0 common trip IDs; stop_times rows 10,099,909 / 3,271,561; no keyed conflicts observed |
| Steiermark | 282 (159 / 123) | 53, primarily `route_long_name` | 9 `stop_name` only | `feed_info` and shapes changed | 0 common trip IDs |
| Salzburg | 252 (192 / 60) | 39, primarily `route_long_name` | 51 `stop_name` only | `feed_info` and shapes changed; 2027 transfers table empty | 0 common trip IDs |
| Kärnten | 57 (18 / 39) | 35; includes `agency_id` changes | 6 `stop_name` only | `feed_info` and shapes changed | 0 common trip IDs |
| OÖVV | 124 (90 / 34) | 12; includes `agency_id` changes (four sampled) and names | 5 `stop_name` only | `feed_info` and shapes changed | 0 common trip IDs |
| Tirol | 528 (372 / 156) | 42; includes `agency_id` and `route_short_name` changes | 53 `stop_name` only | `feed_info` and shapes changed | 0 common trip IDs |
| Vorarlberg | 117 (64 / 53) | 4; includes `agency_id` changes | 15 `stop_name` only | 1 agency phone; `feed_info` and shapes changed | 0 common trip IDs |
| Linz AG | 148 (60 / 88) | unchanged | unchanged | 76 transfer rows differed only in `service_id`; shapes changed | 6,612 common trip IDs; 103 trip rows differed in `service_id` or `block_id`; 0 conflicting stop_times keys |

Across all eight pairs, `feed_info` version/window metadata and `shapes.txt` checksums changed. The static Austrian SQLite importer does not consume `shapes.txt`; this does not prove that a detached geometry index is compatible. Geometry remains independently `UNVERIFIED` until its own evidence is checked.

The recorded stop deltas changed only `stop_name`; no coordinate, platform, parent-station, or accessibility differences were found in that stop-delta inventory. Route `agency_id` changes remain structural and fail closed whenever those routes are selected. No global last-write-wins rule is used.

## Resolution rules and published evidence

- Identical rows deduplicate. Unreferenced old-year rows are excluded before identity conflict resolution.
- A referenced stop can retain its external `stop_id` only when coordinates are valid and unchanged and its stable location/platform/parent/accessibility fields match. A name/description change is recorded as display metadata. Coordinate or stable-field differences fail closed.
- Route display-field changes retain the route ID only when agency and route type remain stable. Agency or type changes fail closed. Agency contact metadata may change independently.
- Trip IDs are never rewritten. Same-ID annual trip rows can merge only when all other fields consumed by the static importer remain equal. `service_id` and `block_id` can differ because the importer does not materialize `block_id`; their source component/service identity is retained in the receipt. Any route, headsign, direction, or other trip-field change fails closed.
- When the same raw service ID is used by multiple annual components, the prepared archive assigns deterministic component-scoped service IDs. When the same trip ID spans different annual services, it receives a deterministic synthetic service ID while keeping the original trip ID. Exact active dates are materialized as weekday-disabled `calendar.txt` rows plus positive `calendar_dates.txt` rows within the bounded service window. The service map records each original service ID and output ID.
- Transfer `service_id` extensions are treated as non-semantic only for this importer, which does not read that extension. Optional route/trip references remain optional; their absence no longer causes a valid transfer row to be dropped.
- All unclassified conflicts fail closed. No stop, route, or trip identifier is changed in the public SQLite namespace.

The normal full-build static importer uses the same `build_window_scoped_archive` path. Its `austrian-artifacts.json` receipt now records, per source, raw component SHA/size and component identity, requested window, generator and configuration fingerprints, prepared archive SHA/size, exact calendar mapping, and redacted identity-resolution evidence. The receipt is atomically merged before candidate validation/checkpoint; existing manifest fields are preserved. Repeating the same stage is idempotent, while conflicting evidence for the same source fails.

## Resource observations

These are measurements from the pre-fix real preparation attempts, which stopped at the first calendar conflict. They measure failed attempts and temporary workspaces, not successful post-fix output generation.

| Provider | Duration | Peak RSS bytes | Temporary workspace logical bytes | Allocated bytes |
| --- | ---: | ---: | ---: | ---: |
| VOR | 59.70 s | 399,589,376 | 422,382,592 | 436,346,880 |
| Steiermark | 103.46 s | 649,101,312 | 196,449,782 | 198,516,736 |
| Salzburg | 13.40 s | 73,220,096 | 80,495,237 | 81,928,192 |
| Kärnten | 17.45 s | 110,772,224 | 126,017,277 | 140,648,448 |
| OÖVV | 8.40 s | 86,294,528 | 154,677,666 | 168,927,232 |
| Tirol | 17.07 s | 92,110,848 | 238,611,272 | 251,797,504 |
| Vorarlberg | 21.14 s | 130,465,792 | 44,188,266 | 45,228,032 |
| Linz AG | 3.98 s | 44,630,016 | 25,461,802 | 26,869,760 |

Successful post-fix prepared trip/stop_time counts, prepared archive sizes, and repeat-import timings are `UNMEASURED`: the downloaded archives were deleted after their required per-provider scan, and the VPS acquisition cutoff preceded the next scheduled full build. Do not treat the failed-attempt workspace figures above as post-fix peak estimates.

## Local regression status

`tests/test_austrian_rollover.py` exercises the production builder and importer with all eight registry entries, all five window classes (old-year only, Dec 10–24, Dec 12–26, Dec 13–27, and January), an isolated eight-provider SQLite, exact service dates, `PRAGMA integrity_check`, identity resolution, manifest receipt persistence, and deterministic cleanup. Sanitized real-conflict profiles are in `tests/fixtures/austrian-rollover-real-conflict-profiles.json`; source IDs and names are redacted while the observed changed-field profiles are retained.

Paired full-suite runs used one isolated environment for Python 3.13.12, pytest 8.4.2, and the repository `requirements.txt`:

| Revision | Collected | Passed | Failed | Skipped | Collection errors | Duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `b174ffc` production baseline | 1,454 | 1,351 | 101 | 2 | 0 | 206.48 s |
| `2d8f8f0` starting HEAD | 1,619 | 1,512 | 101 | 6 | 0 | 226.14 s |
| Current local implementation | 1,633 | 1,530 | 101 | 2 | 0 | 245.06 s |

The exact 101 failure IDs and normalized failure messages match the production baseline at both later revisions: 0 new IDs, 0 resolved IDs, 0 changed messages, and 0 collection errors. The test command returned 1 because the suite retains those 101 known failures. The new Austrian fixtures and all other non-legacy tests passed.

The targeted Austrian suite passed 29 tests and 3 subtests. The real post-fix acceptance has not yet been rerun. Therefore this local implementation is not deployment-ready until the eight official archive pairs are reprocessed in a safe acquisition window and the remaining agency-ID route conflicts are shown either to be unselected or resolved with additional evidence.
