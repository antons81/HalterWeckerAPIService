# Phase 6 — source preflight, 2026-12-15

Snapshot: active release `20261211T003504CET-335844`, requested window 2026-12-15…2027-01-04. This is a diagnostic inventory, not an executable plan.

All 115 online resolutions were recorded. Per-source verification ran to completion for 58, including incomplete calendars; 57 were not completed after confirmed calendar blockers. Calendar metadata is only an upper bound: `possible` does not prove linked service coverage. Non-schedule sources are marked `n/a`. `FULL_REBUILD` below is the per-source planner permission, not an instruction to run a full build.

| Provider | Class | Online | Raw changed | Calendar metadata gaps | Verified | Proposed / permitted | Blockers |
|---|---|---|---|---|---|---|---|
| 511-bay-area | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-adelaide | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-nt-alice-springs | required | unchanged | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-nt-darwin | required | unchanged | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-tasmania | required | unchanged | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-translink-bowen | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-translink-cairns | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-translink-fraser-coast | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-translink-innisfail | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-translink-seq | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-transperth | required | unchanged | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-transport-canberra | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| australia-transport-nsw | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| cta-chicago | required | unchanged | no | 2027-01-01…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven |
| finland-digitraffic | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-foli | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-hameenlinna | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-harma | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-hsl | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-joensuu | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-kajaani | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-korsisaari | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-kotka | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-kouvola | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-kuopio | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-lahti | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-lappeenranta | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-linkki | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-mikkeli | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-oulu | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-pahkakankaanliikenne | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-pohjolanmatka | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-pori | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-raasepori | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-rauma | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-rovaniemi | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-salo | required | preserved-stale | yes | 2027-01-01…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-tampere | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-vaasa | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| finland-varely | required | preserved-stale | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| germany | germany | updated | yes | possible | no | — / — | — |
| ireland | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| kaernten | austria | unchanged | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| king-county-metro | required | preserved-stale | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| kyiv | required | updated | yes | possible | yes | FULL_REBUILD / FULL_REBUILD | namespace-changed |
| kyiv-systems | artifact | verified | yes | n/a | yes | REUSE / REUSE | — |
| kyiv:supplemental-stop-catalog | artifact | verified | no | n/a | yes | REUSE / REUSE | — |
| linz-ag | austria | unchanged | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| mbta-boston | required | updated | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| mta-ny-mta-bus | required | unchanged | no | 2027-01-03…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| mta-ny-nyct-bus | required | updated | no | 2027-01-03…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| mta-ny-subway | required | unchanged | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| netherlands | artifact | updated | yes | n/a | no | — / — | — |
| norway | required | updated | yes | possible | no | — / — | — |
| ooevv | austria | unchanged | yes | possible | no | — / — | — |
| poland-bialystok | optional | updated | yes | possible | no | — / — | — |
| poland-bydgoszcz | optional | updated | yes | possible | no | — / — | — |
| poland-czestochowa | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-elblag | optional | unchanged | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-elk | optional | updated | yes | possible | no | — / — | — |
| poland-gdansk | optional | skipped-unavailable | unknown | skipped-unavailable | no | — / — | — |
| poland-gdynia | optional | updated | yes | possible | no | — / — | — |
| poland-gorzow | optional | unchanged | no | 2026-12-31…2027-01-04 | no | — / — | — |
| poland-gzm | optional | skipped-unavailable | unknown | skipped-unavailable | no | — / — | — |
| poland-kalisz | optional | updated | yes | possible | no | — / — | — |
| poland-kielce | optional | unchanged | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-kolobrzeg | optional | updated | yes | possible | no | — / — | — |
| poland-konin | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-koszalin | optional | updated | yes | 2026-12-26…2027-01-04 | no | — / — | — |
| poland-krakow-a | optional | updated | yes | possible | no | — / — | — |
| poland-krakow-m | optional | unchanged | yes | possible | no | — / — | — |
| poland-krakow-t | optional | updated | yes | possible | no | — / — | — |
| poland-krosno | optional | updated | yes | possible | no | — / — | — |
| poland-kutno | optional | preserved-stale | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-legnica | optional | preserved-stale | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-leszno | optional | updated | yes | possible | no | — / — | — |
| poland-lodz | optional | updated | yes | possible | no | — / — | — |
| poland-lublin | optional | unchanged | no | possible | no | — / — | — |
| poland-mielec | optional | updated | yes | possible | no | — / — | — |
| poland-olsztyn | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-opole | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-oswiecim | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-pila | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-poznan | optional | updated | yes | 2026-12-24…2027-01-04 | no | — / — | — |
| poland-przemysl | optional | preserved-stale | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-radom | optional | unchanged | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-rybnik | optional | preserved-stale | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-rzeszow | optional | unchanged | no | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-sanok | optional | preserved-stale | no | possible | no | — / — | — |
| poland-siedlce | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-starachowice | optional | updated | yes | possible | no | — / — | — |
| poland-suwalki | optional | skipped-unavailable | unknown | skipped-unavailable | no | — / — | — |
| poland-swinoujscie | optional | updated | yes | possible | no | — / — | — |
| poland-szczecin | optional | unchanged | no | possible | no | — / — | — |
| poland-tarnow | optional | updated | yes | possible | no | — / — | — |
| poland-torun | optional | unchanged | yes | possible | no | — / — | — |
| poland-walbrzych | optional | updated | yes | 2027-01-01…2027-01-04 | no | — / — | — |
| poland-warsaw | optional | updated | yes | possible | no | — / — | — |
| poland-wkd | optional | updated | yes | possible | no | — / — | — |
| poland-wroclaw | optional | unchanged | no | 2026-12-21…2027-01-04 | no | — / — | — |
| rnv | artifact | updated | yes | n/a | no | — / — | — |
| salzburg | austria | unchanged | yes | possible | no | — / — | — |
| steiermark | austria | updated | yes | possible | no | — / — | — |
| stm-montreal | required | unchanged | no | possible | no | — / — | — |
| sweden | conditional | updated | yes | possible | no | — / — | — |
| swiss | artifact | unchanged | yes | n/a | no | — / — | — |
| tirol | austria | unchanged | yes | possible | no | — / — | — |
| translink | required | unchanged | yes | 2027-01-04 | no | — / — | — |
| ttc-subway | required | updated | yes | 2026-12-15…2026-12-19, 2027-01-03…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| ttc-surface | required | unchanged | no | 2026-12-20…2027-01-04 | yes | SCOPED_UPDATE / FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| vbb | artifact | unchanged | yes | n/a | yes | REUSE / REUSE | — |
| vor | austria | unchanged | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| vorarlberg | austria | unchanged | yes | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| wmata-bus | required | preserved-stale | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |
| wmata-rail | required | preserved-stale | no | possible | yes | SCOPED_UPDATE / FULL_REBUILD | operation-not-proven-by-bootstrap |

The seven required sources with metadata gaps are CTA Chicago, Finland Salo, MTA Bus, NYCT Bus, Translink, TTC Subway and TTC Surface. Six of these also returned incomplete coverage in the linked-timetable validator; Translink requires full linked-timetable verification. Optional sources retain their existing skip policy. No production data was changed.

## Phase 6 — offline planning after TTC checks, 2026-12-15

This inventory is diagnostic and is not authorization to run the pipeline. It uses the published metadata and cache-head metadata, not fresh online verification or a new checksum of the production files. The requested window is 2026-12-15 through 2026-12-29. Cache equality is based on recorded SHA-256 and file size only. The planner is deliberately supplied with unverified current ownership and calendar evidence.

Active release: `20261211T003504CET-335844`. Result: **FULL_REBUILD / NO-GO**. No pipeline or timer was started. Global blockers include changed importer and shared-input fingerprints. Current ownership was not revalidated in this offline diagnostic. The recovery path was exercised against copied receipt metadata only; actual release seals must still be verified by production preflight. Published operation recovery is conditional on verifying the real release seals, matching receipts, schema, namespace and ownership. It does not modify the published baseline.

TTC: the official Surface archive ends on 2026-12-19. The newer official combined feed starts on 2026-12-20. Of the trip IDs used in these disjoint windows, 91 occur in both feeds and all 91 refer to different routes. A direct union cannot preserve the public trip-to-route relationship. The configured Subway feed also contains Surface routes. The local route partition and stable stop-code handling prevent this double import, but do not establish a safe temporal splice. Four explicit Not In Service trips without stop_times are omitted only when unreferenced. The real isolated import of the two older feeds passed integrity with 102,102 trips, 3,294,170 stop_times and zero duplicate trip/sequence keys, untimed trips or shared raw stop IDs. Public route IDs 1, 2 and 4 are reused for distinct shuttle bus and subway routes; the existing provider namespaces keep them separate.

Evidence SHA-256: Surface `e084e87dafa81a9bc954dbc991480d209d637b623d1c13189e1d6c8975b94821`; published Subway cache `d198496b0e71bb1bb56be81cac854c76edd99651b33fccea050590b6d5cf4818`; newer combined TTC feed `70374b5a2312301729c6db97be5856d9012c9204e11918b83c25dd066e3db4bb`. The captured realtime feed matched 2,375 trip/route pairs in the older Surface feed and none in the newer combined feed. This is a point-in-time observation.

The paired pytest run used Python 3.13, SQLite 3.50.4 and pytest 9.2.0. Baseline 74dce8d had 1,650 passed, 104 failed and 6 skipped. The working changes had 1,655 passed, 104 failed and 6 skipped. All 98 distinct failure-summary IDs and normalized error lines matched. The count of failures includes subtests.

| Source | Cache metadata | Proposed | Permitted in offline diagnostic | Blockers |
|---|---|---|---|---|
| 511-bay-area | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-adelaide | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-nt-alice-springs | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-nt-darwin | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-tasmania | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-translink-bowen | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-translink-cairns | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-translink-fraser-coast | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-translink-innisfail | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-translink-seq | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-transperth | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-transport-canberra | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| australia-transport-nsw | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| cta-chicago | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| finland-digitraffic | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-foli | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-hameenlinna | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-harma | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-hsl | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-joensuu | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-kajaani | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-korsisaari | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-kotka | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-kouvola | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-kuopio | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-lahti | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-lappeenranta | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-linkki | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-mikkeli | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-oulu | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-pahkakankaanliikenne | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-pohjolanmatka | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-pori | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-raasepori | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-rauma | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-rovaniemi | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-salo | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-tampere | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-vaasa | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| finland-varely | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| germany | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| ireland | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| kaernten | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| king-county-metro | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| kyiv | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| kyiv-systems | not-established | REUSE | REUSE |  |
| kyiv:supplemental-stop-catalog | not-established | REUSE | REUSE |  |
| linz-ag | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| mbta-boston | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| mta-ny-mta-bus | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| mta-ny-nyct-bus | not-established | SCOPED_UPDATE | FULL_REBUILD | verified-archive-unavailable, required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| mta-ny-subway | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| netherlands | different | REUSE | REUSE |  |
| norway | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| ooevv | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-bialystok | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-bydgoszcz | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-czestochowa | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-elblag | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-elk | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-gdansk | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-gdynia | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-gorzow | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-gzm | same-as-published | FULL_REBUILD | FULL_REBUILD | required-calendar-coverage-unproven, namespace-changed |
| poland-kalisz | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-kielce | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-kolobrzeg | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-konin | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-koszalin | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-krakow-a | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-krakow-m | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-krakow-t | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-krosno | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-kutno | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-legnica | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-leszno | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-lodz | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-lublin | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-mielec | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-olsztyn | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-opole | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-oswiecim | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-pila | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-poznan | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-przemysl | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-radom | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-rybnik | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-rzeszow | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-sanok | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-siedlce | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-starachowice | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-suwalki | not-established | — | SKIPPED_UNAVAILABLE |  |
| poland-swinoujscie | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-szczecin | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-tarnow | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-torun | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-walbrzych | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| poland-warsaw | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-wkd | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| poland-wroclaw | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| rnv | same-as-published | REUSE | REUSE |  |
| salzburg | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| steiermark | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| stm-montreal | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| sweden | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| swiss | different | REUSE | REUSE |  |
| tirol | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| translink | different | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven |
| ttc-subway | same-as-published | FULL_REBUILD | FULL_REBUILD | required-calendar-coverage-unproven, namespace-changed |
| ttc-surface | same-as-published | FULL_REBUILD | FULL_REBUILD | required-calendar-coverage-unproven, namespace-changed |
| vbb | different | REUSE | REUSE |  |
| vor | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| vorarlberg | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| wmata-bus | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |
| wmata-rail | same-as-published | SCOPED_UPDATE | FULL_REBUILD | required-calendar-coverage-unproven, operation-not-proven-by-bootstrap |

A permitted per-source operation in this diagnostic does not override the global plan, merge-group closure, calendar checks or geometry gates. A preserved-stale cache is not a fresh upstream verification. Recheck the upstream inputs and resolve the TTC temporal identity conflict before any manual production run.
