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
