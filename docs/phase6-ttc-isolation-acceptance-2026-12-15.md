# Phase 6 — TTC isolation and execution plan

Published baseline: `20261211T003504CET-335844`. The committed checkpoint and its ownership flag were inspected read-only. This is a full-mode execution plan and published capability inventory, not a verified incremental execution plan. The active database and checkpoint were not changed.

TTC Surface and Subway are optional and require complete coverage of the configured static window, evaluated after route-type selection. An unavailable or incomplete feed is recorded as skipped-unavailable. A subsequently valid feed can return automatically. No public identifiers are rewritten in the published baseline. Toronto schedules can be absent while both feeds are skipped.

The current production baseline has no semantic fingerprint schema version. Its stored operations do not prove compatibility with changed importer/shared-input fingerprints. Full checksum and output seal verification remain required by the planner. A new successful ordinary full build can publish fresh evidence; no full build or timer was started here.

Real official ZIP validation for 2026-12-15 through 2026-12-29 isolated both feeds after route selection. Surface SHA-256 `e084e87dafa81a9bc954dbc991480d209d637b623d1c13189e1d6c8975b94821`; Subway SHA-256 `70374b5a2312301729c6db97be5856d9012c9204e11918b83c25dd066e3db4bb`. The previous two-feed isolated import passed with 102,102 trips and 3,294,170 stop times. The 91 reused trip IDs prevent an unambiguous splice of the old and new Surface feeds. Four unreferenced trips explicitly marked Not In Service lacked stop times and were omitted from the scoped import.

Paired pytest on Python 3.13.12, SQLite 3.50.4 and pytest 9.2.0: baseline 1,650 passed, 104 failed, 6 skipped; final 1,668 passed, 104 failed, 2 skipped. The 98 unique failure-summary IDs and all 105 error lines matched. Counts include subtests. The final targeted early-validation suite passed 22 tests and 11 subtests. The previous published Bootstrap contained 114 sources and one skipped source, with 108 SQL ownership witnesses. These are stored witnesses, not a fresh verification of every ownership row.

The table lists the published capabilities verbatim. Full-mode actions are conditional on normal validation and configuration, and are not predictions of fresh upstream availability.

| Source | Full-mode action | Published operations | SQL ownership witness |
|---|---|---|---|
| 511-bay-area | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-adelaide | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-nt-alice-springs | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-nt-darwin | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-tasmania | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-translink-bowen | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-translink-cairns | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-translink-fraser-coast | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-translink-innisfail | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-translink-seq | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-transperth | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-transport-canberra | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| australia-transport-nsw | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| cta-chicago | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY, SCOPED_UPDATE | yes |
| finland-digitraffic | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-foli | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-hameenlinna | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-harma | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-hsl | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-joensuu | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-kajaani | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-korsisaari | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-kotka | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-kouvola | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-kuopio | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-lahti | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-lappeenranta | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-linkki | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-mikkeli | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-oulu | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-pahkakankaanliikenne | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-pohjolanmatka | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-pori | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-raasepori | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-rauma | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-rovaniemi | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-salo | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-tampere | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-vaasa | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| finland-varely | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| germany | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| ireland | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| kaernten | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| king-county-metro | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| kyiv | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| kyiv-systems | VALIDATE_ARTIFACT | — | no |
| kyiv:supplemental-stop-catalog | VALIDATE_ARTIFACT | REUSE | no |
| linz-ag | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| mbta-boston | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| mta-ny-mta-bus | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| mta-ny-nyct-bus | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| mta-ny-subway | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| netherlands | VALIDATE_ARTIFACT | — | no |
| norway | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| ooevv | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| poland-bialystok | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-bydgoszcz | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-czestochowa | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-elblag | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-elk | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-gdansk | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-gdynia | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-gorzow | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-gzm | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-kalisz | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-kielce | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-kolobrzeg | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-konin | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-koszalin | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-krakow-a | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-krakow-m | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-krakow-t | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-krosno | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-kutno | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-legnica | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-leszno | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-lodz | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-lublin | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-mielec | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-olsztyn | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-opole | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-oswiecim | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-pila | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-poznan | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-przemysl | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-radom | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-rybnik | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-rzeszow | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-sanok | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-siedlce | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-starachowice | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-suwalki | VALIDATE_OR_SKIP | — | no |
| poland-swinoujscie | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-szczecin | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-tarnow | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-torun | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-walbrzych | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-warsaw | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-wkd | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| poland-wroclaw | VALIDATE_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| rnv | VALIDATE_ARTIFACT | — | no |
| salzburg | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| steiermark | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| stm-montreal | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY, SCOPED_UPDATE | yes |
| sweden | CONDITIONAL | REUSE, CALENDAR_ONLY | yes |
| swiss | VALIDATE_ARTIFACT | — | no |
| tirol | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| translink | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| ttc-subway | VALIDATE_WINDOW_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| ttc-surface | VALIDATE_WINDOW_OR_SKIP | REUSE, CALENDAR_ONLY | yes |
| vbb | VALIDATE_ARTIFACT | — | no |
| vor | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| vorarlberg | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| wmata-bus | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
| wmata-rail | VALIDATE_AND_BUILD | REUSE, CALENDAR_ONLY | yes |
