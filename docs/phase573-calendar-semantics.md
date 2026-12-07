# Phase 5.7.3 — Calendar evidence and rolling horizon

This document defines the calendar contract used by the 115-position source matrix in [Phase 5.7.2](phase572-scoped-provider-matrix.md). Source inventory and importer roles continue to come from the runtime registry; this document does not maintain a second provider list.

## Calendar meanings

Calendar validity and actual service days are separate facts:

- `DATED_SCHEDULE` reads the date intervals and weekday rules in `calendar.txt`. The interval proves that the source has a schedule model for those dates; weekday flags and `calendar_dates.txt` determine whether a trip actually runs on an individual date.
- `EXCEPTION_ONLY` records explicit `calendar_dates.txt` additions and removals. An exception-only feed proves only its explicit dates; it does not imply a continuous range between them.
- `RECURRING_SCHEDULE` is used for Kyiv Systems' weekly operating-hours model. It has no invented start/end dates and is not treated as dated GTFS coverage.
- `UNKNOWN` means no sufficient calendar semantics were proven.

`feed_info.txt` may attest the published feed validity interval when both dates are present and consistent. It can classify dates without active service only for service IDs represented by a calendar rule or an explicit addition. It does not create trips, service dates, or calendar exceptions.

The upstream evidence uses these date sets:

- `coverageDates`: requested dates for which the source validity is proven;
- `serviceDates`: dates with at least one linked, in-scope trip;
- `noServiceDates`: covered dates with no linked service;
- `uncoveredDates`: requested dates with no coverage evidence.

The sets are disjoint and partition the requested window. Evidence is bound to the verified raw archive SHA-256, requested window, timezone, and schema version. The coverage status is `confirmed-full`, `confirmed-no-service`, `partial`, `expired`, `future`, or `unknown`.

An empty `serviceDates` list does not fail validation when every requested date is covered and the source has linked trips and usable in-scope stops. An unproven date does fail; dates are never extended artificially.

## Optional unavailable feeds

The current registry contains 115 positions and 45 optional sources. Piła and Suwałki remain configured optional sources. If a preserved archive has expired calendar coverage, the planner records `SKIPPED_UNAVAILABLE`; this is not source removal and does not request a full rebuild by itself. A future valid archive returns through the existing optional-source recovery path.

## SQLite calendar-only work

Calendar-horizon-only work reuses the published structural rows and recalculates `active_services` for the requested window. If verified semantic evidence says the calendar tables themselves changed, the detached candidate imports only `calendar.txt` and `calendar_dates.txt` for a supported isolated SQL source. Before replacement it verifies pinned input identity, service ownership isolation, trip-to-service coverage, and candidate row validity. It replaces that provider's calendar rows and ownership evidence, then rebuilds the derived active-service window. Stops, routes, trips, and stop times are not reimported.

Shared service IDs, unsupported importer families, missing calendar evidence, or invalid dependencies fail closed. A failure discards the detached staging database; the active SQLite is read-only throughout.

## Source inventory and evidence status

The runtime configuration currently classifies the 115 positions as:

| Runtime family | Positions |
| --- | ---: |
| Isolated external GTFS | 61 |
| Shared external merge groups | 37 |
| Austrian sources | 8 |
| Germany canonical GTFS | 1 |
| Agency-filtered external GTFS | 1 |
| Composite external GTFS | 1 |
| Standalone departure index | 1 |
| Stop-package GTFS | 3 |
| Supplemental stop catalog | 1 |
| Kyiv Systems recurring schedule | 1 |
| **Total** | **115** |

The calendar control positions are `australia-translink-bowen`, `australia-translink-innisfail`, `finland-pahkakankaanliikenne`, `poland-gzm`, and `poland-poznan`. Their production archives and resulting evidence must be verified by the next scheduled full build or a separately approved isolated upstream check. This local phase does not infer production coverage from fixtures or from the presence of a source in configuration.

The semantic model is implemented and covered by local fixture tests. It does not grant new production operation capabilities: published Bootstrap evidence, ownership, namespace isolation, importer-family support, and output seals remain mandatory.
