# Verified upstream manifest

Run from the HalteWecker repository. The command produces planner input before
normalized artifacts, shared database import, or release assembly. The output
contains evidence and does not pin files for execution.

## Offline replay

```bash
python3 -B -m scripts.verified_upstream_manifest \
  --baseline /local/haltewecker/releases/RELEASE_ID \
  --offline-inputs /local/verified-raw-inputs \
  --valid-from 2026-12-03 --valid-through 2026-12-09 \
  --workspace-parent /local/scratch \
  --maximum-workspace-gib 20 \
  --output /local/reports/upstream.json
```

The baseline contains the published `release-metadata.json`. Provide raw
receipts using the existing `gtfs-artifacts.json`, `custom-gtfs-artifacts.json`
and `austrian-artifacts.json` formats. Their paths identify readable local raw
inputs. Paths can be relative to the receipt directory. Add the independently
validated `kyiv-supplemental-stop-catalog.json` and `kyiv-systems.json` files.
The Kyiv systems fingerprint is the upstream resource content digest carried by
the validated systems artifact, as it is in production. Include a
`supplemental.kyiv-systems.artifactSha256` in the offline raw receipt, captured
from the verified systems JSON itself. Replay checks this separately from the
upstream resource digest.

The builder recomputes GTFS and component SHA-256 values, validates ZIP contents,
and checks the requested service window with the existing agency and city
filters. Historical HTTP statuses supplied by a receipt describe the recorded
fetch only. Offline replay makes no network requests.

## Online verification with isolated cache

```bash
python3 -B -m scripts.verified_upstream_manifest \
  --online --baseline /local/haltewecker/releases/RELEASE_ID \
  --mvo-env /local/credentials/mvo.env \
  --seed-cache /local/copied-gtfs-cache \
  --seed-kyiv-cache /local/copied-kyiv-cache \
  --valid-from 2026-12-03 --valid-through 2026-12-09 \
  --workspace-parent /local/scratch \
  --maximum-workspace-gib 30 \
  --output /local/reports/upstream-online.json
```

Set `GTFS_URL`, `SWISS_GTFS_URL`, `NL_GTFS_URL`, `VBB_GTFS_URL` and
`RNV_GTFS_URL` in the environment. Supply `SWEDEN_GTFS_URL` and any other
provider credentials required by the production configuration. The MVO credentials
file is read by the existing Austrian downloader. Use a disposable workspace
parent outside the baseline, inputs and cache seed directories. The two seed
options are optional. Seed files are copied, not shared through writable links.

The online command uses the existing raw GTFS preparer, Austrian downloader,
custom-source resolver and Kyiv resource loaders. The raw preparer still checks
and assembles configured GTFS bundles. Neither mode performs provider
normalization or imports any shared timetable SQLite. Early timetable validation
uses its existing disposable link index inside the guarded workspace. The disk
guard preserves a 25 GiB reserve and monitors additional consumption against the
workspace limit. The workspace is removed on success and handled failures.

The registry determines expected external and Austrian sources. The standalone
and supplemental input roles match Bootstrap. An unhandled auxiliary type, a
missing configured source, a corrupt replay input, or a required source without
an accepted input fails verification. Only configured optional sources may
produce `skipped-unavailable`. Online fallback remains subject to each source's
existing validation and cache policy.

## Planner integration

```bash
python3 -B -m scripts.incremental_build_planner --dry-run \
  --data-root /local/haltewecker --inputs /local/reports/upstream.json
```

The manifest uses planner schema version 1 and identifies the baseline release.
Calendar evidence lists both rule coverage and dates with actual departures.
A successful calendar check for a subset of the required window does not grant
coverage over the rest. The builder carries the baseline's ownership flag as
baseline evidence. The planner still evaluates dependencies, calendar coverage
and operation eligibility. Build disk estimates remain a separate planner input
for writing plans.

### Example source with abbreviated fingerprints

```json
{
  "sourceID": "germany",
  "sourceRole": "germany",
  "status": "verified",
  "sha256": "f70e…",
  "inputFingerprint": "0be1…",
  "configurationFingerprint": "d418…",
  "httpStatus": 304,
  "cacheReuseStatus": "HTTP 304",
  "validation": "passed",
  "reason": "verified-input-checksum-unchanged",
  "coverage": {"validFrom": "2026-12-03", "validThrough": "2026-12-09"},
  "provenance": {"mode": "online-verification", "sourceID": "germany"}
}
```
