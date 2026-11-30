# Detached unified-pipeline artifact reuse

Created by Anton on 2026-11-30.

## Entry point

Run on a local fixture with an active-release manifest and downloaded, pinned
GTFS ZIPs. Use an output path outside the fixture's data root on the same
filesystem. The output is a detached artifact bundle, with no database
publication or runtime role.

```sh
bash scripts/run_stop_data_pipeline.sh --reuse-artifacts \
  --data-root /path/to/local-fixture \
  --inputs /path/to/input-manifest.json \
  --output /path/to/new-detached-bundle
```

The input is the Phase 1 planner manifest, including the Phase 1.1 disk
estimates. Each verified archive or component includes a local `path` relative
to the input manifest. An HTTP result is evidence from the upstream resolver.
This command does no network I/O. It verifies the actual archive checksum and
layout, applies calendar exceptions and checks the requested dates. The bundle
component set and order come from the provider configuration. Calendar proof
requires service for each requested date, so a valid sparse-service provider
can require a more specific adapter.

The baseline uses the normal `release-metadata.json` and also needs a
`phase2-artifacts.json` receipt and its `phase2-artifacts/` files. For an isolated
test fixture, run with explicit `--seed` to build this initial receipt and files
in the detached output, then load those files into the fixture baseline alongside
its corresponding manifest. The runner itself never installs anything into a
baseline. Missing proof, incompatible global dependencies and schema changes
stop the default path. No branch automatically starts a full SQLite rebuild.

## Invalidation and reuse

The planner runs before a workspace exists. Actual generator file hashes,
provider configuration and city definitions are also incorporated into reuse
keys. The result separates three structural families and the service calendar.

| Family | Inputs |
| --- | --- |
| Normalization | Archive or ordered component checksums, provider configuration, namespace and ownership |
| Stop/route/trip packages and indexes | Normalization, stop and index dependencies |
| Geometry inputs | Normalization and shapes dependency |
| Calendar | Normalized calendar tables, exceptions and the requested window |

A raw checksum change conservatively invalidates all structural families for
that provider. A shapes-only dependency rebuilds only geometry. A stop/index
dependency rebuilds the package family. CALENDAR_ONLY opens the existing
normalized provider database read-only and materializes new service days without
structural normalization or a bundle merge. NOOP verifies the existing receipts
and files but creates no staging or new output and writes zero artifact bytes.

The adapter covers independent external GTFS providers. It uses the existing
external normalization and stop/route/trip generators. The geometry artifact
contains GTFS shapes and trip-to-shape associations. It is input for a future
integration, with no claim of RouteRecall geometry output equivalence. Shared
city merge groups, special agency filters and supplemental or topology writers
require dedicated adapters. Germany, Austria and other providers outside the
external registry are outside this experiment. The branch refuses unsupported
inputs. It does not create the public city catalog or a full published bundle.
A full production inventory cannot enter this path yet.

## Writer audit and inode policy

| Writer or operation | Finding |
| --- | --- |
| `build_stop_packages.py`, `external_gtfs.py` | Several generators use `write_text` or `open("w")` on the destination. Running these against a reused inode could truncate both generations. |
| `static_departures_scoped.py` | Shared manifests, radar and attribution files are directly rewritten. Its separate SQLite logic is outside this phase. |
| `normalized_provider_artifact.py`, `external_build_cache.py` | Publish or restore via temporary paths and replacement in several paths. The external cache also has optional hardlink restores. These are separate contracts and give no blanket guarantee for every consumer. |
| `deduplicate_stop_data.py` | Existing byte-checked link/replace optimization after validation. It is unchanged and is not called by this experiment. |
| `ops/haltewecker-cleanup.sh`, `published_artifact_retention.py` | Existing pointer, dependency and inode accounting remains unchanged. The detached candidate includes files by value and has no path into the baseline. |

The experiment deliberately makes independent copies of reused payloads. It uses
no hardlinks, including for provider normalization SQLite. Each copy is written
to a new exclusive path and checked against the verified digest. Changed
artifact families use private output names. Generator workers never receive
the baseline output path. The tests verified that chmod and overwrite on the
detached geometry file have no effect on the baseline, and that deleting the
fixture baseline leaves the detached normalized database and receipt available.
Existing retention tests exercise inode accounting and actual unlink behavior on
fixtures. Production cleanup, including its systemd and Docker checks, was
outside the experiment.

## Disk budget and metrics

The Phase 1.1 model retains the existing guard. Artifact workers use its
background priority and process-group termination with an optional, stricter
stage threshold. Copies check free space between chunks. The stage only
consumes retained-artifact and workspace allowances. The forecast still
accounts for the later independent full-file SQLite copy, although this phase
never creates it. Composite archives are materialized only for a changed
source with structural work and removed as soon as its renderer completes.
Failed preparation cleans the private workspace. A complete detached bundle
is handed off with a directory replacement after checking the baseline pointer.

The JSON report includes input and source counts, reuse/rebuild counts, logical
bytes recovered by reuse, logical destination payload bytes written, allocated
destination blocks, phase timings, sampled peak usage and a NOOP reason.
For writing runs, the disk peak is the larger of the observed device free-space
delta and the measured final named allocation including the receipt. Filesystem
sampling may include unrelated process activity or miss a brief write peak.
No savings from hardlinks are credited.

Local two-source fixture measurements:

| Scenario | Reused / rebuilt files | Logical written payload | Allocated payload | Sampled peak |
| --- | ---: | ---: | ---: | ---: |
| Explicit seed | 0 / 15 | 116,921 B | 167,936 B | 172,032 B |
| NOOP | 15 / 0 | 0 B | 0 B | 0 B |
| CALENDAR_ONLY | 14 / 1 | 116,942 B | 167,936 B | 180,224 B |
| One changed source | 8 / 7 | 116,942 B | 167,936 B | 188,416 B |

These runs used synthetic ZIPs with the Chicago and Montreal source
configurations. They show copy overhead and how much generation is skipped.
They do not estimate the provider corpus, APFS allocator behavior under sustained
I/O, or the peak on the VPS. NOOP spent about 4 ms on local verification in
this fixture. The calendar and scoped artifact stages took about 5 ms and
270 ms respectively.
