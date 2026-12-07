"""Classify provider families and collect conservative scoped-SQL evidence.

Created by Anton on 2026-12-07.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping


EXTERNAL_ISOLATED_FAMILY = "external-isolated-v1"
GERMANY_FAMILY = "germany-canonical-v1"
AUSTRIAN_FAMILY = "austrian-source-v1"
LOCAL_EQUIVALENCE_FAMILIES = frozenset({EXTERNAL_ISOLATED_FAMILY})
OWNED_ENTITY_TABLES = {
    "raw_stops": ("raw_stops", "stop_id"),
    "routes": ("routes", "route_id"),
    "trips": ("trips", "trip_id"),
    "calendar": ("calendar", "service_id"),
}
SHARED_ENTITY_TYPES = (
    "raw_stops", "routes", "trips", "calendar", "calendar_dates", "transfers", "pathways",
)


def classify_sql_adapter(config: Mapping[str, object], source_role: str | None = None) -> dict[str, object]:
    """Return the importer family and explicit reasons a scoped operation is unavailable."""
    kind = config.get("kind")
    sql_enabled = kind == "external" and config.get("sqlEnabled") is True
    family = None
    reasons: list[str] = []

    if kind == "germany" and source_role == "germany":
        family = GERMANY_FAMILY
        reasons.append("incremental-provider-artifact-family-not-integrated")
    elif kind == "austria" and source_role == "austria":
        family = AUSTRIAN_FAMILY
        reasons.append("incremental-provider-artifact-family-not-integrated")
        if not config.get("identifierPrefix"):
            reasons.append("austrian-trip-route-service-namespace-is-not-configured")
        if not config.get("stopPrefix") and config.get("preserveStopIDs") is not True:
            reasons.append("austrian-stop-namespace-is-not-configured")
    elif sql_enabled:
        family = EXTERNAL_ISOLATED_FAMILY
    else:
        reasons.append("not-an-external-unified-sqlite-import")
    if kind == "external" and source_role != "external":
        reasons.append("specialized-output-role-has-independent-dependencies")
    if config.get("mergeGroup"):
        family = "external-shared-merge-group"
        reasons.append("shared-merge-group-requires-atomic-group-adapter")
    if config.get("agencyID"):
        family = "external-agency-filtered"
        reasons.append("agency-filtered-importer-needs-dedicated-equivalence-proof")
    if config.get("components"):
        family = "external-composite"
        reasons.append("composite-importer-needs-atomic-component-adapter")
    source_config = config.get("source")
    if not isinstance(source_config, Mapping):
        source_config = {}
    if config.get("supplementalStopCatalog") or source_config.get("supplementalStopCatalog"):
        reasons.append("supplemental-stop-catalog-needs-atomic-artifact-adapter")
    if config.get("buildRadarTopology") or source_config.get("buildRadarTopology"):
        reasons.append("radar-topology-dependency-not-integrated")
    if kind == "external" and config.get("mode") not in ("canonical", "exact-stop-with-parent-fallback"):
        reasons.append("unsupported-static-departure-mode")
    if family == EXTERNAL_ISOLATED_FAMILY and not config.get("identifierPrefix"):
        reasons.append("trip-route-service-namespace-is-not-configured")
    if family == EXTERNAL_ISOLATED_FAMILY and not config.get("stopPrefix"):
        reasons.append("stop-namespace-is-not-configured")

    eligible = family == EXTERNAL_ISOLATED_FAMILY and not reasons
    if family is None and kind == "external":
        family = "external-unclassified"
    return {
        "importerFamily": family or (str(kind) if kind else "unclassified"),
        "sqliteImporterSupported": bool(sql_enabled or family in {GERMANY_FAMILY, AUSTRIAN_FAMILY}),
        "implementationSupported": eligible,
        "localEquivalenceVerified": family in LOCAL_EQUIVALENCE_FAMILIES,
        "productionEvidenceVerified": False,
        "supported": False,
        "reasons": sorted(set(reasons)),
    }


def ownership_evidence(connection: sqlite3.Connection, provider_id: str) -> dict[str, object]:
    """Verify provider row ownership and its SQL dependency closure."""
    tables = {
        str(row[0]) for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table'")
    }
    required = {"provider_entities", "provider_city_stops", "provider_city_modes"}
    if not required <= tables:
        return {"verified": False, "reasons": ["ownership-schema-missing"], "entityCounts": {}, "cities": []}

    reasons: list[str] = []
    counts = {
        entity_type: connection.execute(
            "SELECT count(*) FROM provider_entities WHERE provider_id=? AND entity_type=?",
            (provider_id, entity_type),
        ).fetchone()[0]
        for entity_type in (*OWNED_ENTITY_TABLES, "calendar_dates", "transfers", "pathways")
    }
    for required_type in ("raw_stops", "routes", "trips"):
        if not counts[required_type]:
            reasons.append(f"owned-{required_type}-missing")
    if not counts["calendar"] and not counts["calendar_dates"]:
        reasons.append("owned-calendar-missing")

    for entity_type, (table, key) in OWNED_ENTITY_TABLES.items():
        if table not in tables:
            reasons.append(f"owned-table-missing:{table}")
            continue
        if connection.execute(
            f"""SELECT 1 FROM provider_entities p WHERE p.provider_id=? AND p.entity_type=?
                 AND NOT EXISTS (SELECT 1 FROM {table} t WHERE t.{key}=p.key_1) LIMIT 1""",
            (provider_id, entity_type),
        ).fetchone():
            reasons.append(f"orphan-ownership:{entity_type}")
    for entity_type in SHARED_ENTITY_TYPES:
        if connection.execute(
            """SELECT 1 FROM provider_entities mine JOIN provider_entities other
                 ON mine.entity_type=other.entity_type AND mine.key_1=other.key_1
                 WHERE mine.provider_id=? AND mine.entity_type=? AND other.provider_id<>mine.provider_id
                 LIMIT 1""",
            (provider_id, entity_type),
        ).fetchone():
            reasons.append(f"shared-entity:{entity_type}")

    relationship_checks = (
        ("calendar_dates", """SELECT 1 FROM provider_entities p
            WHERE p.provider_id=? AND p.entity_type='calendar_dates' AND NOT EXISTS (
              SELECT 1 FROM calendar_dates d WHERE d.service_id=p.key_1
                AND d.service_date=p.key_2 AND CAST(d.exception_type AS TEXT)=p.key_3) LIMIT 1"""),
        ("transfers", """SELECT 1 FROM provider_entities p
            WHERE p.provider_id=? AND p.entity_type='transfers' AND NOT EXISTS (
              SELECT 1 FROM transfers t WHERE p.key_1=(t.from_stop_id || char(31) || t.to_stop_id || char(31) ||
                t.from_trip_id || char(31) || t.to_trip_id || char(31) || t.from_route_id || char(31) || t.to_route_id)
            ) LIMIT 1"""),
        ("pathways", """SELECT 1 FROM provider_entities p
            WHERE p.provider_id=? AND p.entity_type='pathways' AND NOT EXISTS (
              SELECT 1 FROM pathways x WHERE x.pathway_id=p.key_1 AND x.from_stop_id=p.key_2
                AND x.to_stop_id=p.key_3) LIMIT 1"""),
    )
    for entity_type, statement in relationship_checks:
        if counts[entity_type] and (
            entity_type not in tables or connection.execute(statement, (provider_id,)).fetchone()
        ):
            reasons.append(f"orphan-ownership:{entity_type}")

    if connection.execute(
        """SELECT 1 FROM trips t
             JOIN provider_entities own ON own.entity_type='trips' AND own.key_1=t.trip_id
                AND own.provider_id=?
             WHERE NOT EXISTS (SELECT 1 FROM stop_times st WHERE st.trip_id=t.trip_id)
                OR NOT EXISTS (SELECT 1 FROM provider_entities r WHERE r.provider_id=?
                    AND r.entity_type='routes' AND r.key_1=t.route_id)
                OR (NOT EXISTS (SELECT 1 FROM provider_entities c WHERE c.provider_id=?
                    AND c.entity_type='calendar' AND c.key_1=t.service_id)
                    AND NOT EXISTS (SELECT 1 FROM provider_entities d WHERE d.provider_id=?
                    AND d.entity_type='calendar_dates' AND d.key_1=t.service_id))
             LIMIT 1""",
        (provider_id, provider_id, provider_id, provider_id),
    ).fetchone():
        reasons.append("trip-dependency-closure-incomplete")

    if connection.execute(
        """SELECT 1 FROM stop_times st
             JOIN provider_entities trip_owner ON trip_owner.entity_type='trips'
                AND trip_owner.key_1=st.trip_id AND trip_owner.provider_id=?
             WHERE NOT EXISTS (SELECT 1 FROM provider_entities stop_owner
                 WHERE stop_owner.entity_type='raw_stops' AND stop_owner.key_1=st.raw_stop_id
                    AND stop_owner.provider_id=?) LIMIT 1""",
        (provider_id, provider_id),
    ).fetchone():
        reasons.append("stop-time-stop-ownership-incomplete")

    cities = sorted({str(row[0]) for row in connection.execute(
        "SELECT city_id FROM provider_city_modes WHERE provider_id=? UNION "
        "SELECT city_id FROM provider_city_stops WHERE provider_id=?",
        (provider_id, provider_id),
    )})
    if not cities:
        reasons.append("provider-city-output-dependency-missing")
    if not connection.execute(
        "SELECT 1 FROM provider_city_modes WHERE provider_id=? LIMIT 1", (provider_id,),
    ).fetchone():
        reasons.append("provider-city-mode-missing")
    if connection.execute(
        """SELECT 1 FROM provider_city_stops s WHERE s.provider_id=? AND NOT EXISTS (
              SELECT 1 FROM provider_city_modes m WHERE m.provider_id=s.provider_id AND m.city_id=s.city_id)
             LIMIT 1""",
        (provider_id,),
    ).fetchone():
        reasons.append("provider-city-mode-incomplete")
    for city_id in cities:
        if connection.execute(
            """SELECT 1 FROM provider_city_modes WHERE city_id=? AND provider_id<>?
                 UNION ALL SELECT 1 FROM provider_city_stops WHERE city_id=? AND provider_id<>? LIMIT 1""",
            (city_id, provider_id, city_id, provider_id),
        ).fetchone():
            reasons.append(f"shared-city-output:{city_id}")
    if connection.execute(
        """SELECT 1 FROM provider_city_stops own
             WHERE own.provider_id=? AND NOT EXISTS (
                 SELECT 1 FROM provider_entities e WHERE e.provider_id=own.provider_id
                   AND e.entity_type='raw_stops' AND e.key_1=own.stop_id) LIMIT 1""",
        (provider_id,),
    ).fetchone():
        reasons.append("city-stop-membership-ownership-incomplete")

    if "agencies" in tables and "routes" in tables:
        if connection.execute(
            """SELECT 1 FROM routes mine JOIN provider_entities mine_owner
                    ON mine_owner.entity_type='routes' AND mine_owner.key_1=mine.route_id
                       AND mine_owner.provider_id=?
                 JOIN routes other ON other.agency_id=mine.agency_id AND other.route_id<>mine.route_id
                 JOIN provider_entities other_owner
                    ON other_owner.entity_type='routes' AND other_owner.key_1=other.route_id
                       AND other_owner.provider_id<>mine_owner.provider_id
                 WHERE mine.agency_id<>'' LIMIT 1""",
            (provider_id,),
        ).fetchone():
            reasons.append("shared-agency-dependency")

    return {
        "verified": not reasons,
        "reasons": sorted(set(reasons)),
        "entityCounts": counts,
        "cities": cities,
    }


def scoped_operation_evidence(
    connection: sqlite3.Connection,
    provider_id: str,
    config: Mapping[str, object],
    source_role: str,
    *,
    published_window: Mapping[str, object] | None,
    generator_input_sha256: str | None,
    accepted_input_sha256: str,
    stop_data_sealed: bool,
    dependency_fingerprints: Mapping[str, str],
    stop_data_sha256: str | None,
) -> dict[str, object]:
    """Combine family, ownership, calendar, and published-output evidence."""
    result = classify_sql_adapter(config, source_role)
    ownership = ownership_evidence(connection, provider_id)
    blockers = list(result["reasons"])
    if not ownership["verified"]:
        blockers.extend(ownership["reasons"])
    if published_window is None:
        blockers.append("published-calendar-window-missing")
    if generator_input_sha256 != accepted_input_sha256:
        blockers.append("generator-input-receipt-mismatch")
    if not stop_data_sealed:
        blockers.append("published-stop-data-not-sealed")
    if set(dependency_fingerprints) != {"config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar"}:
        blockers.append("provider-dependency-contract-incomplete")
    if not stop_data_sha256:
        blockers.append("published-stop-data-fingerprint-missing")
    eligible = not blockers
    return {
        "schemaVersion": 1,
        "importerFamily": result["importerFamily"],
        "implementationSupported": result["implementationSupported"],
        "localEquivalenceVerified": result["localEquivalenceVerified"],
        "productionEvidenceVerified": eligible,
        "supported": eligible,
        "ownership": ownership,
        "calendarWindowVerified": published_window is not None,
        "generatorInputSHA256": generator_input_sha256,
        "acceptedInputSHA256": accepted_input_sha256,
        "dependencyFingerprints": dict(dependency_fingerprints),
        "stopDataSealed": stop_data_sealed,
        "stopDataSHA256": stop_data_sha256,
        "blockers": sorted(set(blockers)),
    }


def configured_family(source: Mapping[str, object], role: str, config: Mapping[str, object]) -> str:
    """Name the actual input family without inferring support from provider IDs."""
    if config.get("kind") == "germany":
        return f"importer:{GERMANY_FAMILY}"
    if config.get("kind") == "austria":
        return f"importer:{AUSTRIAN_FAMILY}"
    if role != "external":
        return f"generator:{role}"
    classification = classify_sql_adapter(config, role)
    return f"importer:{classification['importerFamily']}"


def generator_family(source_role: str) -> str:
    """Map registry roles to the pipeline output generator family."""
    return {
        "external": "external-gtfs-provider-artifacts",
        "germany": "german-departure-index-and-stop-packages",
        "austria": "austrian-gtfs-artifacts",
        "stop-package-gtfs": "provider-stop-and-route-packages",
        "separate-departure-index-gtfs": "swiss-departure-index",
        "supplemental-stop-catalog": "supplemental-stop-catalog",
        "supplemental-transit-systems": "kyiv-transit-systems-generator",
    }.get(source_role, f"generator:{source_role}")
