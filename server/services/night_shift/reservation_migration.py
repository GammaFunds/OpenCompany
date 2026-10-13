"""Explicit SQLite migration for durable Night Shift reservations."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

PILOT_ID = "HERMES-NS-V1-E2E-PILOT-001"
PILOT_TASK_ID = "f8af407322ddede91b63a7810676297f22e22e73b16568da8b65dfa775797e7d"
PILOT_WORK_UNIT_REF = "hermes-ns-pilot-v1-001"
PILOT_REVISION = "r1"

PROTECTED_TABLES = (
    "night_shift_active_slots",
    "night_shift_execution_id_registry",
    "night_shift_execution_receipts",
    "night_shift_executions",
    "night_shift_pilot_bindings",
    "night_shift_reservation_schema",
    "night_shift_reservations",
)
EXPECTED_SCHEMA_FINGERPRINT = "b6b76bf768f7c946cd4360f92e8b864ac6b4b5604ac7a1f3a7eef22cbcc30efd"


async def reservation_schema_fingerprint(connection: Any) -> str:
    """Fingerprint protected table/index/trigger SQL, including checks and guards."""
    placeholders = ",".join("?" for _ in PROTECTED_TABLES)
    rows = (await connection.exec_driver_sql(
        f"SELECT type,name,tbl_name,sql FROM sqlite_master "
        f"WHERE type IN ('table','index','trigger') AND tbl_name IN ({placeholders}) "
        "ORDER BY type,name,tbl_name",
        PROTECTED_TABLES,
    )).all()
    schema = [
        (kind, name, table, re.sub(r"\s+", " ", sql).strip().rstrip(";") if sql else None)
        for kind, name, table, sql in rows
    ]
    return hashlib.sha256(
        json.dumps(schema, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    ).hexdigest()


async def apply_reservation_migration(engine: Any) -> None:
    """Backfill identity history and install guards in one IMMEDIATE txn."""
    if engine.dialect.name != "sqlite":
        raise RuntimeError("NIGHT_SHIFT_RESERVATION_REQUIRES_SQLITE")
    async with engine.connect() as conn:
        await conn.exec_driver_sql("BEGIN IMMEDIATE")
        try:
            prior = set((await conn.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )).scalars().all())
            core = {"night_shift_executions", "night_shift_execution_receipts", "night_shift_active_slots"}
            if not core.issubset(prior):
                raise RuntimeError("NIGHT_SHIFT_BASE_SCHEMA_INCOMPLETE")
            marker_exists = "night_shift_reservation_schema" in prior
            new_tables = {"night_shift_execution_id_registry", "night_shift_reservations", "night_shift_pilot_bindings"}
            trigger_names = {
                "ns_registry_no_update", "ns_registry_no_delete", "ns_pilot_identity_immutable",
                "ns_pilot_no_delete", "ns_pilot_claim_guard", "ns_pilot_insert_guard",
                "ns_reservation_pilot_guard", "ns_reservation_immutable", "ns_reservation_no_delete",
                "ns_execution_registry_guard", "ns_receipt_registry_guard",
                "ns_registry_insert_immutable", "ns_pilot_insert_immutable",
                "ns_reservation_insert_immutable", "ns_execution_insert_immutable",
                "ns_receipt_insert_immutable",
            }
            if not marker_exists and (prior & new_tables or (await conn.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'ns_%'"
            )).first()):
                raise RuntimeError("RESERVATION_MIGRATION_PARTIAL_STATE")
            if marker_exists:
                version = (await conn.exec_driver_sql(
                    "SELECT version FROM night_shift_reservation_schema"
                )).scalar_one_or_none()
                installed = set((await conn.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'ns_%'"
                )).scalars().all())
                fingerprint = await reservation_schema_fingerprint(conn)
                if (version != 1 or not new_tables.issubset(prior)
                        or installed != trigger_names
                        or fingerprint != EXPECTED_SCHEMA_FINGERPRINT):
                    raise RuntimeError("RESERVATION_MIGRATION_GUARD_DRIFT")
                missing_history = (await conn.exec_driver_sql("""
                    SELECT h.execution_id FROM (
                      SELECT execution_id FROM night_shift_executions
                      UNION SELECT execution_id FROM night_shift_execution_receipts
                    ) h LEFT JOIN night_shift_execution_id_registry r USING(execution_id)
                    WHERE r.execution_id IS NULL LIMIT 1
                """)).first()
                invalid_reservation = (await conn.exec_driver_sql("""
                    SELECT n.execution_id FROM night_shift_reservations n
                    LEFT JOIN night_shift_execution_id_registry r
                      ON r.execution_id=n.execution_id AND r.origin='RESERVATION' AND r.request_key=n.request_key
                    WHERE r.execution_id IS NULL LIMIT 1
                """)).first()
                invalid_registry = (await conn.exec_driver_sql("""
                    SELECT r.execution_id FROM night_shift_execution_id_registry r
                    LEFT JOIN night_shift_reservations n
                      ON n.execution_id=r.execution_id AND n.request_key=r.request_key
                    WHERE r.origin='RESERVATION' AND n.execution_id IS NULL LIMIT 1
                """)).first()
                slots = (await conn.exec_driver_sql(
                    "SELECT slot_id FROM night_shift_active_slots"
                )).scalars().all()
                if missing_history or invalid_reservation or invalid_registry or any(slot_id != 1 for slot_id in slots) or len(slots) > 1:
                    raise RuntimeError("RESERVATION_MIGRATION_HISTORY_INCONSISTENT")
                await conn.commit()
                return
            await conn.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS night_shift_execution_id_registry (
                    execution_id TEXT PRIMARY KEY,
                    origin TEXT NOT NULL CHECK (origin IN ('LEGACY','RESERVATION')),
                    request_key TEXT UNIQUE,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    CHECK ((origin='LEGACY' AND request_key IS NULL) OR
                           (origin='RESERVATION' AND request_key IS NOT NULL))
                )
            """)
            await conn.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS night_shift_reservations (
                    execution_id TEXT PRIMARY KEY,
                    request_key TEXT NOT NULL UNIQUE,
                    task_id TEXT NOT NULL,
                    external_work_unit_ref TEXT NOT NULL,
                    external_work_unit_revision TEXT NOT NULL,
                    executor_class TEXT NOT NULL CHECK (executor_class='OPENCOMPANY'),
                    worker_class TEXT NOT NULL CHECK (worker_class='OPENCODE'),
                    pilot_id TEXT,
                    reservation_state TEXT NOT NULL CHECK (reservation_state IN ('RECEIVED','BOUND','STALE')),
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    expires_at TEXT NOT NULL,
                    bound_at TEXT,
                    stale_at TEXT,
                    grant_id TEXT UNIQUE,
                    FOREIGN KEY (pilot_id) REFERENCES night_shift_pilot_bindings(pilot_id),
                    CHECK ((reservation_state='RECEIVED' AND grant_id IS NULL AND bound_at IS NULL AND stale_at IS NULL) OR
                           (reservation_state='BOUND' AND grant_id IS NOT NULL AND bound_at IS NOT NULL AND stale_at IS NULL) OR
                           (reservation_state='STALE' AND grant_id IS NULL AND bound_at IS NULL AND stale_at IS NOT NULL))
                )
            """)
            await conn.exec_driver_sql("CREATE INDEX IF NOT EXISTS ix_night_shift_reservations_task_id ON night_shift_reservations(task_id)")
            await conn.exec_driver_sql("CREATE UNIQUE INDEX IF NOT EXISTS ux_night_shift_reservations_pilot_id ON night_shift_reservations(pilot_id) WHERE pilot_id IS NOT NULL")
            await conn.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS night_shift_pilot_bindings (
                    pilot_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL UNIQUE,
                    external_work_unit_ref TEXT NOT NULL,
                    external_work_unit_revision TEXT NOT NULL,
                    max_executions INTEGER NOT NULL CHECK (max_executions=1),
                    claimed_execution_id TEXT UNIQUE,
                    claimed_request_key TEXT UNIQUE,
                    claim_source TEXT,
                    claimed_at TEXT,
                    blocked INTEGER NOT NULL DEFAULT 0 CHECK (blocked IN (0,1)),
                    CHECK ((claimed_execution_id IS NULL AND claimed_request_key IS NULL AND claim_source IS NULL AND claimed_at IS NULL) OR
                           (claimed_execution_id IS NOT NULL AND claimed_request_key IS NOT NULL AND claim_source IS NOT NULL AND claimed_at IS NOT NULL))
                )
            """)
            await conn.exec_driver_sql(
                "INSERT OR IGNORE INTO night_shift_pilot_bindings "
                "(pilot_id,task_id,external_work_unit_ref,external_work_unit_revision,max_executions) "
                "VALUES (?,?,?,?,1)",
                (PILOT_ID, PILOT_TASK_ID, PILOT_WORK_UNIT_REF, PILOT_REVISION),
            )
            binding = (await conn.exec_driver_sql(
                "SELECT task_id,external_work_unit_ref,external_work_unit_revision,max_executions "
                "FROM night_shift_pilot_bindings WHERE pilot_id=?", (PILOT_ID,)
            )).one()
            if binding != (PILOT_TASK_ID, PILOT_WORK_UNIT_REF, PILOT_REVISION, 1):
                raise RuntimeError("PILOT_BINDING_HISTORY_INCONSISTENT")
            pilot_binding_count = (await conn.exec_driver_sql(
                "SELECT count(*) FROM night_shift_pilot_bindings"
            )).scalar_one()
            if pilot_binding_count != 1:
                raise RuntimeError("PILOT_BINDING_HISTORY_INCONSISTENT")

            history = (await conn.exec_driver_sql("""
                SELECT execution_id FROM night_shift_executions
                UNION SELECT execution_id FROM night_shift_execution_receipts
            """)).scalars().all()
            for execution_id in history:
                if not isinstance(execution_id, str) or not execution_id:
                    raise RuntimeError("EXECUTION_ID_HISTORY_INVALID")
                found = (await conn.exec_driver_sql(
                    "SELECT origin,request_key FROM night_shift_execution_id_registry WHERE execution_id=?",
                    (execution_id,),
                )).first()
                if found is None:
                    await conn.exec_driver_sql(
                        "INSERT INTO night_shift_execution_id_registry(execution_id,origin,request_key) VALUES (?, 'LEGACY', NULL)",
                        (execution_id,),
                    )
                elif found[0] not in {"LEGACY", "RESERVATION"} or (found[0] == "LEGACY" and found[1] is not None) or (found[0] == "RESERVATION" and not found[1]):
                    raise RuntimeError("EXECUTION_ID_REGISTRY_HISTORY_INCONSISTENT")
            slots = (await conn.exec_driver_sql(
                "SELECT slot_id FROM night_shift_active_slots"
            )).scalars().all()
            if any(slot_id != 1 for slot_id in slots) or len(slots) > 1:
                raise RuntimeError("ACTIVE_SLOT_HISTORY_INCONSISTENT")

            pilot_rows = (await conn.exec_driver_sql(
                "SELECT execution_id,external_work_unit_ref,external_work_unit_revision "
                "FROM night_shift_executions WHERE task_id=? ORDER BY execution_id",
                (PILOT_TASK_ID,),
            )).all()
            if len(pilot_rows) > 1 or any(
                row[1:] != (PILOT_WORK_UNIT_REF, PILOT_REVISION) for row in pilot_rows
            ):
                await conn.exec_driver_sql(
                    "UPDATE night_shift_pilot_bindings SET blocked=1 WHERE pilot_id=?", (PILOT_ID,)
                )
            elif pilot_rows:
                prior_id = pilot_rows[0][0]
                current_claim = (await conn.exec_driver_sql(
                    "SELECT claimed_execution_id FROM night_shift_pilot_bindings WHERE pilot_id=?", (PILOT_ID,)
                )).scalar_one()
                if current_claim is None:
                    await conn.exec_driver_sql(
                        "UPDATE night_shift_pilot_bindings SET claimed_execution_id=?, claimed_request_key=?, "
                        "claim_source='LEGACY', claimed_at=CURRENT_TIMESTAMP WHERE pilot_id=? AND claimed_execution_id IS NULL",
                        (prior_id, "legacy:" + prior_id, PILOT_ID),
                    )
                elif current_claim != prior_id:
                    await conn.exec_driver_sql(
                        "UPDATE night_shift_pilot_bindings SET blocked=1 WHERE pilot_id=?", (PILOT_ID,)
                    )

            ddl = [
                "CREATE TRIGGER IF NOT EXISTS ns_registry_no_update BEFORE UPDATE ON night_shift_execution_id_registry BEGIN SELECT RAISE(ABORT,'EXECUTION_ID_REGISTRY_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_registry_no_delete BEFORE DELETE ON night_shift_execution_id_registry BEGIN SELECT RAISE(ABORT,'EXECUTION_ID_REGISTRY_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_pilot_identity_immutable BEFORE UPDATE OF pilot_id,task_id,external_work_unit_ref,external_work_unit_revision,max_executions,blocked ON night_shift_pilot_bindings BEGIN SELECT RAISE(ABORT,'PILOT_BINDING_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_pilot_no_delete BEFORE DELETE ON night_shift_pilot_bindings BEGIN SELECT RAISE(ABORT,'PILOT_BINDING_IMMUTABLE'); END",
                f"CREATE TRIGGER IF NOT EXISTS ns_pilot_insert_guard BEFORE INSERT ON night_shift_pilot_bindings WHEN NEW.pilot_id!='{PILOT_ID}' OR NEW.task_id!='{PILOT_TASK_ID}' OR NEW.external_work_unit_ref!='{PILOT_WORK_UNIT_REF}' OR NEW.external_work_unit_revision!='{PILOT_REVISION}' OR NEW.max_executions!=1 BEGIN SELECT RAISE(ABORT,'PILOT_BINDING_IDENTITY_INVALID'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_pilot_insert_immutable BEFORE INSERT ON night_shift_pilot_bindings WHEN EXISTS (SELECT 1 FROM night_shift_pilot_bindings) BEGIN SELECT RAISE(ABORT,'PILOT_BINDING_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_registry_insert_immutable BEFORE INSERT ON night_shift_execution_id_registry WHEN EXISTS (SELECT 1 FROM night_shift_execution_id_registry r WHERE r.execution_id=NEW.execution_id OR (NEW.request_key IS NOT NULL AND r.request_key=NEW.request_key)) BEGIN SELECT RAISE(ABORT,'EXECUTION_ID_REGISTRY_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_reservation_insert_immutable BEFORE INSERT ON night_shift_reservations WHEN EXISTS (SELECT 1 FROM night_shift_reservations n WHERE n.execution_id=NEW.execution_id OR n.request_key=NEW.request_key OR (NEW.pilot_id IS NOT NULL AND n.pilot_id=NEW.pilot_id) OR (NEW.grant_id IS NOT NULL AND n.grant_id=NEW.grant_id)) BEGIN SELECT RAISE(ABORT,'RESERVATION_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_execution_insert_immutable BEFORE INSERT ON night_shift_executions WHEN EXISTS (SELECT 1 FROM night_shift_executions e WHERE e.execution_id=NEW.execution_id OR e.grant_id=NEW.grant_id) BEGIN SELECT RAISE(ABORT,'EXECUTION_IMMUTABLE'); END",
                "CREATE TRIGGER IF NOT EXISTS ns_receipt_insert_immutable BEFORE INSERT ON night_shift_execution_receipts WHEN EXISTS (SELECT 1 FROM night_shift_execution_receipts r WHERE r.execution_id=NEW.execution_id OR r.grant_id=NEW.grant_id) BEGIN SELECT RAISE(ABORT,'RECEIPT_IMMUTABLE'); END",
                f"""CREATE TRIGGER IF NOT EXISTS ns_pilot_claim_guard BEFORE UPDATE ON night_shift_pilot_bindings
                WHEN OLD.claimed_execution_id IS NOT NULL OR OLD.claimed_request_key IS NOT NULL OR OLD.claim_source IS NOT NULL OR OLD.claimed_at IS NOT NULL
                  OR NEW.claimed_execution_id IS NULL OR NEW.claimed_request_key IS NULL OR NEW.claim_source NOT IN ('LEGACY','RESERVATION') OR NEW.claimed_at IS NULL
                  OR OLD.blocked=1
                BEGIN SELECT RAISE(ABORT,'PILOT_CLAIM_NOT_REUSABLE'); END""",
                """CREATE TRIGGER IF NOT EXISTS ns_reservation_pilot_guard BEFORE INSERT ON night_shift_reservations
                WHEN NOT EXISTS (SELECT 1 FROM night_shift_execution_id_registry r WHERE r.execution_id=NEW.execution_id
                    AND r.origin='RESERVATION' AND r.request_key=NEW.request_key)
                  OR (NEW.pilot_id IS NOT NULL AND NEW.pilot_id!='""" + PILOT_ID + """')
                  OR ((NEW.task_id='""" + PILOT_TASK_ID + """' OR NEW.pilot_id='""" + PILOT_ID + """') AND NOT (
                    NEW.task_id='""" + PILOT_TASK_ID + """' AND NEW.pilot_id='""" + PILOT_ID + """' AND
                    NEW.external_work_unit_ref='""" + PILOT_WORK_UNIT_REF + """' AND NEW.external_work_unit_revision='""" + PILOT_REVISION + """' AND
                    NEW.executor_class='OPENCOMPANY' AND NEW.worker_class='OPENCODE' AND EXISTS (
                      SELECT 1 FROM night_shift_pilot_bindings p WHERE p.pilot_id=NEW.pilot_id AND p.blocked=0
                        AND p.claimed_execution_id=NEW.execution_id AND p.claimed_request_key=NEW.request_key)))
                BEGIN SELECT RAISE(ABORT,'PILOT_RESERVATION_IDENTITY_MISMATCH'); END""",
                """CREATE TRIGGER IF NOT EXISTS ns_reservation_immutable BEFORE UPDATE ON night_shift_reservations
                WHEN NEW.execution_id!=OLD.execution_id OR NEW.request_key!=OLD.request_key OR NEW.task_id!=OLD.task_id OR
                  NEW.external_work_unit_ref!=OLD.external_work_unit_ref OR NEW.external_work_unit_revision!=OLD.external_work_unit_revision OR
                  NEW.executor_class!=OLD.executor_class OR NEW.worker_class!=OLD.worker_class OR NEW.pilot_id IS NOT OLD.pilot_id OR
                  NEW.request_key!=OLD.request_key OR NEW.created_at!=OLD.created_at OR NEW.expires_at!=OLD.expires_at OR
                  NOT ((OLD.reservation_state='RECEIVED' AND NEW.reservation_state='BOUND' AND NEW.grant_id IS NOT NULL
                        AND NEW.bound_at IS NOT NULL AND NEW.stale_at IS NULL
                        AND OLD.expires_at > strftime('%Y-%m-%dT%H:%M:%fZ','now')
                        AND EXISTS (SELECT 1 FROM night_shift_active_slots s WHERE s.slot_id=1 AND s.execution_id=OLD.execution_id))
                    OR (OLD.reservation_state='RECEIVED' AND NEW.reservation_state='STALE' AND NEW.grant_id IS NULL
                        AND NEW.bound_at IS NULL AND NEW.stale_at IS NOT NULL
                        AND OLD.expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now')
                        AND EXISTS (SELECT 1 FROM night_shift_active_slots s WHERE s.slot_id=1 AND s.execution_id=OLD.execution_id)))
                BEGIN SELECT RAISE(ABORT,'RESERVATION_IDENTITY_IMMUTABLE'); END""",
                "CREATE TRIGGER IF NOT EXISTS ns_reservation_no_delete BEFORE DELETE ON night_shift_reservations BEGIN SELECT RAISE(ABORT,'RESERVATION_IMMUTABLE'); END",
                """CREATE TRIGGER IF NOT EXISTS ns_execution_registry_guard BEFORE INSERT ON night_shift_executions
                WHEN NOT EXISTS (SELECT 1 FROM night_shift_execution_id_registry r WHERE r.execution_id=NEW.execution_id AND (
                    (r.origin='LEGACY' AND r.request_key IS NULL) OR
                    (r.origin='RESERVATION' AND EXISTS (SELECT 1 FROM night_shift_reservations n
                      WHERE n.execution_id=r.execution_id AND n.request_key=r.request_key
                        AND n.reservation_state='BOUND' AND n.grant_id=NEW.grant_id
                        AND n.task_id=NEW.task_id AND n.external_work_unit_ref=NEW.external_work_unit_ref
                        AND n.external_work_unit_revision=NEW.external_work_unit_revision
                        AND n.executor_class='OPENCOMPANY' AND n.worker_class='OPENCODE'
                        AND NEW.grant_state='ISSUED' AND NEW.adapter_state='RECEIVED'
                        AND NEW.consumption_attempted=0 AND NEW.worker_claimed=0))))
                  OR NOT EXISTS (SELECT 1 FROM night_shift_active_slots s WHERE s.slot_id=1 AND s.execution_id=NEW.execution_id)
                  OR (NEW.task_id='""" + PILOT_TASK_ID + """' AND NOT EXISTS (
                    SELECT 1 FROM night_shift_reservations n JOIN night_shift_pilot_bindings p ON p.pilot_id=n.pilot_id
                    WHERE n.execution_id=NEW.execution_id AND n.task_id=NEW.task_id AND n.reservation_state='BOUND'
                      AND n.grant_id=NEW.grant_id AND n.external_work_unit_ref=NEW.external_work_unit_ref
                      AND n.external_work_unit_revision=NEW.external_work_unit_revision AND p.blocked=0
                      AND p.claimed_execution_id=n.execution_id AND p.claimed_request_key=n.request_key
                      AND NEW.grant_state='ISSUED' AND NEW.adapter_state='RECEIVED'
                      AND NEW.consumption_attempted=0 AND NEW.worker_claimed=0))
                BEGIN SELECT RAISE(ABORT,'EXECUTION_ID_REGISTRY_OR_SLOT_REQUIRED'); END""",
                """CREATE TRIGGER IF NOT EXISTS ns_receipt_registry_guard BEFORE INSERT ON night_shift_execution_receipts
                WHEN NOT EXISTS (SELECT 1 FROM night_shift_execution_id_registry r WHERE r.execution_id=NEW.execution_id)
                BEGIN SELECT RAISE(ABORT,'EXECUTION_ID_REGISTRY_REQUIRED'); END""",
            ]
            for statement in ddl:
                await conn.exec_driver_sql(statement)
            await conn.exec_driver_sql(
                "CREATE TABLE night_shift_reservation_schema(version INTEGER NOT NULL CHECK(version=1))"
            )
            await conn.exec_driver_sql("INSERT INTO night_shift_reservation_schema(version) VALUES (1)")
            if await reservation_schema_fingerprint(conn) != EXPECTED_SCHEMA_FINGERPRINT:
                raise RuntimeError("RESERVATION_MIGRATION_GUARD_DRIFT")
            await conn.commit()
        except Exception:
            await conn.rollback()
            raise
