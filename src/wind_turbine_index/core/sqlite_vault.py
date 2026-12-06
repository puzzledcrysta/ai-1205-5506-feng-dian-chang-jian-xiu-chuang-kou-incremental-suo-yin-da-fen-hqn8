"""SQLite WAL vault, atomic epoch manifest persistence, and wind ruleset loader."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Callable, TypeVar

T = TypeVar("T")


class WindVaultException(RuntimeError):
    """Domain exception for offshore wind turbine index operations."""

    def __init__(self, err_code: str, detail: str) -> None:
        super().__init__(f"[{err_code}] {detail}")
        self.err_code = err_code
        self.detail = detail


class EpochCasMismatch(WindVaultException):
    """Raised when optimistic epoch version check fails during snapshot promotion."""


class MarineWindowConflict(WindVaultException):
    """Raised when two active snapshot epochs have overlapping validity windows."""


class ForecastLeakageAlert(WindVaultException):
    """Raised when future wind forecast data violates bulletin observation cutoff."""


@dataclasses.dataclass(frozen=True)
class WindRulesetConfig:
    ruleset_name: str
    mw_rating_tiers: tuple[float, ...]
    max_safe_wave_m: float
    max_safe_wind_ms: float
    softmax_beta: float
    eviction_ratio_trigger: float
    utility_coefficients: dict[str, float]
    dispatch_admission: dict[str, Any] = dataclasses.field(default_factory=dict)


def load_wind_ruleset(rules_path: str | Path | None = None) -> WindRulesetConfig:
    resolved = rules_path or os.environ.get("WIND_SCHEDULE_RULES")
    if resolved is None:
        resolved = Path(__file__).resolve().parents[3] / "configs" / "wind_schedule_rules.json"
    doc = json.loads(Path(resolved).read_text(encoding="utf-8"))
    return WindRulesetConfig(
        ruleset_name=str(doc["ruleset_name"]),
        mw_rating_tiers=tuple(float(v) for v in doc["mw_rating_tiers"]),
        max_safe_wave_m=float(doc["max_safe_wave_m"]),
        max_safe_wind_ms=float(doc["max_safe_wind_ms"]),
        softmax_beta=float(doc["softmax_beta"]),
        eviction_ratio_trigger=float(doc["eviction_ratio_trigger"]),
        utility_coefficients={str(k): float(v) for k, v in doc["utility_coefficients"].items()},
        dispatch_admission={str(k): v for k, v in (doc.get("dispatch_admission") or {}).items()},
    )


def hash_canonical_object(obj: Any) -> str:
    encoded = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def write_epoch_manifest_atomic(file_path: str | Path, payload: dict[str, Any]) -> str:
    target = Path(file_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, staging = tempfile.mkstemp(prefix=".epoch_", suffix=".json.part", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staging, target)
    except Exception:
        if os.path.exists(staging):
            os.unlink(staging)
        raise
    return str(target)


class WindSqliteVault:
    """WAL-enabled SQLite vault storing offshore slot feeds, epochs, revocations, and parity logs."""

    def __init__(self, vault_path: str | Path) -> None:
        self.vault_path = Path(vault_path)
        self.vault_path.parent.mkdir(parents=True, exist_ok=True)
        self._bootstrap_tables()

    def open_connection(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.vault_path), isolation_level=None, timeout=12.0)
        db.execute("PRAGMA journal_mode=WAL;")
        db.execute("PRAGMA synchronous=NORMAL;")
        db.execute("PRAGMA busy_timeout=5000;")
        return db

    def run_immediate(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        db = self.open_connection()
        try:
            db.execute("BEGIN IMMEDIATE;")
            outcome = fn(db)
            db.execute("COMMIT;")
            return outcome
        except Exception:
            if db.in_transaction:
                db.execute("ROLLBACK;")
            raise
        finally:
            db.close()

    def run_readonly(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        db = self.open_connection()
        try:
            db.execute("BEGIN;")
            outcome = fn(db)
            db.execute("COMMIT;")
            return outcome
        finally:
            db.close()

    def _bootstrap_tables(self) -> None:
        db = self.open_connection()
        try:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS slot_increments (
                    event_seq INTEGER PRIMARY KEY,
                    turbine_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    forecast_issued_ts INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS gust_evictions (
                    turbine_id TEXT PRIMARY KEY,
                    evicted_seq INTEGER NOT NULL,
                    evict_reason TEXT NOT NULL,
                    epoch_num INTEGER
                );
                CREATE TABLE IF NOT EXISTS snapshot_epochs (
                    epoch_num INTEGER PRIMARY KEY AUTOINCREMENT,
                    epoch_label TEXT NOT NULL UNIQUE,
                    snapshot_hash TEXT NOT NULL,
                    valid_from INTEGER NOT NULL,
                    valid_until INTEGER NOT NULL,
                    lifecycle_state TEXT NOT NULL,
                    prior_epoch_num INTEGER,
                    slot_total INTEGER NOT NULL,
                    committed_ts INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS epoch_router_head (
                    head_key TEXT PRIMARY KEY,
                    epoch_num INTEGER NOT NULL,
                    epoch_label TEXT NOT NULL,
                    snapshot_hash TEXT NOT NULL,
                    lock_version INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS revoke_manifests (
                    manifest_id TEXT PRIMARY KEY,
                    source_epoch INTEGER NOT NULL,
                    target_epoch INTEGER NOT NULL,
                    alert_reason TEXT NOT NULL,
                    revoked_turbines_json TEXT NOT NULL,
                    resulting_hash TEXT NOT NULL,
                    issued_ts INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS parity_records (
                    record_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    epoch_num INTEGER NOT NULL,
                    snapshot_hash TEXT NOT NULL,
                    check_kind TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    checked_ts INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS dispatch_orders (
                    order_id TEXT PRIMARY KEY,
                    req_id TEXT NOT NULL,
                    vessel_id TEXT NOT NULL,
                    turbine_id TEXT,
                    substation_cluster TEXT NOT NULL,
                    snapshot_hash TEXT NOT NULL DEFAULT '',
                    epoch_label TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    outcome_code TEXT NOT NULL,
                    admission_code TEXT NOT NULL DEFAULT '',
                    request_fingerprint TEXT NOT NULL DEFAULT '',
                    utility_score REAL NOT NULL DEFAULT 0.0,
                    dispatch_prob REAL NOT NULL DEFAULT 0.0,
                    rank_position INTEGER NOT NULL DEFAULT 0,
                    dispatch_ts INTEGER NOT NULL,
                    window_start INTEGER NOT NULL DEFAULT 0,
                    window_end INTEGER NOT NULL DEFAULT 0,
                    remaining_s INTEGER NOT NULL DEFAULT 0,
                    full_required_s INTEGER NOT NULL DEFAULT 0,
                    hard_floor_s INTEGER NOT NULL DEFAULT 0,
                    plan_json TEXT NOT NULL DEFAULT '{}',
                    verdict_json TEXT NOT NULL DEFAULT '{}',
                    ranking_json TEXT NOT NULL DEFAULT '[]',
                    attempts_json TEXT NOT NULL DEFAULT '[]',
                    basis_json TEXT NOT NULL DEFAULT '[]',
                    risk_flags_json TEXT NOT NULL DEFAULT '[]',
                    alert_id TEXT,
                    manifest_id TEXT,
                    revoke_reason TEXT,
                    linked_ts INTEGER,
                    created_ts INTEGER NOT NULL,
                    updated_ts INTEGER NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS ux_dispatch_order_active_turbine
                    ON dispatch_orders(turbine_id)
                    WHERE status IN ('RESERVED', 'DISPATCHED', 'IN_TRANSIT')
                      AND turbine_id IS NOT NULL;
                CREATE INDEX IF NOT EXISTS ix_dispatch_order_status
                    ON dispatch_orders(status, turbine_id);
                CREATE TABLE IF NOT EXISTS gale_dispatch_linkages (
                    linkage_id TEXT PRIMARY KEY,
                    alert_id TEXT NOT NULL,
                    manifest_id TEXT NOT NULL,
                    revoked_turbines_json TEXT NOT NULL,
                    affected_order_ids_json TEXT NOT NULL,
                    in_transit_order_ids_json TEXT NOT NULL,
                    marked_count INTEGER NOT NULL,
                    issued_ts INTEGER NOT NULL,
                    detail_json TEXT NOT NULL DEFAULT '{}'
                );
                """
            )
        finally:
            db.close()

    def save_slot_rows(self, tuples: list[tuple[int, str, str, int, str]]) -> int:
        def _insert(db: sqlite3.Connection) -> int:
            db.executemany(
                "INSERT OR REPLACE INTO slot_increments "
                "(event_seq, turbine_id, action, forecast_issued_ts, payload_json) VALUES (?, ?, ?, ?, ?)",
                tuples,
            )
            return len(tuples)

        return self.run_immediate(_insert)

    def load_slot_rows(self) -> list[tuple[int, str, str, int, str]]:
        return self.run_readonly(
            lambda db: db.execute(
                "SELECT event_seq, turbine_id, action, forecast_issued_ts, payload_json "
                "FROM slot_increments ORDER BY event_seq ASC"
            ).fetchall()
        )

    def save_evictions(self, entries: list[tuple[str, int, str, int | None]]) -> None:
        self.run_immediate(
            lambda db: db.executemany(
                "INSERT OR REPLACE INTO gust_evictions "
                "(turbine_id, evicted_seq, evict_reason, epoch_num) VALUES (?, ?, ?, ?)",
                entries,
            )
        )

    def load_evictions(self) -> list[tuple[str, int, str, int | None]]:
        return self.run_readonly(
            lambda db: db.execute(
                "SELECT turbine_id, evicted_seq, evict_reason, epoch_num "
                "FROM gust_evictions ORDER BY evicted_seq ASC"
            ).fetchall()
        )

    def fetch_head_pointer(self, head_key: str = "active_marine") -> dict[str, Any] | None:
        def _query(db: sqlite3.Connection) -> dict[str, Any] | None:
            row = db.execute(
                "SELECT head_key, epoch_num, epoch_label, snapshot_hash, lock_version "
                "FROM epoch_router_head WHERE head_key = ?",
                (head_key,),
            ).fetchone()
            if row is None:
                return None
            return {
                "head_key": row[0],
                "epoch_num": int(row[1]),
                "epoch_label": str(row[2]),
                "snapshot_hash": str(row[3]),
                "lock_version": int(row[4]),
            }

        return self.run_readonly(_query)

    def list_epoch_rows(self) -> list[dict[str, Any]]:
        def _query(db: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = db.execute(
                "SELECT epoch_num, epoch_label, snapshot_hash, valid_from, valid_until, "
                "lifecycle_state, prior_epoch_num, slot_total, committed_ts "
                "FROM snapshot_epochs ORDER BY epoch_num ASC"
            ).fetchall()
            return [
                {
                    "epoch_num": int(r[0]),
                    "epoch_label": str(r[1]),
                    "snapshot_hash": str(r[2]),
                    "valid_from": int(r[3]),
                    "valid_until": int(r[4]),
                    "lifecycle_state": str(r[5]),
                    "prior_epoch_num": r[6],
                    "slot_total": int(r[7]),
                    "committed_ts": int(r[8]),
                }
                for r in rows
            ]

        return self.run_readonly(_query)

    def save_revoke_manifest(
        self,
        manifest_id: str,
        source_epoch: int,
        target_epoch: int,
        alert_reason: str,
        revoked_turbines: list[str],
        resulting_hash: str,
        issued_ts: int,
    ) -> None:
        self.run_immediate(
            lambda db: db.execute(
                "INSERT INTO revoke_manifests "
                "(manifest_id, source_epoch, target_epoch, alert_reason, revoked_turbines_json, resulting_hash, issued_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    manifest_id,
                    source_epoch,
                    target_epoch,
                    alert_reason,
                    json.dumps(revoked_turbines, ensure_ascii=False),
                    resulting_hash,
                    issued_ts,
                ),
            )
        )

    def load_revoke_manifests(self) -> list[dict[str, Any]]:
        def _query(db: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = db.execute(
                "SELECT manifest_id, source_epoch, target_epoch, alert_reason, "
                "revoked_turbines_json, resulting_hash, issued_ts "
                "FROM revoke_manifests ORDER BY issued_ts ASC"
            ).fetchall()
            return [
                {
                    "manifest_id": r[0],
                    "source_epoch": int(r[1]),
                    "target_epoch": int(r[2]),
                    "alert_reason": r[3],
                    "revoked_turbines": json.loads(r[4]),
                    "resulting_hash": r[5],
                    "issued_ts": int(r[6]),
                }
                for r in rows
            ]

        return self.run_readonly(_query)

    def write_parity_record(
        self,
        epoch_num: int,
        snapshot_hash: str,
        check_kind: str,
        summary: dict[str, Any],
        checked_ts: int,
    ) -> int:
        def _insert(db: sqlite3.Connection) -> int:
            cur = db.execute(
                "INSERT INTO parity_records (epoch_num, snapshot_hash, check_kind, summary_json, checked_ts) "
                "VALUES (?, ?, ?, ?, ?)",
                (epoch_num, snapshot_hash, check_kind, json.dumps(summary, sort_keys=True, ensure_ascii=False), checked_ts),
            )
            return int(cur.lastrowid)

        return self.run_immediate(_insert)

    def load_parity_records(self) -> list[dict[str, Any]]:
        def _query(db: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = db.execute(
                "SELECT record_id, epoch_num, snapshot_hash, check_kind, summary_json, checked_ts "
                "FROM parity_records ORDER BY record_id ASC"
            ).fetchall()
            return [
                {
                    "record_id": int(r[0]),
                    "epoch_num": int(r[1]),
                    "snapshot_hash": r[2],
                    "check_kind": r[3],
                    "summary": json.loads(r[4]),
                    "checked_ts": int(r[5]),
                }
                for r in rows
            ]

        return self.run_readonly(_query)

    # ------------------------------------------------------------------
    # Dispatch order ledger (concurrent turbine claims + gale linkage)
    # ------------------------------------------------------------------

    DISPATCH_ORDER_COLUMNS = (
        "order_id", "req_id", "vessel_id", "turbine_id", "substation_cluster",
        "snapshot_hash", "epoch_label", "status", "outcome_code", "admission_code",
        "request_fingerprint", "utility_score", "dispatch_prob", "rank_position",
        "dispatch_ts", "window_start", "window_end", "remaining_s",
        "full_required_s", "hard_floor_s", "plan_json", "verdict_json",
        "ranking_json", "attempts_json", "basis_json", "risk_flags_json",
        "alert_id", "manifest_id", "revoke_reason", "linked_ts",
        "created_ts", "updated_ts",
    )

    def _row_to_dispatch_order(self, row: sqlite3.Row | tuple[Any, ...] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        values = tuple(row)
        return {col: values[i] for i, col in enumerate(self.DISPATCH_ORDER_COLUMNS)}

    def get_dispatch_order(self, order_id: str) -> dict[str, Any] | None:
        def _query(db: sqlite3.Connection) -> dict[str, Any] | None:
            row = db.execute(
                "SELECT " + ", ".join(self.DISPATCH_ORDER_COLUMNS) +
                " FROM dispatch_orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            return self._row_to_dispatch_order(row)

        return self.run_readonly(_query)

    def list_dispatch_orders(
        self,
        status: str | None = None,
        turbine_id: str | None = None,
    ) -> list[dict[str, Any]]:
        def _query(db: sqlite3.Connection) -> list[dict[str, Any]]:
            sql = "SELECT " + ", ".join(self.DISPATCH_ORDER_COLUMNS) + " FROM dispatch_orders"
            clauses: list[str] = []
            params: list[Any] = []
            if status:
                clauses.append("status = ?")
                params.append(status)
            if turbine_id:
                clauses.append("turbine_id = ?")
                params.append(turbine_id)
            if clauses:
                sql += " WHERE " + " AND ".join(clauses)
            sql += " ORDER BY created_ts ASC, order_id ASC"
            rows = db.execute(sql, params).fetchall()
            return [self._row_to_dispatch_order(r) for r in rows]  # type: ignore[list-item]

        return self.run_readonly(_query)

    def insert_dispatch_order_checked(
        self,
        row: dict[str, Any],
        active_statuses: tuple[str, ...],
    ) -> tuple[str, dict[str, Any]]:
        """Atomically create an order with idempotent order_id and turbine claim guard.

        Returns ``(action, stored_row)`` where action is one of ``created``,
        ``replay`` (same order_id already exists), or ``collision`` (another
        active order already holds the turbine). The partial unique index is the
        cross-connection/cross-process hard backstop for the claim.
        """
        columns = self.DISPATCH_ORDER_COLUMNS
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = (
            "INSERT INTO dispatch_orders (" + ", ".join(columns) +
            ") VALUES (" + placeholders + ")"
        )

        def _tx(db: sqlite3.Connection) -> tuple[str, dict[str, Any]]:
            existing = db.execute(
                "SELECT " + ", ".join(columns) + " FROM dispatch_orders WHERE order_id = ?",
                (row["order_id"],),
            ).fetchone()
            if existing is not None:
                return "replay", self._row_to_dispatch_order(existing)  # type: ignore[return-value]

            clash = db.execute(
                "SELECT " + ", ".join(columns) +
                " FROM dispatch_orders WHERE turbine_id = ? AND status IN (" +
                ", ".join("?" for _ in active_statuses) + ") LIMIT 1",
                (row["turbine_id"], *active_statuses),
            ).fetchone()
            if clash is not None:
                stored = self._row_to_dispatch_order(clash)
                assert stored is not None
                stored["clash_order_id"] = stored["order_id"]
                return "collision", stored

            values = [row.get(col) for col in columns]
            try:
                db.execute(insert_sql, values)
            except sqlite3.IntegrityError:
                # Concurrent writer won the race on the order_id PK or the
                # partial unique turbine index; re-classify against committed state.
                raced_order = db.execute(
                    "SELECT " + ", ".join(columns) + " FROM dispatch_orders WHERE order_id = ?",
                    (row["order_id"],),
                ).fetchone()
                if raced_order is not None:
                    return "replay", self._row_to_dispatch_order(raced_order)  # type: ignore[return-value]
                raced_clash = db.execute(
                    "SELECT " + ", ".join(columns) +
                    " FROM dispatch_orders WHERE turbine_id = ? AND status IN (" +
                    ", ".join("?" for _ in active_statuses) + ") LIMIT 1",
                    (row["turbine_id"], *active_statuses),
                ).fetchone()
                stored = self._row_to_dispatch_order(raced_clash)
                if stored is not None:
                    stored["clash_order_id"] = stored["order_id"]
                    return "collision", stored
                raise

            created = db.execute(
                "SELECT " + ", ".join(columns) + " FROM dispatch_orders WHERE order_id = ?",
                (row["order_id"],),
            ).fetchone()
            return "created", self._row_to_dispatch_order(created)  # type: ignore[return-value]

        return self.run_immediate(_tx)

    def insert_dispatch_order_if_absent(self, row: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """Insert a terminal/audit order row; same order_id retries replay the stored row."""
        columns = self.DISPATCH_ORDER_COLUMNS
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = (
            "INSERT OR IGNORE INTO dispatch_orders (" + ", ".join(columns) +
            ") VALUES (" + placeholders + ")"
        )

        def _tx(db: sqlite3.Connection) -> tuple[str, dict[str, Any]]:
            cur = db.execute(insert_sql, [row.get(col) for col in columns])
            stored_row = db.execute(
                "SELECT " + ", ".join(columns) + " FROM dispatch_orders WHERE order_id = ?",
                (row["order_id"],),
            ).fetchone()
            stored = self._row_to_dispatch_order(stored_row)
            assert stored is not None
            return ("created" if cur.rowcount > 0 else "exists"), stored

        return self.run_immediate(_tx)

    def update_dispatch_order_status(
        self,
        order_id: str,
        status: str,
        updated_ts: int,
    ) -> dict[str, Any] | None:
        def _tx(db: sqlite3.Connection) -> dict[str, Any] | None:
            db.execute(
                "UPDATE dispatch_orders SET status = ?, updated_ts = ? WHERE order_id = ?",
                (status, updated_ts, order_id),
            )
            row = db.execute(
                "SELECT " + ", ".join(self.DISPATCH_ORDER_COLUMNS) +
                " FROM dispatch_orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            return self._row_to_dispatch_order(row)

        return self.run_immediate(_tx)

    def link_gale_affected_orders(
        self,
        *,
        linkage_id: str,
        alert_id: str,
        manifest_id: str,
        revoked_turbines: tuple[str, ...] | list[str],
        reason: str,
        issued_ts: int,
        active_statuses: tuple[str, ...],
    ) -> dict[str, Any]:
        """Mark every active dispatch order on revoked turbines as GALE_REVOKED and log linkage."""
        revoked = tuple(sorted(set(revoked_turbines)))

        def _tx(db: sqlite3.Connection) -> dict[str, Any]:
            affected_rows: list[dict[str, Any]] = []
            in_transit_ids: list[str] = []
            if revoked:
                placeholders = ", ".join("?" for _ in revoked)
                status_placeholders = ", ".join("?" for _ in active_statuses)
                rows = db.execute(
                    "SELECT " + ", ".join(self.DISPATCH_ORDER_COLUMNS) +
                    " FROM dispatch_orders WHERE status IN (" + status_placeholders +
                    ") AND turbine_id IN (" + placeholders + ") ORDER BY created_ts ASC, order_id ASC",
                    (*active_statuses, *revoked),
                ).fetchall()
                for raw in rows:
                    order = self._row_to_dispatch_order(raw)
                    assert order is not None
                    affected_rows.append(order)
                    if order["status"] == "IN_TRANSIT":
                        in_transit_ids.append(str(order["order_id"]))
                    db.execute(
                        "UPDATE dispatch_orders SET status = 'GALE_REVOKED', alert_id = ?, "
                        "manifest_id = ?, revoke_reason = ?, linked_ts = ?, updated_ts = ? "
                        "WHERE order_id = ?",
                        (alert_id, manifest_id, reason, issued_ts, issued_ts, order["order_id"]),
                    )

            affected_ids = [str(o["order_id"]) for o in affected_rows]
            detail = {
                "affected": [
                    {
                        "order_id": o["order_id"],
                        "vessel_id": o["vessel_id"],
                        "turbine_id": o["turbine_id"],
                        "status_before": o["status"],
                        "req_id": o["req_id"],
                    }
                    for o in affected_rows
                ],
            }
            db.execute(
                "INSERT OR REPLACE INTO gale_dispatch_linkages "
                "(linkage_id, alert_id, manifest_id, revoked_turbines_json, affected_order_ids_json, "
                "in_transit_order_ids_json, marked_count, issued_ts, detail_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    linkage_id,
                    alert_id,
                    manifest_id,
                    json.dumps(list(revoked), ensure_ascii=False),
                    json.dumps(affected_ids, ensure_ascii=False),
                    json.dumps(in_transit_ids, ensure_ascii=False),
                    len(affected_ids),
                    issued_ts,
                    json.dumps(detail, ensure_ascii=False, sort_keys=True),
                ),
            )
            return {
                "linkage_id": linkage_id,
                "alert_id": alert_id,
                "manifest_id": manifest_id,
                "revoked_turbines": list(revoked),
                "affected_order_ids": affected_ids,
                "in_transit_order_ids": in_transit_ids,
                "marked_count": len(affected_ids),
                "issued_ts": issued_ts,
                "detail": detail,
            }

        return self.run_immediate(_tx)

    def list_gale_linkages(self) -> list[dict[str, Any]]:
        def _query(db: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = db.execute(
                "SELECT linkage_id, alert_id, manifest_id, revoked_turbines_json, "
                "affected_order_ids_json, in_transit_order_ids_json, marked_count, issued_ts, detail_json "
                "FROM gale_dispatch_linkages ORDER BY issued_ts ASC, linkage_id ASC"
            ).fetchall()
            return [
                {
                    "linkage_id": r[0],
                    "alert_id": r[1],
                    "manifest_id": r[2],
                    "revoked_turbines": json.loads(r[3]),
                    "affected_order_ids": json.loads(r[4]),
                    "in_transit_order_ids": json.loads(r[5]),
                    "marked_count": int(r[6]),
                    "issued_ts": int(r[7]),
                    "detail": json.loads(r[8] or "{}"),
                }
                for r in rows
            ]

        return self.run_readonly(_query)
