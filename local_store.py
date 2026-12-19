from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import threading
import time
from collections import defaultdict, deque
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from rapidfuzz import fuzz, process

try:
    import turso_db  # pure-Python Turso HTTP adapter (used only when env vars are set)
except Exception:  # pragma: no cover
    turso_db = None


def _use_turso() -> bool:
    return bool((os.getenv("TURSO_DATABASE_URL") or "").strip() and (os.getenv("TURSO_AUTH_TOKEN") or "").strip())

CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
RX_CODE_RE = re.compile(r"^NX-[0-9A-HJKMNP-TV-Z]{6}$")
DOSAGE_PREFIX_RE = re.compile(
    r"^(tab(?:let)?|cap(?:sule)?|caplet|syr(?:up)?|syp\.?|susp(?:ension)?|inj(?:ection)?|drop(?:s)?|oint(?:ment)?|gel|sachet|inh(?:aler)?|powder|cream|lotion|solution)\.?\s+",
    re.IGNORECASE,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _json_loads(value: str | None, default: Any) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except Exception:
        return default


def normalize_name(name: str) -> str:
    return re.sub(r"\s+", " ", (name or "").strip().lower())


def normalize_name_for_match(name: str) -> str:
    """Normalize for matching/ranking; keeps meaning of hyphens/spaces consistent."""
    s = normalize_name(name)
    s = s.replace("_", " ")
    s = re.sub(r"\s*[-/]+\s*", " ", s)
    s = re.sub(r"[^a-z0-9+.% ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def normalize_rx_code(raw: str) -> str:
    if raw is None:
        raise ValueError("RX code is required")
    cleaned = re.sub(r"[\s\-]+", "", str(raw).strip().upper())
    if cleaned.startswith("NX"):
        cleaned = cleaned[2:]
    # Map ambiguous chars
    mapped = []
    for ch in cleaned:
        if ch in ("I", "L"):
            mapped.append("1")
        elif ch == "O":
            mapped.append("0")
        else:
            mapped.append(ch)
    code = "".join(mapped)
    if len(code) != 6 or any(ch not in CROCKFORD_ALPHABET for ch in code):
        raise ValueError("Invalid RX code format")
    canonical = f"NX-{code}"
    if not RX_CODE_RE.match(canonical):
        raise ValueError("Invalid RX code format")
    return canonical


def generate_rx_code() -> str:
    return "NX-" + "".join(secrets.choice(CROCKFORD_ALPHABET) for _ in range(6))


def sanitize_fts_query(query: str) -> str:
    # Remove characters that have meaning in FTS5 query syntax.
    # Keep letters/numbers/spaces/+/. and basic unicode word chars.
    q = (query or "").strip()
    q = DOSAGE_PREFIX_RE.sub("", q)
    # Replace FTS operators/punctuation with spaces
    q = re.sub(r'["\'\*\:\-\(\)\[\]\{\}\^~&|!;,/\\]+', " ", q)
    q = re.sub(r"\s+", " ", q).strip()
    return q


class RateLimiter:
    """Thread-safe sliding window rate limiter."""

    def __init__(self, max_events: int, window_seconds: int) -> None:
        self.max_events = max_events
        self.window_seconds = window_seconds
        self._events: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def check_and_record(self, key: str) -> tuple[bool, int]:
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            dq = self._events[key]
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= self.max_events:
                # do not record failed attempt beyond limit? record to keep blocked
                retry_after = max(1, int(self.window_seconds - (now - dq[0]) + 0.999))
                return False, retry_after
            dq.append(now)
            return True, 0

    def reset(self, key: str | None = None) -> None:
        with self._lock:
            if key is None:
                self._events.clear()
            else:
                self._events.pop(key, None)


class LocalStore:
    def __init__(self, db_path: str | Path, *, use_turso: bool | None = None) -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self.use_turso = _use_turso() if use_turso is None else bool(use_turso)

        if self.use_turso:
            if turso_db is None:
                raise RuntimeError("turso_db module is required when TURSO_DATABASE_URL/TURSO_AUTH_TOKEN are set")
            # Cloud/Turso mode: NO local DB file, NO heavy init/migrations on cold start.
            self.conn = turso_db.connect(os.getenv("TURSO_DATABASE_URL"), os.getenv("TURSO_AUTH_TOKEN"))
            self.fts5_enabled = False
            self._special_cache = None
            # Lightweight: do not run schema migrations/index rebuilds/count scans on cold start.
            # The Turso DB should be pre-migrated. Cache loads lazily on first search/curated request.
            self._special_cache = None
            self.lookup_rate_limiter = RateLimiter(max_events=20, window_seconds=60)
            return

        # Local/offline SQLite mode (unchanged behavior)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        # Use one connection per thread via sqlite3 + check_same_thread False guarded by lock.
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self._configure()
        self.fts5_enabled = self._detect_fts5()
        self._special_cache = None
        self._init_schema()
        # Preload small curated/custom cache for fast search.
        try:
            self._load_special_cache()
        except Exception:
            self._special_cache = []
        self.lookup_rate_limiter = RateLimiter(max_events=20, window_seconds=60)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _configure(self) -> None:
        if self.use_turso:
            return
        cur = self.conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA synchronous=NORMAL")
        cur.execute("PRAGMA busy_timeout=5000")
        cur.execute("PRAGMA temp_store=MEMORY")
        cur.execute("PRAGMA foreign_keys=ON")
        cur.close()

    def _detect_fts5(self) -> bool:
        cur = self.conn.cursor()
        try:
            rows = cur.execute("PRAGMA compile_options").fetchall()
            opts = {str(r[0]).upper() for r in rows}
            if "ENABLE_FTS5" in opts:
                # Also verify it actually works.
                cur.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.__fts5_probe USING fts5(x)")
                cur.execute("DROP TABLE IF EXISTS temp.__fts5_probe")
                return True
            # Some builds don't list it but still have it; probe anyway.
            try:
                cur.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.__fts5_probe USING fts5(x)")
                cur.execute("DROP TABLE IF EXISTS temp.__fts5_probe")
                return True
            except Exception:
                return False
        except Exception:
            return False
        finally:
            cur.close()

    @contextmanager
    def _cursor(self):
        with self._lock:
            cur = self.conn.cursor()
            tx_started = False
            try:
                if self.use_turso:
                    # Explicit transaction for atomicity across HTTP pipeline requests.
                    cur.execute("BEGIN IMMEDIATE")
                    tx_started = True
                yield cur
                if self.use_turso:
                    cur.execute("COMMIT")
                    tx_started = False
                else:
                    self.conn.commit()
            except Exception:
                try:
                    if self.use_turso and tx_started:
                        cur.execute("ROLLBACK")
                    else:
                        self.conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                cur.close()

    def _init_schema(self) -> None:
        with self._cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS medicine_catalog (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    external_id TEXT,
                    name TEXT NOT NULL,
                    name_norm TEXT NOT NULL,
                    generic TEXT,
                    category TEXT,
                    manufacturer TEXT,
                    med_type TEXT,
                    pack_size_label TEXT,
                    default_form TEXT,
                    strengths_json TEXT NOT NULL,
                    composition_raw TEXT,
                    price_inr REAL,
                    is_discontinued INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    UNIQUE(source, external_id)
                )
                """
            )
            cur.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_medicine_catalog_source_name_norm
                ON medicine_catalog(source, name_norm)
                WHERE external_id IS NULL
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_medicine_catalog_name_norm ON medicine_catalog(name_norm)"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_medicine_catalog_discontinued ON medicine_catalog(is_discontinued)"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_medicine_catalog_source ON medicine_catalog(source)"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_catalog_active_name_norm ON medicine_catalog(is_discontinued, name_norm)"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_catalog_source_active ON medicine_catalog(source, is_discontinued, name_norm)"
            )

            if self.fts5_enabled:
                cur.execute(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS medicine_fts USING fts5(
                        name, generic, composition_raw,
                        content='medicine_catalog', content_rowid='id', tokenize='unicode61'
                    )
                    """
                )
                cur.execute(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS medicine_trigram USING fts5(
                        name, generic,
                        content='medicine_catalog', content_rowid='id', tokenize='trigram'
                    )
                    """
                )

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS prescriptions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rx_code TEXT UNIQUE NOT NULL,
                    patient_name TEXT,
                    patient_phone TEXT,
                    patient_address TEXT,
                    age TEXT,
                    gender TEXT,
                    doctor_name TEXT,
                    clinic_name TEXT,
                    rx_date TEXT,
                    diagnosis TEXT,
                    advice TEXT,
                    medicines_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'VERIFIED',
                    confirmed_by_human INTEGER NOT NULL DEFAULT 1,
                    confirmed_at TEXT NOT NULL,
                    dispensed_at TEXT,
                    dispensed_note TEXT,
                    created_at TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_prescriptions_created_at ON prescriptions(created_at DESC)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_prescriptions_status ON prescriptions(status)")

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS templates (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    category TEXT,
                    medicines_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )

            # --- additive migrations (idempotent) ---
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS prescription_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    prescription_id INTEGER NOT NULL,
                    rx_code TEXT NOT NULL,
                    item_index INTEGER NOT NULL DEFAULT 0,
                    medicine_name TEXT NOT NULL DEFAULT '',
                    generic TEXT,
                    dosage_form TEXT,
                    strength TEXT,
                    morning REAL,
                    afternoon REAL,
                    night REAL,
                    frequency_override TEXT,
                    exact_interval TEXT,
                    dose_unit TEXT,
                    food_timing TEXT,
                    duration_days INTEGER,
                    notes TEXT,
                    schedule_compact TEXT,
                    schedule_display TEXT,
                    food_timing_display TEXT,
                    total_qty REAL,
                    prescribed_qty REAL,
                    dispensed_qty REAL NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(prescription_id) REFERENCES prescriptions(id)
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_rx_items_rx ON prescription_items(rx_code)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_rx_items_pid ON prescription_items(prescription_id)")

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS dispense_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rx_code TEXT NOT NULL,
                    pharmacy_id TEXT NOT NULL DEFAULT 'PHARMACY-A',
                    pharmacy_name TEXT NOT NULL DEFAULT '',
                    dispensed_at TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT '',
                    items_json TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_dispense_logs_rx ON dispense_logs(rx_code)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_dispense_logs_pharmacy ON dispense_logs(pharmacy_id, dispensed_at DESC)")

            # prescriptions.clinic_id (additive)
            pres_cols = {r[1] for r in cur.execute("PRAGMA table_info(prescriptions)").fetchall()}
            if "clinic_id" not in pres_cols:
                cur.execute("ALTER TABLE prescriptions ADD COLUMN clinic_id TEXT NOT NULL DEFAULT 'CLINIC-01'")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_rx_clinic_created ON prescriptions(clinic_id, created_at DESC)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_rx_status_created ON prescriptions(status, created_at DESC)")

            # medicine_catalog.usage_count (additive)
            med_cols = {r[1] for r in cur.execute("PRAGMA table_info(medicine_catalog)").fetchall()}
            if "usage_count" not in med_cols:
                cur.execute("ALTER TABLE medicine_catalog ADD COLUMN usage_count INTEGER NOT NULL DEFAULT 0")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_catalog_usage_name ON medicine_catalog(is_discontinued, usage_count DESC, name_norm)")

        self._seed_default_templates_if_empty()
        self._seed_baseline_usage_counts()
        self._backfill_prescription_items()

    # ---------------------- medicine catalog ----------------------
    def _upsert_medicine_row(self, cur: sqlite3.Cursor, row: dict[str, Any]) -> None:
        now = utc_now_iso()
        row = dict(row)
        row.setdefault("source", "indian_csv")
        row.setdefault("external_id", None)
        row.setdefault("generic", None)
        row.setdefault("category", None)
        row.setdefault("manufacturer", None)
        row.setdefault("med_type", None)
        row.setdefault("pack_size_label", None)
        row.setdefault("default_form", None)
        row.setdefault("composition_raw", None)
        row.setdefault("price_inr", None)
        row.setdefault("is_discontinued", 0)
        row["name"] = str(row.get("name") or "").strip()
        row["name_norm"] = normalize_name(row["name"])
        strengths = row.get("strengths_json")
        if isinstance(strengths, list):
            row["strengths_json"] = _json_dumps(strengths)
        elif isinstance(strengths, str):
            # assume already json
            parsed = _json_loads(strengths, None)
            row["strengths_json"] = strengths if isinstance(parsed, list) else _json_dumps([])
        else:
            row["strengths_json"] = _json_dumps([])
        row["updated_at"] = now
        row.setdefault("created_at", now)
        if not row["name"]:
            return

        if row.get("external_id") is not None:
            cur.execute(
                """
                INSERT INTO medicine_catalog (
                    source, external_id, name, name_norm, generic, category, manufacturer, med_type,
                    pack_size_label, default_form, strengths_json, composition_raw, price_inr,
                    is_discontinued, created_at, updated_at
                ) VALUES (
                    :source, :external_id, :name, :name_norm, :generic, :category, :manufacturer, :med_type,
                    :pack_size_label, :default_form, :strengths_json, :composition_raw, :price_inr,
                    :is_discontinued, :created_at, :updated_at
                )
                ON CONFLICT(source, external_id) DO UPDATE SET
                    name=excluded.name,
                    name_norm=excluded.name_norm,
                    generic=excluded.generic,
                    category=excluded.category,
                    manufacturer=excluded.manufacturer,
                    med_type=excluded.med_type,
                    pack_size_label=excluded.pack_size_label,
                    default_form=excluded.default_form,
                    strengths_json=excluded.strengths_json,
                    composition_raw=excluded.composition_raw,
                    price_inr=excluded.price_inr,
                    is_discontinued=excluded.is_discontinued,
                    updated_at=excluded.updated_at
                """,
                row,
            )
        else:
            # For curated/custom rows without external_id, upsert by (source,name_norm).
            # Use portable UPDATE-then-INSERT to work across SQLite and Turso/libSQL.
            cur.execute(
                """
                UPDATE medicine_catalog
                SET name=:name,
                    generic=:generic,
                    category=:category,
                    manufacturer=:manufacturer,
                    med_type=:med_type,
                    pack_size_label=:pack_size_label,
                    default_form=:default_form,
                    strengths_json=:strengths_json,
                    composition_raw=:composition_raw,
                    price_inr=:price_inr,
                    is_discontinued=:is_discontinued,
                    updated_at=:updated_at
                WHERE source=:source AND name_norm=:name_norm AND external_id IS NULL
                """,
                row,
            )
            if (cur.rowcount or 0) <= 0:
                cur.execute(
                    """
                    INSERT INTO medicine_catalog (
                        source, external_id, name, name_norm, generic, category, manufacturer, med_type,
                        pack_size_label, default_form, strengths_json, composition_raw, price_inr,
                        is_discontinued, created_at, updated_at
                    ) VALUES (
                        :source, NULL, :name, :name_norm, :generic, :category, :manufacturer, :med_type,
                        :pack_size_label, :default_form, :strengths_json, :composition_raw, :price_inr,
                        :is_discontinued, :created_at, :updated_at
                    )
                    """,
                    row,
                )

    def bulk_upsert_medicines(self, rows: list[dict[str, Any]], batch_commit: bool = True) -> int:
        if not rows:
            return 0
        with self._cursor() as cur:
            for row in rows:
                self._upsert_medicine_row(cur, row)
        self._invalidate_special_cache()
        return len(rows)

    def rebuild_fts_indexes(self) -> None:
        if not self.fts5_enabled:
            return
        with self._cursor() as cur:
            # Rebuild from content table
            cur.execute("INSERT INTO medicine_fts(medicine_fts) VALUES('rebuild')")
            cur.execute("INSERT INTO medicine_trigram(medicine_trigram) VALUES('rebuild')")
        self._invalidate_special_cache()

    def sync_curated_medicines(self, curated_path: str | Path) -> int:
        path = Path(curated_path)
        if not path.exists():
            return 0
        data = json.loads(path.read_text(encoding="utf-8"))
        rows = []
        for item in data:
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            rows.append(
                {
                    "source": "curated",
                    "external_id": None,
                    "name": name,
                    "generic": item.get("generic"),
                    "category": item.get("category"),
                    "manufacturer": None,
                    "med_type": item.get("default_form"),
                    "pack_size_label": None,
                    "default_form": item.get("default_form"),
                    "strengths_json": item.get("strengths") or [],
                    "composition_raw": item.get("generic"),
                    "price_inr": None,
                    "is_discontinued": 0,
                }
            )
        self.bulk_upsert_medicines(rows)
        # In cloud mode avoid FTS rebuild on runtime path.
        if not self.use_turso:
            self.rebuild_fts_indexes()
        self._invalidate_special_cache()
        return len(rows)

    def add_custom_medicine(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("name") or "").strip()
        if not name:
            raise ValueError("name is required")
        name_norm = normalize_name(name)
        strengths = payload.get("strengths") or payload.get("strengths_json") or []
        if isinstance(strengths, str):
            strengths = [s.strip() for s in strengths.split(",") if s.strip()]
        if not isinstance(strengths, list):
            strengths = []
        row = {
            "source": "custom",
            "external_id": None,
            "name": name,
            "generic": (payload.get("generic") or None),
            "category": (payload.get("category") or None),
            "manufacturer": (payload.get("manufacturer") or None),
            "med_type": payload.get("default_form") or payload.get("med_type"),
            "pack_size_label": payload.get("pack_size_label"),
            "default_form": payload.get("default_form"),
            "strengths_json": strengths,
            "composition_raw": payload.get("composition_raw") or payload.get("generic"),
            "price_inr": payload.get("price_inr"),
            "is_discontinued": 0,
        }
        with self._cursor() as cur:
            existing = cur.execute(
                "SELECT id FROM medicine_catalog WHERE source='custom' AND name_norm=?",
                (name_norm,),
            ).fetchone()
            if existing:
                raise KeyError("Custom medicine already exists")
            self._upsert_medicine_row(cur, row)
            med_id = cur.execute(
                "SELECT id FROM medicine_catalog WHERE source='custom' AND name_norm=?",
                (name_norm,),
            ).fetchone()["id"]
            if self.fts5_enabled:
                # Insert into FTS indexes for the new row (rebuild is heavier; do targeted insert).
                cur.execute(
                    "INSERT INTO medicine_fts(rowid, name, generic, composition_raw) SELECT id, name, generic, composition_raw FROM medicine_catalog WHERE id=?",
                    (med_id,),
                )
                cur.execute(
                    "INSERT INTO medicine_trigram(rowid, name, generic) SELECT id, name, generic FROM medicine_catalog WHERE id=?",
                    (med_id,),
                )
        self._invalidate_special_cache()
        return self.get_medicine_by_id(med_id)

    def get_medicine_by_id(self, med_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM medicine_catalog WHERE id=?", (med_id,)).fetchone()
        return self._row_to_medicine(row) if row else None

    def _row_to_medicine(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        d = dict(row)
        d["strengths"] = _json_loads(d.pop("strengths_json", None), [])
        d["is_discontinued"] = bool(d.get("is_discontinued"))
        return d

    def _invalidate_special_cache(self) -> None:
        self._special_cache = None

    # ---------------------- usage ranking / migrations helpers ----------------------
    def _seed_baseline_usage_counts(self) -> None:
        """Seed sensible day-1 popularity only where usage_count is still 0."""
        baseline = {
            "paracetamol": 120,
            "dolo 650": 115,
            "pan d": 110,
            "pantoprazole": 105,
            "azithromycin": 100,
            "amoxicillin": 95,
            "augmentin 625 duo": 92,
            "cetirizine": 90,
            "levocetirizine": 88,
            "montair lc": 86,
            "zerodol sp": 84,
            "omeprazole": 82,
            "metformin": 80,
            "amlodipine": 78,
            "atorvastatin": 76,
            "cefixime": 74,
            "ondansetron": 72,
            "ranitidine": 70,
            "combiflam": 68,
            "ascoril ls": 66,
        }
        try:
            with self._cursor() as cur:
                # only set when usage_count == 0
                for name, score in baseline.items():
                    nn = normalize_name(name)
                    # exact normalized name match
                    cur.execute(
                        """
                        UPDATE medicine_catalog
                        SET usage_count = CASE WHEN usage_count < ? THEN ? ELSE usage_count END,
                            updated_at = COALESCE(updated_at, ?)
                        WHERE usage_count = 0 AND is_discontinued = 0 AND name_norm = ?
                        """,
                        (score, score, utc_now_iso(), nn),
                    )
                    # also match common variants like "Paracetamol 500mg Tablet" etc by prefix for key generics
                    if name in ("paracetamol", "pantoprazole", "azithromycin", "amoxicillin", "cetirizine", "levocetirizine", "omeprazole", "metformin", "amlodipine", "atorvastatin", "cefixime", "ondansetron", "ranitidine"):
                        cur.execute(
                            """
                            UPDATE medicine_catalog
                            SET usage_count = CASE WHEN usage_count < ? THEN ? ELSE usage_count END,
                                updated_at = COALESCE(updated_at, ?)
                            WHERE usage_count = 0 AND is_discontinued = 0
                              AND (name_norm LIKE ? OR name_norm LIKE ?)
                            """,
                            (max(40, score - 20), max(40, score - 20), utc_now_iso(), f"{nn} %", f"{nn}-%"),
                        )
                # brand-specific common names
                brand_prefixes = {
                    "dolo": 95,
                    "pan d": 100,
                    "augmentin": 85,
                    "montair": 75,
                    "zerodol": 75,
                    "combiflam": 65,
                    "ascoril": 60,
                }
                for prefix, score in brand_prefixes.items():
                    nn = normalize_name(prefix)
                    upper = self._prefix_upper_bound(nn)
                    cur.execute(
                        """
                        UPDATE medicine_catalog
                        SET usage_count = CASE WHEN usage_count < ? THEN ? ELSE usage_count END,
                            updated_at = COALESCE(updated_at, ?)
                        WHERE usage_count = 0 AND is_discontinued = 0 AND name_norm >= ? AND name_norm < ?
                        """,
                        (score, score, utc_now_iso(), nn, upper),
                    )
            self._invalidate_special_cache()
        except Exception:
            # never fail startup for baseline seeding
            pass

    def _backfill_prescription_items(self) -> None:
        """Create prescription_items rows for legacy prescriptions that only have medicines_json."""
        try:
            with self._cursor() as cur:
                # only backfill if prescription_items is empty but prescriptions exist
                cnt = cur.execute("SELECT COUNT(*) AS c FROM prescription_items").fetchone()["c"]
                if int(cnt) > 0:
                    return
                rows = cur.execute("SELECT id, rx_code, medicines_json, created_at, status FROM prescriptions ORDER BY id ASC").fetchall()
                for row in rows:
                    meds = _json_loads(row["medicines_json"], [])
                    if not isinstance(meds, list):
                        continue
                    for idx, med in enumerate(meds):
                        if not isinstance(med, dict):
                            continue
                        prescribed_qty = med.get("prescribed_qty")
                        if prescribed_qty is None:
                            tq = med.get("total_qty")
                            prescribed_qty = float(tq) if isinstance(tq, (int, float)) and tq > 0 else 1.0
                        dispensed_qty = float(med.get("dispensed_qty") or 0)
                        # legacy: if already DISPENSED, mark fully dispensed
                        if (row["status"] == "DISPENSED") and dispensed_qty <= 0:
                            dispensed_qty = float(prescribed_qty)
                        cur.execute(
                            """
                            INSERT INTO prescription_items (
                                prescription_id, rx_code, item_index, medicine_name, generic, dosage_form, strength,
                                morning, afternoon, night, frequency_override, exact_interval, dose_unit, food_timing,
                                duration_days, notes, schedule_compact, schedule_display, food_timing_display,
                                total_qty, prescribed_qty, dispensed_qty, created_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                            """,
                            (
                                row["id"], row["rx_code"], idx, str(med.get("name") or ""),
                                med.get("generic"), med.get("dosage_form"), med.get("strength"),
                                med.get("morning"), med.get("afternoon"), med.get("night"),
                                med.get("frequency_override"), med.get("exact_interval"), med.get("dose_unit"),
                                med.get("food_timing"), med.get("duration_days"), med.get("notes"),
                                med.get("schedule_compact"), med.get("schedule_display"), med.get("food_timing_display"),
                                med.get("total_qty"), float(prescribed_qty), float(dispensed_qty),
                                row["created_at"] or utc_now_iso(),
                            ),
                        )
        except Exception:
            pass

    def _increment_usage_for_medicines(self, medicines: list[dict[str, Any]]) -> None:
        """Increment medicine_catalog.usage_count for matched medicine names (normalized)."""
        names: list[str] = []
        seen: set[str] = set()
        for m in medicines or []:
            n = normalize_name_for_match((m or {}).get("name") or "")
            if not n or n in seen:
                continue
            seen.add(n)
            names.append(n)
        if not names:
            return
        with self._cursor() as cur:
            for n in names:
                # exact normalized match first
                cur.execute(
                    "UPDATE medicine_catalog SET usage_count = usage_count + 1, updated_at=? WHERE is_discontinued=0 AND name_norm = ?",
                    (utc_now_iso(), normalize_name(n)),
                )
                if cur.rowcount == 0:
                    # try space/hyphen-insensitive match via normalized compare on common variants
                    cur.execute(
                        "UPDATE medicine_catalog SET usage_count = usage_count + 1, updated_at=? WHERE is_discontinued=0 AND replace(replace(name_norm,'-',' '),'  ',' ') = ?",
                        (utc_now_iso(), n),
                    )
        self._invalidate_special_cache()

    def _load_special_cache(self) -> list[dict[str, Any]]:
        cache = getattr(self, "_special_cache", None)
        if cache is not None:
            return cache
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT * FROM medicine_catalog
                WHERE source IN ('curated','custom')
                ORDER BY is_discontinued ASC, usage_count DESC, source='curated' DESC, name_norm ASC
                """
            ).fetchall()
        cache = []
        for r in rows:
            m = self._row_to_medicine(r)
            if not m:
                continue
            m["_name_match"] = normalize_name_for_match(m.get("name") or "")
            m["_generic_match"] = normalize_name_for_match(m.get("generic") or "")
            m["_hay"] = f"{m['_name_match']} {m['_generic_match']}".strip()
            m["_name_norm_raw"] = normalize_name(m.get("name") or "")
            cache.append(m)
        self._special_cache = cache
        return cache

    def _prefix_upper_bound(self, prefix: str) -> str:
        if not prefix:
            return "\uffff"
        return prefix[:-1] + chr(ord(prefix[-1]) + 1)

    def _query_variants(self, q_norm: str) -> list[str]:
        # Variants to match how name_norm may store hyphens/spaces.
        variants: list[str] = []
        def add(v: str) -> None:
            v = normalize_name(v)
            if v and v not in variants:
                variants.append(v)
        base = normalize_name(q_norm)
        add(base)
        add(base.replace("-", " "))
        add(base.replace(" ", "-"))
        add(base.replace("/", " "))
        add(normalize_name_for_match(base))
        # also try collapsing spaces around hyphens both ways
        add(re.sub(r"\s+", " ", base.replace("-", " ")).strip())
        return variants or [base]

    def _candidate_score(self, row: dict[str, Any], q_match: str, q_tokens: list[str], source_stage: str) -> float:
        name_norm = normalize_name(row.get("name") or "")
        name_match = normalize_name_for_match(row.get("name") or "")
        generic_match = normalize_name_for_match(row.get("generic") or "")
        comp_match = normalize_name_for_match(row.get("composition_raw") or "")
        source = row.get("source")
        is_discontinued = bool(row.get("is_discontinued"))
        usage_count = int(row.get("usage_count") or 0)

        score = 0.0
        # Stage base
        if source_stage == "special":
            score += 140
        elif source_stage == "prefix":
            score += 120
        elif source_stage == "fts":
            score += 70
        elif source_stage == "trigram":
            score += 55
        elif source_stage == "fuzzy":
            score += 35

        # Highest usage_count FIRST (dominant factor within relevant matches)
        score += min(usage_count, 5000) * 2.0

        # Exact matches
        if q_match and (name_match == q_match or name_norm == q_match):
            score += 600
        if q_match and generic_match == q_match:
            score += 260

        # Prefix matches (brand/prefix should beat substring like Adipan for "pan d")
        name_prefix = name_match.startswith(q_match) if q_match else False
        norm_prefix = name_norm.startswith(normalize_name(q_match)) if q_match else False
        if name_prefix:
            score += 450
        elif norm_prefix:
            score += 430
        if q_match and generic_match.startswith(q_match):
            score += 220

        # Token/prefix word boundary (only as secondary signal; NEVER enough to outrank true prefix for strict prefix mode)
        if q_match:
            padded = f" {name_match} "
            if f" {q_match}" in padded:
                score += 60
            name_tokens = name_match.split()
            if q_tokens and all(any(nt.startswith(tok) for nt in name_tokens) for tok in q_tokens):
                score += 60
            if q_tokens and all(tok in name_match for tok in q_tokens):
                score += 20
            if q_match in generic_match:
                score += 15
            if comp_match and q_match in comp_match:
                score += 5

        # Source boosts (curated/custom preferred when relevant)
        if source in ("curated", "custom"):
            score += 40
            if q_match and (name_prefix or norm_prefix or generic_match.startswith(q_match) or name_match == q_match):
                score += 70
        if source == "curated":
            score += 10

        # Prefer shorter/cleaner names when same relevance
        score -= min(len(name_match), 160) * 0.02
        if is_discontinued:
            score -= 80
        return score

    def _add_candidate(self, candidates: dict[int, dict[str, Any]], row: dict[str, Any], q_match: str, q_tokens: list[str], stage: str, extra: float = 0.0) -> None:
        if not row:
            return
        rid = int(row["id"])
        score = self._candidate_score(row, q_match, q_tokens, stage) + extra
        prev = candidates.get(rid)
        if prev is None or score > prev["score"]:
            candidates[rid] = {"row": row, "score": score}

    def _name_starts_with_query(self, row: dict[str, Any], q_match: str) -> bool:
        if not q_match:
            return False
        name_match = row.get("_name_match") or normalize_name_for_match(row.get("name") or "")
        name_norm = row.get("_name_norm_raw") or normalize_name(row.get("name") or "")
        if name_match.startswith(q_match) or name_norm.startswith(normalize_name(q_match)):
            return True
        # handle space/hyphen equivalence and leading form prefixes already stripped by normalizers;
        # also allow matching when stored name_norm uses hyphen where query uses space
        alt1 = normalize_name(q_match).replace(" ", "-")
        alt2 = normalize_name(q_match).replace("-", " ")
        return name_norm.startswith(alt1) or name_norm.startswith(alt2)

    def _search_special_cache(self, q_match: str, q_tokens: list[str], limit: int, include_discontinued: bool) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for row in self._load_special_cache():
            if (not include_discontinued) and row.get("is_discontinued"):
                continue
            if not q_match:
                continue
            # STRICT prefix-only: name must start with query (never middle/second-word/generic-only)
            if self._name_starts_with_query(row, q_match):
                results.append(row)
        return results

    def _prefix_range_rows(self, prefix: str, limit: int, include_discontinued: bool) -> list[dict[str, Any]]:
        prefix = normalize_name(prefix)
        if not prefix:
            return []
        upper = self._prefix_upper_bound(prefix)
        disc_clause = "" if include_discontinued else "AND is_discontinued=0"
        # Fast path: use name_norm range (index-friendly). Keep LIMIT tight; ranking is finalized in Python.
        # Also pull a small set of high-usage matches (few rows globally) so popular items aren't missed.
        out: list[dict[str, Any]] = []
        seen: set[int] = set()
        with self._lock:
            # 1) high-usage prefix matches (small set; usage_count>0 rows are sparse)
            sql_usage = f"""
                SELECT * FROM medicine_catalog
                WHERE name_norm >= ? AND name_norm < ? {disc_clause} AND usage_count > 0
                ORDER BY usage_count DESC, name_norm ASC
                LIMIT ?
            """
            rows = self.conn.execute(sql_usage, (prefix, upper, min(limit, 40))).fetchall()
            for r in rows:
                m = self._row_to_medicine(r)
                if not m: 
                    continue
                rid = int(m["id"]); seen.add(rid); out.append(m)

            # 2) alphabetical/index prefix scan (fast B-tree range)
            sql_alpha = f"""
                SELECT * FROM medicine_catalog
                WHERE name_norm >= ? AND name_norm < ? {disc_clause}
                ORDER BY name_norm ASC
                LIMIT ?
            """
            rows2 = self.conn.execute(sql_alpha, (prefix, upper, limit)).fetchall()
            for r in rows2:
                m = self._row_to_medicine(r)
                if not m:
                    continue
                rid = int(m["id"])
                if rid in seen:
                    continue
                seen.add(rid); out.append(m)
        return out

    def _search_like_fallback(self, query_norm: str, limit: int, include_discontinued: bool) -> list[dict[str, Any]]:
        # Bounded fallback (used only when FTS unavailable). Uses prefix range first.
        q_match = normalize_name_for_match(query_norm)
        q_tokens = [t for t in q_match.split() if t]
        variants = self._query_variants(query_norm)
        out: list[dict[str, Any]] = []
        seen: set[int] = set()

        # curated/custom first
        for row in self._search_special_cache(q_match, q_tokens, limit, include_discontinued):
            rid = int(row["id"])
            if rid not in seen:
                seen.add(rid); out.append(row)

        for v in variants:
            for prefix in {normalize_name(v), normalize_name(v).replace(" ", "-"), normalize_name(v).replace("-", " ")}:
                if not prefix:
                    continue
                for row in self._prefix_range_rows(prefix, limit=limit, include_discontinued=include_discontinued):
                    rid = int(row["id"])
                    if rid in seen:
                        continue
                    seen.add(rid); out.append(row)
                    if len(out) >= limit:
                        return out[:limit]

        # small bounded contains scan only if needed
        like = f"%{q_match}%"
        disc_clause = "" if include_discontinued else "AND is_discontinued=0"
        sql = f"""
            SELECT * FROM medicine_catalog
            WHERE (name_norm LIKE ? OR lower(coalesce(generic,'')) LIKE ?) {disc_clause}
            ORDER BY CASE WHEN name_norm LIKE ? THEN 0 ELSE 1 END,
                     CASE WHEN source='curated' THEN 0 WHEN source='custom' THEN 1 ELSE 2 END,
                     length(name_norm) ASC
            LIMIT ?
        """
        prefix_like = f"{q_match}%"
        with self._lock:
            rows = self.conn.execute(sql, (like, like, prefix_like, limit)).fetchall()
        for row in rows:
            m = self._row_to_medicine(row)
            if not m:
                continue
            rid = int(m["id"])
            if rid in seen:
                continue
            seen.add(rid); out.append(m)
            if len(out) >= limit:
                break
        return out[:limit]

    def search_medicines(self, query: str, limit: int = 10, include_discontinued: bool = False) -> list[dict[str, Any]]:
        q_raw = (query or "").strip()
        if not q_raw:
            return []
        q = sanitize_fts_query(q_raw)
        if not q:
            return []
        q_norm = normalize_name(q)
        q_match = normalize_name_for_match(q)
        if not q_match:
            return []
        q_tokens = [t for t in q_match.split() if t]
        limit = max(1, min(int(limit or 10), 50))

        candidates: dict[int, dict[str, Any]] = {}

        # STRICT PREFIX-ONLY MODE:
        # Return only medicines whose normalized name STARTS WITH the typed query.
        # (No middle-word / second-word / generic-only / contains matches.)
        # Stage A: curated/custom in-memory prefix matches.
        for row in self._search_special_cache(q_match, q_tokens, limit=limit, include_discontinued=include_discontinued):
            self._add_candidate(candidates, row, q_match, q_tokens, "special")

        # Stage B: SQLite B-Tree prefix range scan (fast, bounded).
        prefix_hits = 0
        seen_prefix_ids: set[int] = set()
        for variant in self._query_variants(q_norm):
            prefixes = {
                normalize_name(variant),
                normalize_name(variant).replace(" ", "-"),
                normalize_name(variant).replace("-", " "),
            }
            for prefix in prefixes:
                if not prefix:
                    continue
                rows = self._prefix_range_rows(prefix, limit=max(limit * 3, 30), include_discontinued=include_discontinued)
                for row in rows:
                    rid = int(row["id"])
                    if rid in seen_prefix_ids:
                        continue
                    seen_prefix_ids.add(rid)
                    # enforce strict prefix on the actual row too (defensive)
                    name_match_row = normalize_name_for_match(row.get("name") or "")
                    name_norm_row = normalize_name(row.get("name") or "")
                    if not (name_match_row.startswith(q_match) or name_norm_row.startswith(normalize_name(q_match)) or name_norm_row.startswith(normalize_name(q_match).replace(' ','-'))):
                        continue
                    self._add_candidate(candidates, row, q_match, q_tokens, "prefix")
                    prefix_hits += 1
                if prefix_hits >= max(limit * 4, 40):
                    break
            if prefix_hits >= max(limit * 4, 40):
                break

        # Typo recovery ONLY when query length >= 5 and strict prefix scan returned 0 hits.
        # Even then, prefer candidates starting with same first letter.
        if not candidates and len(q_match) >= 5:
            self._fuzzy_recover_prefix_only(q_match, q_tokens, candidates, limit, include_discontinued)

        ranked = sorted(
            candidates.values(),
            key=lambda x: (
                -int(x["row"].get("usage_count") or 0),          # 1) highest usage_count first
                -x["score"],                                      # 2) exact/prefix/curated boosts
                len(normalize_name_for_match(x["row"].get("name") or "")),  # 3) shorter/cleaner
                normalize_name(x["row"].get("name") or ""),
            ),
        )
        return [x["row"] for x in ranked[:limit]]

    def _fuzzy_recover(self, q_match: str, q_tokens: list[str], candidates: dict[int, dict[str, Any]], limit: int, include_discontinued: bool) -> None:
        # Legacy helper kept for compatibility; strict mode uses _fuzzy_recover_prefix_only.
        return self._fuzzy_recover_prefix_only(q_match, q_tokens, candidates, limit, include_discontinued)

    def _fuzzy_recover_prefix_only(self, q_match: str, q_tokens: list[str], candidates: dict[int, dict[str, Any]], limit: int, include_discontinued: bool) -> None:
        """Bounded typo recovery for STRICT prefix mode.
        Only called when query length >= 5 and strict prefix scan returned 0 hits.
        Prefers candidates whose name starts with same first letter as query.
        Never returns middle/second-word matches; only prefix-like typo corrections.
        """
        if len(q_match) < 5:
            return
        first = q_match[:1]
        pool: list[dict[str, Any]] = []
        seen: set[int] = set()

        # curated/custom first
        for row in self._load_special_cache():
            if (not include_discontinued) and row.get("is_discontinued"):
                continue
            name_match = row.get("_name_match") or normalize_name_for_match(row.get("name") or "")
            if not name_match.startswith(first):
                continue
            rid = int(row["id"])
            if rid in seen:
                continue
            seen.add(rid)
            pool.append(row)

        # bounded same-first-letter bucket from DB (prefix range on first char / first 2 chars)
        prefix2 = q_match[:2]
        for p in [prefix2, first]:
            if not p:
                continue
            lim = 80 if p == first else 50
            for row in self._prefix_range_rows(p, limit=lim, include_discontinued=include_discontinued):
                rid = int(row["id"])
                if rid in seen:
                    continue
                name_match = normalize_name_for_match(row.get("name") or "")
                if not name_match.startswith(first):
                    continue
                seen.add(rid)
                pool.append(row)
            if len(pool) >= 120:
                break

        if not pool:
            return
        if len(pool) > 120:
            pool = pool[:120]

        choices = {m["id"]: (m.get("_name_match") or normalize_name_for_match(m.get("name") or "")) for m in pool}
        # Use WRatio; require strong score and same first letter; also require prefix-like alignment.
        matches = process.extract(q_match, choices, scorer=fuzz.WRatio, limit=max(limit * 4, 20))
        by_id = {int(m["id"]): m for m in pool}
        for _choice, score, key in matches:
            if score < 86:
                continue
            row = by_id.get(int(key))
            if not row:
                continue
            name_match = (row.get("_name_match") or normalize_name_for_match(row.get("name") or ""))
            if not name_match.startswith(first):
                continue
            # prefix-like guard: common prefix length >= 2 or very high score
            common = 0
            for a, b in zip(q_match, name_match):
                if a == b:
                    common += 1
                else:
                    break
            if common < 1 and score < 92:
                continue
            if common < 2 and score < 90:
                continue
            extra = (score - 86) * 1.2 + common * 5
            self._add_candidate(candidates, row, q_match, q_tokens, "fuzzy", extra=extra)
    # ---------------------- prescriptions ----------------------
    def save_prescription(self, record: dict[str, Any]) -> dict[str, Any]:
        now = utc_now_iso()
        rx_code = None
        last_err = None
        meds_in = record.get("medicines") or []
        clinic_id = str(record.get("clinic_id") or "CLINIC-01").strip() or "CLINIC-01"
        for _ in range(10):
            rx_code = generate_rx_code()
            try:
                with self._cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO prescriptions (
                            rx_code, patient_name, patient_phone, patient_address, age, gender,
                            doctor_name, clinic_name, rx_date, diagnosis, advice, medicines_json,
                            status, confirmed_by_human, confirmed_at, dispensed_at, dispensed_note, created_at, clinic_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rx_code,
                            record.get("patient_name"),
                            record.get("patient_phone"),
                            record.get("patient_address"),
                            record.get("age"),
                            record.get("gender"),
                            record.get("doctor_name"),
                            record.get("clinic_name"),
                            record.get("rx_date"),
                            record.get("diagnosis"),
                            record.get("advice"),
                            _json_dumps(meds_in),
                            "VERIFIED",
                            1 if record.get("confirmed_by_human") else 0,
                            record.get("confirmed_at") or now,
                            None,
                            None,
                            now,
                            clinic_id,
                        ),
                    )
                    pid = int(cur.lastrowid)
                    for idx, med in enumerate(meds_in):
                        if not isinstance(med, dict):
                            continue
                        tq = med.get("total_qty")
                        prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                        cur.execute(
                            """
                            INSERT INTO prescription_items (
                                prescription_id, rx_code, item_index, medicine_name, generic, dosage_form, strength,
                                morning, afternoon, night, frequency_override, exact_interval, dose_unit, food_timing,
                                duration_days, notes, schedule_compact, schedule_display, food_timing_display,
                                total_qty, prescribed_qty, dispensed_qty, created_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                            """,
                            (
                                pid, rx_code, idx, str(med.get("name") or ""),
                                med.get("generic"), med.get("dosage_form"), med.get("strength"),
                                med.get("morning"), med.get("afternoon"), med.get("night"),
                                med.get("frequency_override"), med.get("exact_interval"), med.get("dose_unit"),
                                med.get("food_timing"), med.get("duration_days"), med.get("notes"),
                                med.get("schedule_compact"), med.get("schedule_display"), med.get("food_timing_display"),
                                med.get("total_qty"), prescribed_qty, 0.0, now,
                            ),
                        )
                # increment usage counts after commit; invalidate cache
                try:
                    self._increment_usage_for_medicines(meds_in)
                except Exception:
                    pass
                return self.get_prescription_by_id(pid)  # type: ignore[arg-type]
            except Exception as e:
                # Handle both sqlite3.IntegrityError (local) and turso_db.IntegrityError (cloud)
                is_integrity = isinstance(e, sqlite3.IntegrityError) or (turso_db is not None and isinstance(e, getattr(turso_db, 'IntegrityError', tuple())))
                if not is_integrity:
                    raise
                last_err = e
                if "rx_code" in str(e).lower() or "unique" in str(e).lower():
                    continue
                raise
        raise RuntimeError(f"Failed to generate unique RX code: {last_err}")

    def get_prescription_by_id(self, prescription_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM prescriptions WHERE id=?", (prescription_id,)).fetchone()
        return self._row_to_prescription(row) if row else None

    def get_prescription_by_rx_code(self, rx_code: str) -> dict[str, Any] | None:
        canonical = normalize_rx_code(rx_code)
        with self._lock:
            row = self.conn.execute("SELECT * FROM prescriptions WHERE rx_code=?", (canonical,)).fetchone()
        return self._row_to_prescription(row) if row else None

    def _row_to_prescription(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        d = dict(row)
        meds = _json_loads(d.get("medicines_json"), [])
        d["medicines"] = meds
        d["confirmed_by_human"] = bool(d.get("confirmed_by_human"))

        rx_code = d.get("rx_code")
        # Attach item-level quantities and dispense history from normalized tables (authoritative).
        try:
            with self._lock:
                item_rows = self.conn.execute(
                    """
                    SELECT * FROM prescription_items
                    WHERE rx_code=?
                    ORDER BY item_index ASC, id ASC
                    """,
                    (rx_code,),
                ).fetchall()
                log_rows = self.conn.execute(
                    """
                    SELECT * FROM dispense_logs
                    WHERE rx_code=?
                    ORDER BY datetime(dispensed_at) DESC, id DESC
                    """,
                    (rx_code,),
                ).fetchall()
        except Exception:
            item_rows = []
            log_rows = []

        items_out: list[dict[str, Any]] = []
        for it in item_rows:
            item = dict(it)
            prescribed_qty = item.get("prescribed_qty")
            if prescribed_qty is None:
                tq = item.get("total_qty")
                prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
            dispensed_qty = float(item.get("dispensed_qty") or 0)
            remaining_qty = max(0.0, float(prescribed_qty) - dispensed_qty)
            items_out.append({
                "id": item.get("id"),
                "item_index": item.get("item_index"),
                "name": item.get("medicine_name") or "",
                "generic": item.get("generic"),
                "dosage_form": item.get("dosage_form"),
                "strength": item.get("strength"),
                "morning": item.get("morning"),
                "afternoon": item.get("afternoon"),
                "night": item.get("night"),
                "frequency_override": item.get("frequency_override"),
                "exact_interval": item.get("exact_interval"),
                "dose_unit": item.get("dose_unit"),
                "food_timing": item.get("food_timing"),
                "duration_days": item.get("duration_days"),
                "notes": item.get("notes"),
                "schedule_compact": item.get("schedule_compact"),
                "schedule_display": item.get("schedule_display"),
                "food_timing_display": item.get("food_timing_display"),
                "total_qty": item.get("total_qty"),
                "prescribed_qty": float(prescribed_qty),
                "dispensed_qty": float(dispensed_qty),
                "remaining_qty": float(remaining_qty),
            })

        # Backward-compatible fallback for legacy rows not yet backfilled
        if not items_out and isinstance(meds, list):
            for idx, med in enumerate(meds):
                if not isinstance(med, dict):
                    continue
                tq = med.get("total_qty")
                prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                dispensed_qty = float(med.get("dispensed_qty") or 0)
                if d.get("status") == "DISPENSED" and dispensed_qty <= 0:
                    dispensed_qty = prescribed_qty
                remaining_qty = max(0.0, prescribed_qty - dispensed_qty)
                mm = dict(med)
                mm["id"] = med.get("id") or (idx + 1)  # synthetic fallback
                mm["prescribed_qty"] = prescribed_qty
                mm["dispensed_qty"] = dispensed_qty
                mm["remaining_qty"] = remaining_qty
                items_out.append(mm)

        # Prefer normalized items for API consumers (includes ids/remaining_qty)
        d["medicines"] = items_out

        dispense_history = []
        for lr in log_rows:
            entry = dict(lr)
            entry["items"] = _json_loads(entry.get("items_json"), [])
            dispense_history.append({
                "id": entry.get("id"),
                "rx_code": entry.get("rx_code"),
                "pharmacy_id": entry.get("pharmacy_id"),
                "pharmacy_name": entry.get("pharmacy_name"),
                "dispensed_at": entry.get("dispensed_at"),
                "note": entry.get("note") or "",
                "items": entry.get("items") or [],
            })
        d["dispense_history"] = dispense_history
        return d

    def dispense_prescription(
        self,
        rx_code: str,
        note: str | None = None,
        pharmacist_confirmed: bool = False,
        pharmacy_id: str | None = "PHARMACY-A",
        pharmacy_name: str | None = "",
        items: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        canonical = normalize_rx_code(rx_code)
        now = utc_now_iso()
        pharmacy_id = str(pharmacy_id or "PHARMACY-A").strip() or "PHARMACY-A"
        pharmacy_name = str(pharmacy_name or "").strip()
        note_clean = (note or "").strip()
        with self._cursor() as cur:
            row = cur.execute("SELECT * FROM prescriptions WHERE rx_code=?", (canonical,)).fetchone()
            if not row:
                raise LookupError("Prescription not found")

            item_rows = cur.execute(
                """
                SELECT id, medicine_name, prescribed_qty, dispensed_qty, total_qty
                FROM prescription_items
                WHERE rx_code=?
                ORDER BY item_index ASC, id ASC
                """,
                (canonical,),
            ).fetchall()

            # Legacy fallback: if no item rows exist (shouldn't after backfill), create from medicines_json
            if not item_rows:
                meds = _json_loads(row["medicines_json"], [])
                if isinstance(meds, list):
                    for idx, med in enumerate(meds):
                        if not isinstance(med, dict):
                            continue
                        tq = med.get("total_qty")
                        prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                        dq = float(med.get("dispensed_qty") or 0)
                        if row["status"] == "DISPENSED" and dq <= 0:
                            dq = prescribed_qty
                        cur.execute(
                            """
                            INSERT INTO prescription_items (
                                prescription_id, rx_code, item_index, medicine_name, generic, dosage_form, strength,
                                morning, afternoon, night, frequency_override, exact_interval, dose_unit, food_timing,
                                duration_days, notes, schedule_compact, schedule_display, food_timing_display,
                                total_qty, prescribed_qty, dispensed_qty, created_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                            """,
                            (
                                row["id"], canonical, idx, str(med.get("name") or ""),
                                med.get("generic"), med.get("dosage_form"), med.get("strength"),
                                med.get("morning"), med.get("afternoon"), med.get("night"),
                                med.get("frequency_override"), med.get("exact_interval"), med.get("dose_unit"),
                                med.get("food_timing"), med.get("duration_days"), med.get("notes"),
                                med.get("schedule_compact"), med.get("schedule_display"), med.get("food_timing_display"),
                                med.get("total_qty"), prescribed_qty, dq, row["created_at"] or now,
                            ),
                        )
                item_rows = cur.execute(
                    """
                    SELECT id, medicine_name, prescribed_qty, dispensed_qty, total_qty
                    FROM prescription_items
                    WHERE rx_code=?
                    ORDER BY item_index ASC, id ASC
                    """,
                    (canonical,),
                ).fetchall()

            if not item_rows:
                raise ValueError("Prescription has no dispensable items")

            items_by_id = {int(r["id"]): dict(r) for r in item_rows}
            remaining_by_id = {}
            for iid, it in items_by_id.items():
                prescribed_qty = it.get("prescribed_qty")
                if prescribed_qty is None:
                    tq = it.get("total_qty")
                    prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                remaining_by_id[iid] = max(0.0, float(prescribed_qty) - float(it.get("dispensed_qty") or 0))

            if all(rem <= 0 for rem in remaining_by_id.values()) or row["status"] == "DISPENSED":
                raise FileExistsError("Prescription already fully dispensed")

            dispensed_log_items: list[dict[str, Any]] = []

            if items is None:
                # Backward-compatible full dispense: dispense all remaining quantities
                for iid, rem in remaining_by_id.items():
                    if rem <= 0:
                        continue
                    cur.execute(
                        "UPDATE prescription_items SET dispensed_qty = COALESCE(dispensed_qty,0) + ? WHERE id=? AND rx_code=?",
                        (float(rem), iid, canonical),
                    )
                    dispensed_log_items.append({
                        "item_id": iid,
                        "medicine_name": items_by_id[iid].get("medicine_name") or "",
                        "qty_dispensed": float(rem),
                    })
            else:
                # Partial/full explicit dispense
                if not isinstance(items, list) or len(items) == 0:
                    raise ValueError("items must contain at least one dispense entry")
                norm_items: list[tuple[int, float]] = []
                for entry in items:
                    if not isinstance(entry, dict):
                        raise ValueError("Each dispense item must be an object")
                    raw_id = entry.get("item_id", entry.get("medicine_id"))
                    if raw_id is None:
                        raise ValueError("Each dispense item requires item_id")
                    try:
                        item_id = int(raw_id)
                    except Exception:
                        raise ValueError("item_id must be an integer")
                    try:
                        qty = float(entry.get("qty_dispensed"))
                    except Exception:
                        raise ValueError("qty_dispensed must be a number")
                    if qty <= 0:
                        continue
                    norm_items.append((item_id, qty))

                if not norm_items:
                    raise ValueError("Select at least one medicine quantity to dispense")

                # validate all before applying
                seen_ids: set[int] = set()
                for item_id, qty in norm_items:
                    if item_id in seen_ids:
                        raise ValueError("Duplicate item_id in dispense request")
                    seen_ids.add(item_id)
                    if item_id not in items_by_id:
                        raise ValueError(f"Item {item_id} does not belong to this prescription")
                    rem = remaining_by_id[item_id]
                    if rem <= 0:
                        raise ValueError(f"Item '{items_by_id[item_id].get('medicine_name') or item_id}' is already fully dispensed")
                    if qty > rem + 1e-9:
                        raise ValueError(
                            f"Requested qty {qty:g} exceeds remaining qty {rem:g} for '{items_by_id[item_id].get('medicine_name') or item_id}'"
                        )

                for item_id, qty in norm_items:
                    if getattr(self, "use_turso", False):
                        # Atomic guard: only increment when remaining is sufficient.
                        cur.execute(
                            """
                            UPDATE prescription_items
                            SET dispensed_qty = COALESCE(dispensed_qty,0) + ?
                            WHERE id=? AND rx_code=? AND (COALESCE(prescribed_qty,0) - COALESCE(dispensed_qty,0) + 1e-9) >= ?
                            """,
                            (float(qty), item_id, canonical, float(qty)),
                        )
                        if (cur.rowcount or 0) != 1:
                            rem_now = remaining_by_id.get(item_id, 0)
                            raise ValueError(
                                f"Requested qty {qty:g} exceeds remaining qty {float(rem_now):g} for '{items_by_id[item_id].get('medicine_name') or item_id}'"
                            )
                    else:
                        cur.execute(
                            "UPDATE prescription_items SET dispensed_qty = COALESCE(dispensed_qty,0) + ? WHERE id=? AND rx_code=?",
                            (float(qty), item_id, canonical),
                        )
                    dispensed_log_items.append({
                        "item_id": item_id,
                        "medicine_name": items_by_id[item_id].get("medicine_name") or "",
                        "qty_dispensed": float(qty),
                    })

            if not dispensed_log_items:
                # nothing to do (e.g. all zero/remaining)
                raise FileExistsError("Prescription already fully dispensed")

            # recompute status from DB after updates
            post_rows = cur.execute(
                "SELECT prescribed_qty, dispensed_qty, total_qty FROM prescription_items WHERE rx_code=?",
                (canonical,),
            ).fetchall()
            all_done = True
            for pr in post_rows:
                prescribed_qty = pr["prescribed_qty"]
                if prescribed_qty is None:
                    tq = pr["total_qty"]
                    prescribed_qty = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                rem = max(0.0, float(prescribed_qty) - float(pr["dispensed_qty"] or 0))
                if rem > 1e-9:
                    all_done = False
                    break

            new_status = "DISPENSED" if all_done else "PARTIALLY_DISPENSED"
            dispensed_note = note_clean or None
            if pharmacist_confirmed and dispensed_note:
                dispensed_note = f"[Pharmacist confirmed] {dispensed_note}"
            elif pharmacist_confirmed:
                dispensed_note = "[Pharmacist confirmed]"

            cur.execute(
                """
                UPDATE prescriptions
                SET status=?, dispensed_at=?, dispensed_note=COALESCE(?, dispensed_note)
                WHERE rx_code=?
                """,
                (new_status, now, dispensed_note, canonical),
            )

            # keep medicines_json in sync for legacy consumers
            try:
                pres_row = cur.execute("SELECT medicines_json FROM prescriptions WHERE rx_code=?", (canonical,)).fetchone()
                meds_json = _json_loads(pres_row["medicines_json"] if pres_row else "[]", [])
                items_now = cur.execute(
                    "SELECT item_index, prescribed_qty, dispensed_qty, total_qty FROM prescription_items WHERE rx_code=? ORDER BY item_index ASC, id ASC",
                    (canonical,),
                ).fetchall()
                if isinstance(meds_json, list):
                    for itn in items_now:
                        idx = int(itn["item_index"] or 0)
                        if 0 <= idx < len(meds_json) and isinstance(meds_json[idx], dict):
                            pq = itn["prescribed_qty"]
                            if pq is None:
                                tq = itn["total_qty"]
                                pq = float(tq) if isinstance(tq, (int, float)) and float(tq) > 0 else 1.0
                            meds_json[idx]["prescribed_qty"] = float(pq)
                            meds_json[idx]["dispensed_qty"] = float(itn["dispensed_qty"] or 0)
                            meds_json[idx]["remaining_qty"] = max(0.0, float(pq) - float(itn["dispensed_qty"] or 0))
                    cur.execute("UPDATE prescriptions SET medicines_json=? WHERE rx_code=?", (_json_dumps(meds_json), canonical))
            except Exception:
                pass

            cur.execute(
                """
                INSERT INTO dispense_logs (rx_code, pharmacy_id, pharmacy_name, dispensed_at, note, items_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (canonical, pharmacy_id, pharmacy_name, now, note_clean, _json_dumps(dispensed_log_items)),
            )

        rec = self.get_prescription_by_rx_code(canonical)
        assert rec is not None
        return rec

    def list_recent_prescriptions(self, q: str | None = None, limit: int = 20, clinic_id: str | None = None, pharmacy_id: str | None = None) -> list[dict[str, Any]]:
        """List recent prescriptions.

        - clinic_id: strict clinic isolation (only this clinic's saved prescriptions)
        - pharmacy_id: pharmacy queue isolation (only prescriptions dispensed/touched by this pharmacy;
          never show untouched clinic prescriptions from other clinics/pharmacies)
        """
        limit = max(1, min(int(limit or 20), 100))
        where = []
        params: list[Any] = []
        if q and q.strip():
            like = f"%{q.strip().lower()}%"
            where.append("(lower(rx_code) LIKE ? OR lower(coalesce(patient_name,'')) LIKE ? OR lower(coalesce(patient_phone,'')) LIKE ?)")
            params.extend([like, like, like])
        if clinic_id and str(clinic_id).strip():
            where.append("clinic_id = ?")
            params.append(str(clinic_id).strip())
        if pharmacy_id and str(pharmacy_id).strip():
            # Show only prescriptions that this pharmacy has actually dispensed (has dispense log),
            # OR legacy already-dispensed rows with no logs (keep visible). This prevents clinic queue leakage.
            where.append("(EXISTS (SELECT 1 FROM dispense_logs dl WHERE dl.rx_code = prescriptions.rx_code AND dl.pharmacy_id = ?) OR (status='DISPENSED' AND NOT EXISTS (SELECT 1 FROM dispense_logs dl2 WHERE dl2.rx_code = prescriptions.rx_code)))")
            params.append(str(pharmacy_id).strip())
        sql = "SELECT * FROM prescriptions"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY datetime(created_at) DESC, id DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self.conn.execute(sql, tuple(params)).fetchall()
        return [self._row_to_prescription(r) for r in rows]  # type: ignore[misc]

    # ---------------------- templates ----------------------
    def _seed_default_templates_if_empty(self) -> None:
        with self._lock:
            row = self.conn.execute("SELECT COUNT(*) AS c FROM templates").fetchone()
            count = int(row["c"]) if row else 0
        if count > 0:
            return
        now = utc_now_iso()
        defaults = [
            ("Viral Fever", "General", [
                {"name":"Paracetamol","generic":"Paracetamol","dosage_form":"Tab","strength":"650 mg","morning":1,"afternoon":0,"night":1,"frequency_override":"","exact_interval":"","dose_unit":"tab","food_timing":"AF","duration_days":3,"notes":"For fever/body ache"},
                {"name":"Cetirizine","generic":"Cetirizine","dosage_form":"Tab","strength":"10 mg","morning":0,"afternoon":0,"night":1,"frequency_override":"HS","exact_interval":"","dose_unit":"tab","food_timing":"AF","duration_days":3,"notes":"If running nose/itching"},
            ]),
            ("Common Cold / URTI", "Respiratory", [
                {"name":"Montelukast + Levocetirizine","generic":"Montelukast + Levocetirizine","dosage_form":"Tab","strength":"10 mg + 5 mg","morning":0,"afternoon":0,"night":1,"frequency_override":"HS","exact_interval":"","dose_unit":"tab","food_timing":"AF","duration_days":5,"notes":""},
                {"name":"Paracetamol","generic":"Paracetamol","dosage_form":"Tab","strength":"500 mg","morning":1,"afternoon":1,"night":1,"frequency_override":"","exact_interval":"","dose_unit":"tab","food_timing":"AF","duration_days":3,"notes":"If fever"},
            ]),
            ("Acidity / Gastritis", "Gastro", [
                {"name":"Pantoprazole","generic":"Pantoprazole","dosage_form":"Tab","strength":"40 mg","morning":1,"afternoon":0,"night":0,"frequency_override":"OD","exact_interval":"","dose_unit":"tab","food_timing":"BF","duration_days":7,"notes":"Before breakfast"},
            ]),
            ("Acute Gastroenteritis", "Gastro", [
                {"name":"ORS","generic":"Oral Rehydration Salts","dosage_form":"Sachet","strength":"WHO ORS 21 g","morning":1,"afternoon":1,"night":1,"frequency_override":"TDS","exact_interval":"","dose_unit":"sachet","food_timing":"ANY","duration_days":2,"notes":"Dissolve in 1L water, sip frequently"},
                {"name":"Ondansetron","generic":"Ondansetron","dosage_form":"Tab","strength":"4 mg","morning":1,"afternoon":0,"night":1,"frequency_override":"SOS","exact_interval":"","dose_unit":"tab","food_timing":"ANY","duration_days":2,"notes":"For vomiting (SOS)"},
            ]),
            ("General Body Pain", "Pain", [
                {"name":"Aceclofenac + Paracetamol","generic":"Aceclofenac + Paracetamol","dosage_form":"Tab","strength":"100 mg + 325 mg","morning":1,"afternoon":0,"night":1,"frequency_override":"","exact_interval":"","dose_unit":"tab","food_timing":"AF","duration_days":3,"notes":"After food"},
            ]),
        ]
        with self._cursor() as cur:
            for name, category, meds in defaults:
                cur.execute(
                    "INSERT OR IGNORE INTO templates (name, category, medicines_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    (name, category, _json_dumps(meds), now, now),
                )

    def list_templates(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM templates ORDER BY name ASC").fetchall()
        return [self._row_to_template(r) for r in rows]

    def get_template(self, template_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM templates WHERE id=?", (template_id,)).fetchone()
        return self._row_to_template(row) if row else None

    def create_template(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("name") or "").strip()
        if not name:
            raise ValueError("Template name is required")
        now = utc_now_iso()
        with self._cursor() as cur:
            cur.execute(
                "INSERT INTO templates (name, category, medicines_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                (name, (payload.get("category") or None), _json_dumps(payload.get("medicines") or []), now, now),
            )
            tid = cur.lastrowid
        return self.get_template(tid)  # type: ignore[arg-type]

    def update_template(self, template_id: int, payload: dict[str, Any]) -> dict[str, Any]:
        existing = self.get_template(template_id)
        if not existing:
            raise LookupError("Template not found")
        name = str(payload.get("name") or existing["name"]).strip()
        if not name:
            raise ValueError("Template name is required")
        category = payload.get("category", existing.get("category"))
        medicines = payload.get("medicines", existing.get("medicines"))
        now = utc_now_iso()
        with self._cursor() as cur:
            cur.execute(
                "UPDATE templates SET name=?, category=?, medicines_json=?, updated_at=? WHERE id=?",
                (name, category, _json_dumps(medicines or []), now, template_id),
            )
        return self.get_template(template_id)  # type: ignore[arg-type]

    def delete_template(self, template_id: int) -> bool:
        with self._cursor() as cur:
            cur.execute("DELETE FROM templates WHERE id=?", (template_id,))
            return cur.rowcount > 0

    def _row_to_template(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["medicines"] = _json_loads(d.pop("medicines_json", None), [])
        return d

    # ---------------------- stats ----------------------
    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self.conn.execute("SELECT COUNT(*) c FROM medicine_catalog").fetchone()["c"]
            active = self.conn.execute("SELECT COUNT(*) c FROM medicine_catalog WHERE is_discontinued=0").fetchone()["c"]
            curated = self.conn.execute("SELECT COUNT(*) c FROM medicine_catalog WHERE source='curated'").fetchone()["c"]
            custom = self.conn.execute("SELECT COUNT(*) c FROM medicine_catalog WHERE source='custom'").fetchone()["c"]
            prescriptions = self.conn.execute("SELECT COUNT(*) c FROM prescriptions").fetchone()["c"]
            templates = self.conn.execute("SELECT COUNT(*) c FROM templates").fetchone()["c"]
        return {
            "catalog_total_count": int(total),
            "catalog_active_count": int(active),
            "curated_count": int(curated),
            "custom_medicines_count": int(custom),
            "saved_prescriptions_count": int(prescriptions),
            "templates_count": int(templates),
        }
