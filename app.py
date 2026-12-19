from __future__ import annotations

import os
import re
import time
import uuid
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse

from config import ensure_d_drive_temp, get_db_path, is_turso_configured
from local_store import LocalStore, normalize_rx_code
from schemas import (
    CustomMedicineRequest,
    DispenseRequest,
    MedicineEntry,
    PrescriptionVerifyRequest,
    TemplatePayload,
    TemplateUpdatePayload,
)

ensure_d_drive_temp()

PROJECT_ROOT = Path(__file__).resolve().parent
STATIC_DIR = PROJECT_ROOT / "static"
INDEX_FILE = STATIC_DIR / "index.html"
FRONTEND_DIR = PROJECT_ROOT / "frontend"
LOGIN_FILE = FRONTEND_DIR / "nexora_clinical_portal_1.html"
CLINIC_FILE = FRONTEND_DIR / "nexora_clinic_workspace.html"
PHARMACY_FILE = FRONTEND_DIR / "nexora_pharmacy_dispensing_1.html"
PATIENT_FILE = FRONTEND_DIR / "nexora_patient_prescription.html"

app = FastAPI(title="NEXORA Fast Entry Backend", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://127.0.0.1:8000",
        "http://localhost:8000",
        "https://*.vercel.app",
    ],
    allow_origin_regex=r"https://.*\.vercel\.app$",
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Dual-mode store:
# - Turso mode when TURSO_DATABASE_URL + TURSO_AUTH_TOKEN are set (Vercel/cloud)
# - Local SQLite mode otherwise (offline/local unchanged)
store = LocalStore(os.getenv("NEXORA_DB_PATH") or str(get_db_path()))


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = request_id
    start = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        # Let FastAPI exception handlers run where possible, but ensure headers on generic errors.
        raise
    elapsed_ms = (time.perf_counter() - start) * 1000
    response.headers["X-Request-ID"] = request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Process-Time-Ms"] = f"{elapsed_ms:.2f}"
    return response


@app.exception_handler(ValueError)
async def value_error_handler(request: Request, exc: ValueError):
    return JSONResponse(status_code=400, content={"detail": str(exc), "request_id": getattr(request.state, "request_id", None)})


def _client_ip(request: Request) -> str:
    # Trust X-Forwarded-For only as first token if present; for local use this is fine.
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip() or (request.client.host if request.client else "unknown")
    return request.client.host if request.client and request.client.host else "unknown"


def _safe_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip()
    if not s:
        return None
    try:
        return float(s)
    except Exception:
        return None


def _safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    s = str(value).strip()
    if not s:
        return None
    try:
        if re.fullmatch(r"-?\d+", s):
            return int(s)
        f = float(s)
        return int(f) if f.is_integer() else None
    except Exception:
        return None


def _decimal_to_number(d: Decimal) -> int | float:
    # 10 -> 10, 2.5 -> 2.5
    if d == d.to_integral():
        return int(d.quantize(Decimal("1")))
    # normalize removes trailing zeros
    norm = d.normalize()
    # avoid scientific notation for simple decimals
    s = format(norm, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    if s == "-0":
        s = "0"
    return float(s) if "." in s else int(s)


COUNTABLE_FORMS = {"tab", "tablet", "cap", "capsule", "sachet", "powder", "caplet"}
COUNTABLE_UNITS = {"tab", "tablet", "cap", "capsule", "sachet", "powder", "caplet", "unit", "units", ""}
NON_COUNTABLE_FORMS = {"syr", "syrup", "susp", "suspension", "drop", "drops", "oint", "ointment", "gel", "inj", "injection", "inh", "inhaler", "cream", "lotion", "solution"}
NON_COUNTABLE_UNITS = {"ml", "milliliter", "millilitre", "drop", "drops", "gtt", "puff", "puffs", "units", "iu", "l", "spray", "sprays"}


def _norm_token(v: Any) -> str:
    return re.sub(r"\s+", " ", str(v or "").strip().lower())


def compute_schedule_display(med: dict[str, Any]) -> tuple[str, str]:
    override = _norm_token(med.get("frequency_override")).upper()
    exact = str(med.get("exact_interval") or "").strip().upper()
    m = med.get("morning")
    a = med.get("afternoon")
    n = med.get("night")

    def fmt_slot(v: Any) -> str:
        if v is None or v == "":
            return "0"
        if isinstance(v, (int, float)):
            if isinstance(v, float) and v.is_integer():
                return str(int(v))
            return str(v)
        s = str(v).strip()
        return s if s else "0"

    if exact:
        return exact, exact
    if override:
        # show compact override; if slots were entered, still show them as detail
        if any(x not in (None, "", 0, "0") for x in (m, a, n)):
            compact = f"{fmt_slot(m)}-{fmt_slot(a)}-{fmt_slot(n)}"
            return override, f"{override} ({compact}; Morning: {fmt_slot(m)} • Afternoon: {fmt_slot(a)} • Night: {fmt_slot(n)})"
        return override, override

    compact = f"{fmt_slot(m)}-{fmt_slot(a)}-{fmt_slot(n)}"
    display = f"{compact} (Morning: {fmt_slot(m)} • Afternoon: {fmt_slot(a)} • Night: {fmt_slot(n)})"
    return compact, display


def compute_food_timing_display(food_timing: Any) -> str:
    v = _norm_token(food_timing).upper()
    mapping = {
        "AF": "After Food",
        "AFTER FOOD": "After Food",
        "BF": "Before Food",
        "BEFORE FOOD": "Before Food",
        "WITH_FOOD": "With Food",
        "WITH FOOD": "With Food",
        "ANY": "Any / No restriction",
        "ANY / NO RESTRICTION": "Any / No restriction",
        "": "Any / No restriction",
        "NONE": "Any / No restriction",
    }
    return mapping.get(v, str(food_timing).strip() or "Any / No restriction")


def compute_total_qty(med: dict[str, Any]) -> int | float | None:
    override = _norm_token(med.get("frequency_override")).upper()
    exact = _norm_token(med.get("exact_interval")).upper()
    if override in {"SOS", "STAT"}:
        return None
    # Exact interval dosing can be countable but total depends on interpretation; keep null unless explicit schedule numbers are used.
    # We'll allow total only when M/A/N numeric schedule exists and no override like SOS/STAT.
    m = _safe_float(med.get("morning"))
    a = _safe_float(med.get("afternoon"))
    n = _safe_float(med.get("night"))
    duration = _safe_int(med.get("duration_days"))
    if m is None or a is None or n is None or duration is None or duration <= 0:
        return None
    if m < 0 or a < 0 or n < 0:
        return None

    dose_unit = _norm_token(med.get("dose_unit"))
    dosage_form = _norm_token(med.get("dosage_form"))

    # Disallow non-countable units/forms
    if dose_unit in NON_COUNTABLE_UNITS:
        return None
    if dosage_form in NON_COUNTABLE_FORMS:
        # allow only if explicitly countable unit overrides and is truly countable (rare) - but instruction says Syr/mL/Drop etc -> null
        return None

    # If unit/form specified, require countable.
    if dose_unit and dose_unit not in COUNTABLE_UNITS:
        # unknown unit - be safe and don't compute
        return None
    if dosage_form and dosage_form not in COUNTABLE_FORMS and dosage_form not in {""}:
        # forms like cream/lotion/solution are non-countable by default
        if dosage_form not in COUNTABLE_FORMS:
            return None

    # Count only when we have a sensible countable context (Tab/Cap/Sachet or empty/tab/cap/sachet)
    # If both empty, we still compute when slots+duration are valid (common for tablet prescriptions).
    try:
        total = (Decimal(str(m)) + Decimal(str(a)) + Decimal(str(n))) * Decimal(str(duration))
    except (InvalidOperation, ValueError):
        return None
    if total < 0:
        return None
    return _decimal_to_number(total)


def enrich_medicine(med: MedicineEntry | dict[str, Any]) -> dict[str, Any]:
    raw = med.model_dump() if isinstance(med, MedicineEntry) else dict(med)
    schedule_compact, schedule_display = compute_schedule_display(raw)
    food_display = compute_food_timing_display(raw.get("food_timing"))
    total_qty = compute_total_qty(raw)
    raw["schedule_compact"] = schedule_compact
    raw["schedule_display"] = schedule_display
    raw["food_timing_display"] = food_display
    raw["total_qty"] = total_qty
    # normalize some string fields
    for k in ["name", "generic", "dosage_form", "strength", "frequency_override", "exact_interval", "dose_unit", "notes"]:
        if k in raw and isinstance(raw[k], str):
            raw[k] = raw[k].strip()
    # duration_days as int when possible
    dur = _safe_int(raw.get("duration_days"))
    if dur is not None:
        raw["duration_days"] = dur
    return raw


def _serve_html(path: Path, label: str) -> FileResponse:
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"{label} not found")
    return FileResponse(path, media_type="text/html")


@app.get("/", include_in_schema=False)
def root():
    return _serve_html(LOGIN_FILE, "Login page")


@app.get("/login", include_in_schema=False)
def login_page():
    return _serve_html(LOGIN_FILE, "Login page")


@app.get("/Finalisedlogin.html", include_in_schema=False)
def finalised_login_page():
    return _serve_html(LOGIN_FILE, "Login page")


@app.get("/clinic", include_in_schema=False)
def clinic_page():
    return _serve_html(CLINIC_FILE, "Clinic workspace")


@app.get("/pharmacy", include_in_schema=False)
def pharmacy_page():
    return _serve_html(PHARMACY_FILE, "Pharmacy workspace")


@app.get("/patient", include_in_schema=False)
def patient_page():
    return _serve_html(PATIENT_FILE, "Patient prescription")


@app.get("/api/health")
def health():
    return {"status": "ok", "service": "nexora-fast-entry-backend"}


@app.get("/health", include_in_schema=False)
def health_alias():
    return health()


@app.get("/api/status")
def status():
    stats = store.stats()
    mode = "turso" if is_turso_configured() else "local_sqlite"
    db_path = "turso(remote)" if is_turso_configured() else str(get_db_path())
    return {
        "status": "ok",
        "mode": mode,
        "local_db_path": db_path,
        "fts5_enabled": store.fts5_enabled,
        **stats,
    }


_CURATED_SOURCE_CACHE = None
_CURATED_RESPONSE_CACHE = None


def _get_curated_response():
    """Build once from LocalStore's in-memory list; rebuild only when that list is replaced."""
    global _CURATED_SOURCE_CACHE, _CURATED_RESPONSE_CACHE
    source = store._load_special_cache()
    if _CURATED_RESPONSE_CACHE is None or _CURATED_SOURCE_CACHE is not source:
        internal = {"_name_match", "_generic_match", "_hay", "_name_norm_raw"}
        items = []
        for row in source:
            if row.get("is_discontinued"):
                continue
            item = {k: v for k, v in dict(row).items() if k not in internal}
            item["usage_count"] = int(item.get("usage_count") or 0)
            items.append(item)
        # Curated endpoint sorted by usage_count DESC, name_norm ASC
        items.sort(key=lambda r: (-int(r.get("usage_count") or 0), str(r.get("name_norm") or ""), str(r.get("name") or "").lower()))
        _CURATED_RESPONSE_CACHE = {"count": len(items), "items": items}
        _CURATED_SOURCE_CACHE = source
    return _CURATED_RESPONSE_CACHE


@app.get("/api/v1/medicines/curated")
def curated_medicines():
    # Zero-query, sub-millisecond read from LocalStore's preloaded curated/custom cache.
    return _get_curated_response()


@app.get("/api/v1/medicines/search")
def search_medicines(
    q: str = Query(default=""),
    limit: int = Query(default=10, ge=1, le=50),
    include_discontinued: bool = Query(default=False),
):
    results = store.search_medicines(q, limit=limit, include_discontinued=include_discontinued)
    return {"query": q, "count": len(results), "results": results}


@app.post("/api/v1/medicines/custom", status_code=201)
def add_custom_medicine(payload: CustomMedicineRequest):
    try:
        med = store.add_custom_medicine(payload.model_dump())
        return {"ok": True, "medicine": med}
    except KeyError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/v1/prescriptions/verify-and-save", status_code=201)
def verify_and_save(payload: PrescriptionVerifyRequest):
    if not payload.confirmed_by_human:
        raise HTTPException(status_code=422, detail="confirmed_by_human must be true before save")
    if not payload.medicines or len(payload.medicines) < 1:
        raise HTTPException(status_code=422, detail="At least one medicine is required")

    enriched_meds = [enrich_medicine(m) for m in payload.medicines]
    # basic sanity: ensure each has name
    for m in enriched_meds:
        if not str(m.get("name") or "").strip():
            raise HTTPException(status_code=422, detail="Each medicine must have a name")

    record = payload.model_dump()
    record["medicines"] = enriched_meds
    record["confirmed_by_human"] = True
    record["clinic_id"] = (record.get("clinic_id") or "CLINIC-01").strip() or "CLINIC-01"
    saved = store.save_prescription(record)
    return {
        "ok": True,
        "rx_code": saved["rx_code"],
        "prescription": saved,
        "display": {
            "medicine_count": len(enriched_meds),
            "medicines": [
                {
                    "name": m.get("name"),
                    "schedule_compact": m.get("schedule_compact"),
                    "schedule_display": m.get("schedule_display"),
                    "food_timing_display": m.get("food_timing_display"),
                    "total_qty": m.get("total_qty"),
                    "dose_unit": m.get("dose_unit"),
                    "duration_days": m.get("duration_days"),
                }
                for m in enriched_meds
            ],
        },
    }


@app.get("/api/v1/prescriptions/lookup/{rx_code}")
def lookup_prescription(rx_code: str, request: Request):
    client_ip = _client_ip(request)
    try:
        canonical = normalize_rx_code(rx_code)
    except ValueError as e:
        allowed, retry_after = store.lookup_rate_limiter.check_and_record(client_ip)
        if not allowed:
            raise HTTPException(status_code=429, detail=f"Too many failed lookups. Try again in {retry_after}s.")
        raise HTTPException(status_code=400, detail=str(e))

    rec = store.get_prescription_by_rx_code(canonical)
    if not rec:
        allowed, retry_after = store.lookup_rate_limiter.check_and_record(client_ip)
        if not allowed:
            raise HTTPException(status_code=429, detail=f"Too many failed lookups. Try again in {retry_after}s.")
        raise HTTPException(status_code=404, detail="Prescription not found")

    # Successful lookup does not count as failed.
    return {"ok": True, "prescription": rec}


@app.post("/api/v1/prescriptions/{rx_code}/dispense")
def dispense_prescription(rx_code: str, payload: DispenseRequest):
    try:
        canonical = normalize_rx_code(rx_code)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    try:
        items = None
        if payload.items is not None:
            items = []
            for it in payload.items:
                item_id = it.resolved_item_id()
                items.append({"item_id": item_id, "qty_dispensed": it.qty_dispensed})
        rec = store.dispense_prescription(
            canonical,
            note=payload.note,
            pharmacist_confirmed=payload.pharmacist_confirmed,
            pharmacy_id=payload.pharmacy_id,
            pharmacy_name=payload.pharmacy_name,
            items=items,
        )
        return {"ok": True, "prescription": rec}
    except LookupError:
        raise HTTPException(status_code=404, detail="Prescription not found")
    except FileExistsError as e:
        raise HTTPException(status_code=409, detail=str(e) or "Prescription already fully dispensed")
    except ValueError as e:
        msg = str(e)
        if "exceeds remaining" in msg.lower() or "already fully dispensed" in msg.lower():
            raise HTTPException(status_code=409, detail=msg)
        raise HTTPException(status_code=400, detail=msg)


@app.get("/api/v1/prescriptions/recent")
def recent_prescriptions(
    q: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    clinic_id: str | None = Query(default=None),
    pharmacy_id: str | None = Query(default=None),
):
    # Strict isolation:
    # - clinic_id => only that clinic's prescriptions
    # - pharmacy_id => only prescriptions dispensed/touched by that pharmacy (no clinic-queue leakage)
    # If neither provided, keep backward-compatible behavior (all recent) for existing tests/tools.
    items = store.list_recent_prescriptions(q=q, limit=limit, clinic_id=clinic_id, pharmacy_id=pharmacy_id)
    return {"count": len(items), "items": items}


@app.get("/api/v1/templates")
def list_templates():
    items = store.list_templates()
    return {"count": len(items), "items": items}


@app.post("/api/v1/templates", status_code=201)
def create_template(payload: TemplatePayload):
    try:
        item = store.create_template({"name": payload.name.strip(), "category": payload.category, "medicines": [enrich_medicine(m) for m in payload.medicines]})
        return {"ok": True, "template": item}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        # unique constraint
        if "UNIQUE" in str(e).upper():
            raise HTTPException(status_code=409, detail="Template name already exists")
        raise


@app.put("/api/v1/templates/{template_id}")
def update_template(template_id: int, payload: TemplateUpdatePayload):
    data = payload.model_dump(exclude_unset=True)
    if "medicines" in data and data["medicines"] is not None:
        data["medicines"] = [enrich_medicine(m) for m in payload.medicines or []]
    try:
        item = store.update_template(template_id, data)
        return {"ok": True, "template": item}
    except LookupError:
        raise HTTPException(status_code=404, detail="Template not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        if "UNIQUE" in str(e).upper():
            raise HTTPException(status_code=409, detail="Template name already exists")
        raise


@app.delete("/api/v1/templates/{template_id}")
def delete_template(template_id: int):
    ok = store.delete_template(template_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Template not found")
    return {"ok": True, "deleted_id": template_id}
