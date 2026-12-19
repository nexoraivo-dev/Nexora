from __future__ import annotations

import csv
import json
import os
import re
import sqlite3
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

# Suppress upstream Starlette/TestClient deprecation warning (project constraint: keep deps minimal).
pytestmark = pytest.mark.filterwarnings("ignore:Using .httpx. with .starlette.testclient. is deprecated.*:DeprecationWarning")

# Ensure temp is on D: cache for this test process
os.environ.setdefault("TEMP", r"D:\NEXORA_CACHE\temp")
os.environ.setdefault("TMP", r"D:\NEXORA_CACHE\temp")
os.environ.setdefault("TMPDIR", r"D:\NEXORA_CACHE\temp")
tempfile.tempdir = r"D:\NEXORA_CACHE\temp"
Path(r"D:\NEXORA_CACHE\temp").mkdir(parents=True, exist_ok=True)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CURATED_PATH = PROJECT_ROOT / "curated_medicines.json"

from local_store import LocalStore, generate_rx_code, normalize_rx_code  # noqa: E402
import app as app_module  # noqa: E402


@pytest.fixture()
def temp_db_path():
    fd, path = tempfile.mkstemp(prefix="nexora_test_", suffix=".db", dir=r"D:\NEXORA_CACHE\temp")
    os.close(fd)
    p = Path(path)
    if p.exists():
        p.unlink()
    yield p
    # cleanup
    for ext in ["", "-wal", "-shm"]:
        try:
            Path(str(p) + ext).unlink(missing_ok=True)
        except Exception:
            pass


@pytest.fixture()
def store(temp_db_path):
    s = LocalStore(temp_db_path)
    yield s
    s.close()


@pytest.fixture()
def fixture_csv_path():
    fd, path = tempfile.mkstemp(prefix="nexora_fixture_", suffix=".csv", dir=r"D:\NEXORA_CACHE\temp")
    os.close(fd)
    p = Path(path)
    rows = [
        {
            "id": "1",
            "name": "Augmentin 625 Duo Tablet",
            "price(₹)": "223.42",
            "Is_discontinued": "FALSE",
            "manufacturer_name": "Glaxo SmithKline Pharmaceuticals Ltd",
            "type": "allopathy",
            "pack_size_label": "strip of 10 tablets",
            "short_composition1": "Amoxycillin (500mg)",
            "short_composition2": "Clavulanic Acid (125mg)",
        },
        {
            "id": "2",
            "name": "Azithral 500 Tablet",
            "price(₹)": "132.36",
            "Is_discontinued": "FALSE",
            "manufacturer_name": "Alembic Pharmaceuticals Ltd",
            "type": "allopathy",
            "pack_size_label": "strip of 5 tablets",
            "short_composition1": "Azithromycin (500mg)",
            "short_composition2": "",
        },
        {
            "id": "3",
            "name": "Ascoril LS Syrup",
            "price(₹)": "118.0",
            "Is_discontinued": "FALSE",
            "manufacturer_name": "Glenmark Pharmaceuticals Ltd",
            "type": "allopathy",
            "pack_size_label": "bottle of 100 ml Syrup",
            "short_composition1": "Ambroxol (30mg/5ml)",
            "short_composition2": "Levosalbutamol (1mg/5ml)",
        },
        {
            "id": "4",
            "name": "Allegra 120mg Tablet",
            "price(₹)": "218.81",
            "Is_discontinued": "FALSE",
            "manufacturer_name": "Sanofi India Ltd",
            "type": "allopathy",
            "pack_size_label": "strip of 10 tablets",
            "short_composition1": "Fexofenadine (120mg)",
            "short_composition2": "",
        },
        {
            "id": "5",
            "name": "OldDrug 10mg Tablet",
            "price(₹)": "10.00",
            "Is_discontinued": "TRUE",
            "manufacturer_name": "Old Pharma",
            "type": "allopathy",
            "pack_size_label": "strip of 10 tablets",
            "short_composition1": "Oldmol (10mg)",
            "short_composition2": "",
        },
        {
            "id": "6",
            "name": "Augmentin 625 Duo Tablet",  # duplicate name/external id different scenario handled by id uniqueness
            "price(₹)": "223.42",
            "Is_discontinued": "FALSE",
            "manufacturer_name": "Glaxo SmithKline Pharmaceuticals Ltd",
            "type": "allopathy",
            "pack_size_label": "strip of 10 tablets",
            "short_composition1": "Amoxycillin  (500mg)",
            "short_composition2": "Clavulanic Acid (125mg)",
        },
    ]
    # give duplicate a different id to ensure idempotent by external_id; but also keep first as canonical
    rows[5]["id"] = "1"  # same external_id => upsert/idempotent
    with p.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        for r in rows:
            w.writerow(r)
    yield p
    try:
        p.unlink(missing_ok=True)
    except Exception:
        pass


def test_curated_medicines_have_valid_form_and_strengths():
    data = json.loads(CURATED_PATH.read_text(encoding="utf-8"))
    assert len(data) >= 80
    allowed_forms = {"Tab", "Cap", "Syr", "Susp", "Inj", "Drop", "Oint", "Gel", "Sachet", "Inh", "Powder", "Cream", "Lotion", "Solution", "Soap"}
    names = set()
    for item in data:
        name = (item.get("name") or "").strip()
        assert name, f"Missing name: {item}"
        assert name.lower() not in names, f"Duplicate curated name: {name}"
        names.add(name.lower())
        assert item.get("default_form") in allowed_forms, f"Invalid default_form for {name}"
        strengths = item.get("strengths")
        assert isinstance(strengths, list) and len(strengths) > 0, f"Empty strengths for {name}"
        assert all(isinstance(s, str) and s.strip() for s in strengths), f"Invalid strengths for {name}"


def test_csv_import_parses_and_is_idempotent(store: LocalStore, fixture_csv_path: Path):
    from import_indian_catalog import import_csv

    # also sync curated to ensure FTS works in mixed catalog
    n_cur = store.sync_curated_medicines(CURATED_PATH)
    assert n_cur >= 80

    res1 = import_csv(store, fixture_csv_path)
    assert res1["csv_rows_seen"] == 6
    # discontinued row seen
    assert res1["discontinued_rows_seen"] == 1

    store.rebuild_fts_indexes()
    stats1 = store.stats()
    assert stats1["catalog_total_count"] >= 80 + 4  # 4 active unique + 1 discontinued unique from fixture
    assert stats1["curated_count"] >= 80

    # Check Augmentin parsed
    hits = store.search_medicines("Augmentin 625", limit=10, include_discontinued=True)
    aug = next((h for h in hits if "Augmentin 625" in h["name"]), None)
    assert aug is not None
    assert aug["default_form"] == "Tab"
    assert aug["generic"] == "Amoxycillin + Clavulanic Acid"
    assert "500 mg + 125 mg" in aug["strengths"]
    assert aug["is_discontinued"] is False

    # discontinued hidden by default
    hidden = store.search_medicines("OldDrug", limit=10, include_discontinued=False)
    assert all("OldDrug" not in h["name"] for h in hidden)
    shown = store.search_medicines("OldDrug", limit=10, include_discontinued=True)
    assert any("OldDrug" in h["name"] for h in shown)

    # idempotent re-import
    res2 = import_csv(store, fixture_csv_path)
    store.rebuild_fts_indexes()
    stats2 = store.stats()
    assert stats2["catalog_total_count"] == stats1["catalog_total_count"]
    assert res2["rows_upserted"] >= 1
def test_hybrid_search_and_custom_medicine(store: LocalStore, fixture_csv_path: Path):
    from import_indian_catalog import import_csv
    store.sync_curated_medicines(CURATED_PATH)
    import_csv(store, fixture_csv_path)
    store.rebuild_fts_indexes()

    # "par" ranks Paracetamol #1 with strengths
    res = store.search_medicines("par", limit=10)
    assert len(res) >= 1
    assert res[0]["name"].lower() == "paracetamol"
    assert "500 mg" in res[0]["strengths"]
    assert "650 mg" in res[0]["strengths"]

    # "aug" finds Augmentin
    res_aug = store.search_medicines("aug", limit=10)
    assert any("augmentin" in r["name"].lower() for r in res_aug)

    # "azith" finds Azithromycin / Azithral
    res_az = store.search_medicines("azith", limit=10)
    assert any("azith" in (r["name"] + " " + (r.get("generic") or "")).lower() for r in res_az)

    # fuzzy typo "paracetmol"
    res_typo = store.search_medicines("paracetmol", limit=10)
    assert any(r["name"].lower() == "paracetamol" for r in res_typo)

    # prefix stripping "Tab. Paracetamol"
    res_pref = store.search_medicines("Tab. Paracetamol", limit=10)
    assert any(r["name"].lower() == "paracetamol" for r in res_pref)

    # custom medicine becomes immediately searchable
    created = store.add_custom_medicine({
        "name": "Zyloprim Test",
        "generic": "Allopurinol",
        "category": "Gout",
        "default_form": "Tab",
        "strengths": ["100 mg"]
    })
    assert created["id"] > 0
    res_custom = store.search_medicines("zyloprim", limit=10)
    assert any(r["name"] == "Zyloprim Test" for r in res_custom)

    # FTS5 special chars should not crash
    for q in ['"', "par*", "pan-", "(", ")", "par:", "' OR 1=1 --", "***", "pan+d"]:
        out = store.search_medicines(q, limit=10)
        assert isinstance(out, list)


def test_rx_code_generation_and_normalization():
    codes = set()
    for _ in range(200):
        c = generate_rx_code()
        assert re.fullmatch(r"NX-[0-9A-HJKMNP-TV-Z]{6}", c)
        assert not any(ch in c for ch in "ILOU")
        codes.add(c)
    assert len(codes) == 200

    # normalization cases
    assert normalize_rx_code("nx-abc234") == "NX-ABC234"
    assert normalize_rx_code("NX ABC234") == "NX-ABC234"
    assert normalize_rx_code("abc234") == "NX-ABC234"
    # I/L -> 1, O -> 0
    assert normalize_rx_code("NX-A1C2O3") == "NX-A1C203"  # O->0
    assert normalize_rx_code("NX-AIC2L3") == "NX-A1C213"  # I->1, L->1

    with pytest.raises(ValueError):
        normalize_rx_code("NX-TOO-SHORT")
    with pytest.raises(ValueError):
        normalize_rx_code("BAD!CODE")


def test_total_qty_decimal_rules():
    from app import compute_total_qty

    assert compute_total_qty({"morning": 1, "afternoon": 0, "night": 1, "duration_days": 5, "dose_unit": "tab", "dosage_form": "Tab"}) == 10
    assert compute_total_qty({"morning": 0.5, "afternoon": 0, "night": 0.5, "duration_days": 10, "dose_unit": "tab", "dosage_form": "Tab"}) == 10
    assert compute_total_qty({"morning": 0.5, "afternoon": 0, "night": 0, "duration_days": 5, "dose_unit": "cap", "dosage_form": "Cap"}) == 2.5
    assert compute_total_qty({"morning": 1, "afternoon": 1, "night": 1, "duration_days": 5, "frequency_override": "SOS", "dose_unit": "tab", "dosage_form": "Tab"}) is None
    assert compute_total_qty({"morning": 5, "afternoon": 5, "night": 5, "duration_days": 5, "dose_unit": "mL", "dosage_form": "Syr"}) is None
    assert compute_total_qty({"morning": 2, "afternoon": 2, "night": 2, "duration_days": 5, "dose_unit": "drops", "dosage_form": "Drop"}) is None
    # non-countable injection
    assert compute_total_qty({"morning": 1, "afternoon": 0, "night": 0, "duration_days": 3, "dose_unit": "units", "dosage_form": "Inj"}) is None


def test_verify_save_lookup_dispense_and_rate_limit(temp_db_path: Path):
    # Use isolated store in the app module
    original_store = app_module.store
    test_store = LocalStore(temp_db_path)
    app_module.store = test_store
    try:
        client = TestClient(app_module.app)

        # seed minimal catalog/template data not required, but ensure endpoints work
        assert client.get("/api/health").status_code == 200
        status = client.get("/api/status").json()
        assert status["fts5_enabled"] in (True, False)

        bad_payload = {
            "patient_name": "Test Patient",
            "confirmed_by_human": False,
            "medicines": [{"name": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg", "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab", "duration_days": 5, "food_timing": "AF"}],
        }
        r = client.post("/api/v1/prescriptions/verify-and-save", json=bad_payload)
        assert r.status_code == 422

        bad_payload2 = {"patient_name": "Test", "confirmed_by_human": True, "medicines": []}
        r = client.post("/api/v1/prescriptions/verify-and-save", json=bad_payload2)
        assert r.status_code == 422

        good_payload = {
            "patient_name": "Ravi Kumar",
            "patient_phone": "9999999999",
            "age": 30,
            "gender": "M",
            "doctor_name": "Dr. Test",
            "diagnosis": "Fever",
            "advice": "Rest",
            "confirmed_by_human": True,
            "medicines": [
                {"name": "Paracetamol", "generic": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg", "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab", "food_timing": "AF", "duration_days": 5, "notes": "after food"},
                {"name": "Cough Syrup", "generic": "Ambroxol", "dosage_form": "Syr", "strength": "30 mg/5 mL", "morning": 5, "afternoon": 5, "night": 5, "dose_unit": "mL", "food_timing": "AF", "duration_days": 5},
            ],
        }
        r = client.post("/api/v1/prescriptions/verify-and-save", json=good_payload)
        assert r.status_code == 201
        body = r.json()
        rx_code = body["rx_code"]
        assert re.fullmatch(r"NX-[0-9A-HJKMNP-TV-Z]{6}", rx_code)
        meds = body["prescription"]["medicines"]
        assert meds[0]["schedule_compact"] == "1-0-1"
        assert "Morning: 1" in meds[0]["schedule_display"]
        assert meds[0]["food_timing_display"] == "After Food"
        assert meds[0]["total_qty"] == 10
        assert meds[1]["total_qty"] is None  # syrup/mL

        # lookup (case/hyphen tolerant)
        lookup_code = rx_code.lower().replace("-", " ")
        r2 = client.get(f"/api/v1/prescriptions/lookup/{lookup_code}")
        assert r2.status_code == 200
        assert r2.json()["prescription"]["rx_code"] == rx_code

        # I/L/O tolerant lookup simulation (construct an equivalent by mapping back not possible; test normalizer directly and also a fake invalid)
        # We can at least confirm normalizer behavior via endpoint using O/0 and I/1 variants on a synthetic code.
        # Create a synthetic direct DB row to test endpoint normalization path robustly.
        synth_code = "NX-A1C2D3"
        with test_store._cursor() as cur:
            cur.execute("""INSERT OR REPLACE INTO prescriptions (rx_code, patient_name, patient_phone, patient_address, age, gender, doctor_name, clinic_name, rx_date, diagnosis, advice, medicines_json, status, confirmed_by_human, confirmed_at, dispensed_at, dispensed_note, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'VERIFIED', 1, ?, NULL, NULL, ?)""",
                (synth_code, "Synth", None, None, None, None, None, None, None, None, None, "[]", "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00"))
        r3 = client.get("/api/v1/prescriptions/lookup/nx-aic2o3")  # I->1, O->0 => A1C203 but not same; use exact mapped variant
        # That should normalize to NX-A1C203 which doesn't exist; ensure 404 not 400
        assert r3.status_code == 404
        r3b = client.get("/api/v1/prescriptions/lookup/nx-a1c2d3")
        assert r3b.status_code == 200

        # dispense
        r4 = client.post(f"/api/v1/prescriptions/{rx_code}/dispense", json={"note": "Given to patient", "pharmacist_confirmed": True})
        assert r4.status_code == 200
        disp = r4.json()["prescription"]
        assert disp["status"] == "DISPENSED"
        assert disp["dispensed_at"] is not None
        assert "Pharmacist confirmed" in (disp.get("dispensed_note") or "")

        # duplicate dispense 409
        r5 = client.post(f"/api/v1/prescriptions/{rx_code}/dispense", json={"note": "again"})
        assert r5.status_code == 409

        # rate limit: >20 failed/invalid/not-found lookups per 60s -> 429
        test_store.lookup_rate_limiter.reset()
        last_status = None
        for i in range(25):
            resp = client.get("/api/v1/prescriptions/lookup/NX-ZZZZZZ")  # valid format but not found
            last_status = resp.status_code
            if last_status == 429:
                break
        assert last_status == 429
    finally:
        app_module.store = original_store
        test_store.close()


def test_templates_seed_and_crud_and_recent_search(temp_db_path: Path):
    original_store = app_module.store
    test_store = LocalStore(temp_db_path)
    app_module.store = test_store
    try:
        client = TestClient(app_module.app)

        # seeding (5 starters)
        r = client.get("/api/v1/templates")
        assert r.status_code == 200
        items = r.json()["items"]
        assert len(items) == 5
        names = {i["name"] for i in items}
        assert "Viral Fever" in names
        assert "Acute Gastroenteritis" in names

        # idempotent seeding on new store instance check
        test_store2 = LocalStore(temp_db_path)
        try:
            assert test_store2.stats()["templates_count"] == 5
        finally:
            test_store2.close()

        # create
        r = client.post("/api/v1/templates", json={"name": "UTI Simple", "category": "Infection", "medicines": [{"name": "Ciprofloxacin", "strength": "500 mg", "morning": 1, "night": 1, "duration_days": 5, "dose_unit": "tab", "dosage_form": "Tab"}]})
        assert r.status_code == 201
        tid = r.json()["template"]["id"]

        # update
        r = client.put(f"/api/v1/templates/{tid}", json={"category": "UTI"})
        assert r.status_code == 200
        assert r.json()["template"]["category"] == "UTI"

        # recent search after saving prescriptions
        payload = {"patient_name": "Search Me", "patient_phone": "12345", "confirmed_by_human": True, "medicines": [{"name": "Paracetamol", "morning":1,"afternoon":0,"night":1,"duration_days":3,"dose_unit":"tab","dosage_form":"Tab"}]}
        r = client.post("/api/v1/prescriptions/verify-and-save", json=payload)
        assert r.status_code == 201
        rx = r.json()["rx_code"]
        recent = client.get("/api/v1/prescriptions/recent?q=Search").json()
        assert recent["count"] >= 1
        assert any("Search Me" == (it.get("patient_name")) for it in recent["items"])
        recent2 = client.get(f"/api/v1/prescriptions/recent?q={rx[:5]}")
        assert recent2.status_code == 200

        # delete
        r = client.delete(f"/api/v1/templates/{tid}")
        assert r.status_code == 200
        r = client.delete(f"/api/v1/templates/{tid}")
        assert r.status_code == 404
    finally:
        app_module.store = original_store
        test_store.close()
