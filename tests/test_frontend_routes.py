import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

# Suppress upstream Starlette/TestClient deprecation warning.
pytestmark = pytest.mark.filterwarnings(
    "ignore:Using .httpx. with .starlette.testclient. is deprecated.*:DeprecationWarning"
)

os.environ.setdefault("TEMP", r"D:\NEXORA_CACHE\temp")
os.environ.setdefault("TMP", r"D:\NEXORA_CACHE\temp")
os.environ.setdefault("TMPDIR", r"D:\NEXORA_CACHE\temp")
tempfile.tempdir = r"D:\NEXORA_CACHE\temp"
Path(r"D:\NEXORA_CACHE\temp").mkdir(parents=True, exist_ok=True)

from app import app
import app as app_module
from local_store import LocalStore

client = TestClient(app)

FRONTEND_DIR = Path(__file__).resolve().parents[1] / "frontend"


ROUTES = {
    "/": FRONTEND_DIR / "nexora_clinical_portal_1.html",
    "/login": FRONTEND_DIR / "nexora_clinical_portal_1.html",
    "/Finalisedlogin.html": FRONTEND_DIR / "nexora_clinical_portal_1.html",
    "/clinic": FRONTEND_DIR / "nexora_clinic_workspace.html",
    "/pharmacy": FRONTEND_DIR / "nexora_pharmacy_dispensing_1.html",
    "/patient": FRONTEND_DIR / "nexora_patient_prescription.html",
}

EVENT_ATTR_RE = re.compile(
    r"\b(onclick|onsubmit|oninput|onchange|onfocus|onkeydown|onmousedown|onblur|onkeyup)\s*=\s*([\"'])(.*?)\2",
    re.S | re.I,
)
BARE_CALL_RE = re.compile(r"(?<![.\w$])([A-Za-z_$][\w$]*)\s*\(")
INLINE_SCRIPT_RE = re.compile(r"<script(?:\s[^>]*)?>(.*?)</script>", re.S | re.I)

ALLOWED_GLOBALS = {
    "alert", "confirm", "console", "decodeURIComponent", "encodeURIComponent",
    "event", "fetch", "window", "document", "localStorage", "sessionStorage",
    "setTimeout", "clearTimeout", "setInterval", "clearInterval", "this",
    "parseInt", "parseFloat", "Number", "String", "Boolean", "Array", "Object",
    "JSON", "Math", "Date", "isNaN", "isFinite", "Promise", "URL", "history",
    "navigator", "Blob", "URLSearchParams",
}


@pytest.fixture()
def isolated_client():
    fd, path = tempfile.mkstemp(prefix="nexora_fe_api_", suffix=".db", dir=r"D:\NEXORA_CACHE\temp")
    os.close(fd)
    p = Path(path)
    for ext in ["", "-wal", "-shm"]:
        try:
            Path(str(p) + ext).unlink(missing_ok=True)
        except Exception:
            pass
    original = app_module.store
    test_store = LocalStore(p)
    app_module.store = test_store
    try:
        yield TestClient(app_module.app), test_store
    finally:
        app_module.store = original
        test_store.close()
        for ext in ["", "-wal", "-shm"]:
            try:
                Path(str(p) + ext).unlink(missing_ok=True)
            except Exception:
                pass


def _inline_scripts(content):
    return "\n".join(INLINE_SCRIPT_RE.findall(content))


def _script_definitions(js):
    defs = set()
    defs.update(re.findall(r"\b(?:async\s+)?function\s*\*?\s*([A-Za-z_$][\w$]*)", js))
    defs.update(re.findall(r"\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=", js))
    defs.update(re.findall(r"\bclass\s+([A-Za-z_$][\w$]*)", js))
    defs.update(re.findall(r"([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?function\b", js))
    defs.update(re.findall(r"([A-Za-z_$][\w$]*)\s*=\s*\([^)]*\)\s*=>", js))
    defs.update(re.findall(r"([A-Za-z_$][\w$]*)\s*=\s*[A-Za-z_$][\w$]*\s*=>", js))
    return defs


def test_frontend_routes_return_200_with_html():
    for route in ROUTES:
        res = client.get(route)
        assert res.status_code == 200, (route, res.status_code)
        assert "text/html" in res.headers.get("content-type", "")
        assert "<!DOCTYPE html>" in res.text


def test_frontend_files_have_no_removed_features():
    forbidden = [
        "qrcode",
        "qrModal",
        "openQrScannerModal",
        "openQrModal",
        "simulateQrScan",
        "scanner-beam",
        "getUserMedia",
        "OCR",
        "ocr",
        "INDIAN_DRUG_MASTER",
        "RX-68AAAC",
        "clinicQueue",
    ]
    for path in ROUTES.values():
        content = path.read_text(encoding="utf-8")
        lower = content.lower()
        for token in forbidden:
            assert token.lower() not in lower, f"{path.name} contains forbidden token: {token}"


def test_frontend_files_wire_real_api_routes():
    expectations = {
        "nexora_clinical_portal_1.html": [
            "/api/v1/prescriptions/lookup/",
            "nexora_session",
            "nexora_patient_rx",
            "/patient?rx=",
        ],
        "nexora_clinic_workspace.html": [
            "/api/v1/medicines/curated",
            "/api/v1/medicines/search",
            "/api/v1/medicines/custom",
            "/api/v1/templates",
            "/api/v1/prescriptions/verify-and-save",
            "/api/v1/prescriptions/recent?limit=50&clinic_id=",
            "escapeHtml",
        ],
        "nexora_pharmacy_dispensing_1.html": [
            "/api/v1/prescriptions/lookup/",
            "/api/v1/prescriptions/",
            "/dispense",
            "/api/v1/prescriptions/recent?limit=100&pharmacy_id=",
            "escapeHtml",
        ],
        "nexora_patient_prescription.html": [
            "/api/v1/prescriptions/lookup/",
            "nexora_patient_rx",
            "downloadPrescriptionSlip",
            "printPrescriptionSlip",
            "escapeHtml",
        ],
    }
    for name, tokens in expectations.items():
        content = (FRONTEND_DIR / name).read_text(encoding="utf-8")
        for token in tokens:
            assert token in content, f"{name} missing required wiring: {token}"


def test_inline_event_handlers_only_call_defined_functions():
    for path in ROUTES.values():
        content = path.read_text(encoding="utf-8")
        defs = _script_definitions(_inline_scripts(content))
        for match in EVENT_ATTR_RE.finditer(content):
            event_name, _, handler = match.groups()
            for fn in BARE_CALL_RE.findall(handler):
                if fn in ALLOWED_GLOBALS:
                    continue
                assert fn in defs, f"{path.name}: {event_name} calls undefined {fn}()"


def test_login_account_helpers_are_defined():
    content = (FRONTEND_DIR / "nexora_clinical_portal_1.html").read_text(encoding="utf-8")
    assert "function loadAccounts()" in content
    assert "function saveAccounts(" in content
    assert "nexora_accounts" in content
    assert "saveAccounts(accountId, record)" in content
    assert "rxCode" not in content


def test_status_and_medicine_search_api():
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "service": "nexora-fast-entry-backend"}

    res = client.get("/api/status")
    assert res.status_code == 200
    assert res.json().get("status") == "ok"

    res = client.get("/api/v1/medicines/search", params={"q": "pan d"})
    assert res.status_code == 200
    assert "results" in res.json()


def test_curated_medicines_endpoint():
    res = client.get("/api/v1/medicines/curated")
    assert res.status_code == 200
    data = res.json()
    items = data["items"]
    assert data["count"] == len(items)
    assert len(items) >= 80, f"expected >= 80 curated medicines, got {len(items)}"

    search_res = client.get("/api/v1/medicines/search", params={"q": "paracetamol", "limit": 1})
    assert search_res.status_code == 200
    search_item = search_res.json()["results"][0]

    required_keys = set(search_item.keys()) - {"_name_match", "_generic_match", "_hay", "_name_norm_raw"}
    for item in items:
        assert required_keys <= set(item.keys()), f"curated item missing keys: {required_keys - set(item.keys())}"
        assert not ({"_name_match", "_generic_match", "_hay", "_name_norm_raw"} & set(item.keys()))
        assert not item.get("is_discontinued")
        assert "usage_count" in item


def test_minimal_clinic_header_upgrade_4():
    content = (FRONTEND_DIR / "nexora_clinic_workspace.html").read_text(encoding="utf-8")
    start = content.find('id="page-workspace"')
    end = content.find('Quick Templates')
    assert start != -1 and end != -1 and end > start
    top = content[start:end]

    # Only Patient Name + Doctor Name inputs in top workspace header area
    assert 'id="patientName"' in top
    assert 'id="doctorName"' in top
    for removed in [
        'id="patientPhone"', 'id="patientAge"', 'id="patientGender"', 'id="patientAddress"',
        'id="adviceInput"', 'id="symptomInput"', 'id="symptomChips"', 'id="symptomSuggestions"',
        'Address &amp; Advice', 'Symptoms / Diagnosis',
    ]:
        assert removed not in top, f"Upgrade 4 violation: {removed} still present in top workspace header"

    # Doctor name remains sticky in localStorage
    assert "localStorage.setItem('nexora_doctor_name'" in content
    assert "localStorage.getItem('nexora_doctor_name'" in content

    # Core composer/save/template controls remain
    for token in ["Quick Templates", "id=\"medNameInput\"", "+ Custom Medicine", "Prescribed Medicines", "Verify &amp; Save"]:
        assert token in content


def test_strict_prefix_search_and_usage_count_bump(isolated_client):
    c, store = isolated_client
    store.add_custom_medicine({"name": "Paracetamol", "generic": "Acetaminophen", "default_form": "Tab", "strengths": ["500 mg"]})
    store.add_custom_medicine({"name": "Pantoprazole", "generic": "Pantoprazole", "default_form": "Tab", "strengths": ["40 mg"]})
    store.add_custom_medicine({"name": "Azithromycin", "generic": "Azithromycin", "default_form": "Tab", "strengths": ["500 mg"]})

    res = c.get("/api/v1/medicines/search", params={"q": "p", "limit": 10})
    assert res.status_code == 200
    names = [r["name"] for r in res.json()["results"]]
    assert names, "expected prefix results"
    assert all(n.lower().startswith("p") for n in names), names
    assert all("azith" not in n.lower() for n in names)

    before = c.get("/api/v1/medicines/search", params={"q": "par", "limit": 10}).json()["results"]
    par_before = next(r for r in before if r["name"].lower().startswith("paracetamol"))
    assert "usage_count" in par_before

    payload = {
        "patient_name": "Usage Bump",
        "doctor_name": "Dr Test",
        "clinic_name": "Clinic A",
        "clinic_id": "CLINIC-A",
        "confirmed_by_human": True,
        "medicines": [
            {"name": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg", "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab", "food_timing": "AF", "duration_days": 5}
        ],
    }
    save = c.post("/api/v1/prescriptions/verify-and-save", json=payload)
    assert save.status_code == 201

    after = c.get("/api/v1/medicines/search", params={"q": "par", "limit": 10}).json()["results"]
    par_after = next(r for r in after if r["name"].lower().startswith("paracetamol"))
    assert int(par_after["usage_count"]) == int(par_before["usage_count"]) + 1


def test_partial_dispense_and_overdispense_409(isolated_client):
    c, _store = isolated_client
    payload = {
        "patient_name": "Partial Patient",
        "doctor_name": "Dr Test",
        "clinic_name": "Clinic A",
        "clinic_id": "CLINIC-A",
        "confirmed_by_human": True,
        "medicines": [
            {"name": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg", "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab", "food_timing": "AF", "duration_days": 5},
            {"name": "Pantoprazole", "dosage_form": "Tab", "strength": "40 mg", "morning": 1, "afternoon": 0, "night": 0, "dose_unit": "tab", "food_timing": "BF", "duration_days": 5},
        ],
    }
    save = c.post("/api/v1/prescriptions/verify-and-save", json=payload)
    assert save.status_code == 201
    rx = save.json()["rx_code"]
    meds = save.json()["prescription"]["medicines"]
    assert meds[0]["prescribed_qty"] == 10
    assert meds[0]["dispensed_qty"] == 0
    assert meds[0]["remaining_qty"] == 10

    partial = c.post(f"/api/v1/prescriptions/{rx}/dispense", json={
        "pharmacist_confirmed": True,
        "pharmacy_id": "PHARMACY-A",
        "pharmacy_name": "MedPlus",
        "items": [{"item_id": meds[0]["id"], "qty_dispensed": 3}],
    })
    assert partial.status_code == 200
    pres = partial.json()["prescription"]
    assert pres["status"] == "PARTIALLY_DISPENSED"
    m0 = next(m for m in pres["medicines"] if m["id"] == meds[0]["id"])
    assert m0["dispensed_qty"] == 3
    assert m0["remaining_qty"] == 7
    assert len(pres["dispense_history"]) == 1
    assert pres["dispense_history"][0]["pharmacy_id"] == "PHARMACY-A"

    over = c.post(f"/api/v1/prescriptions/{rx}/dispense", json={
        "pharmacist_confirmed": True,
        "pharmacy_id": "PHARMACY-A",
        "items": [{"item_id": meds[0]["id"], "qty_dispensed": 999}],
    })
    assert over.status_code == 409
    assert "remaining" in over.json()["detail"].lower()


def test_clinic_and_pharmacy_isolation(isolated_client):
    c, _store = isolated_client
    payload = {
        "patient_name": "Isolation Patient",
        "doctor_name": "Dr Test",
        "clinic_name": "Clinic A",
        "clinic_id": "CLINIC-A",
        "confirmed_by_human": True,
        "medicines": [
            {"name": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg", "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab", "food_timing": "AF", "duration_days": 5},
        ],
    }
    save = c.post("/api/v1/prescriptions/verify-and-save", json=payload)
    assert save.status_code == 201
    rx = save.json()["rx_code"]

    ra = c.get("/api/v1/prescriptions/recent", params={"clinic_id": "CLINIC-A"})
    rb = c.get("/api/v1/prescriptions/recent", params={"clinic_id": "CLINIC-B"})
    assert ra.status_code == 200 and rb.status_code == 200
    assert any(it["rx_code"] == rx for it in ra.json()["items"])
    assert all(it["rx_code"] != rx for it in rb.json()["items"])

    # Before dispense, pharmacy queues should not leak untouched clinic prescription
    p0 = c.get("/api/v1/prescriptions/recent", params={"pharmacy_id": "PHARMACY-A"})
    assert p0.status_code == 200
    assert all(it["rx_code"] != rx for it in p0.json()["items"])

    disp = c.post(f"/api/v1/prescriptions/{rx}/dispense", json={
        "pharmacist_confirmed": True,
        "pharmacy_id": "PHARMACY-A",
        "pharmacy_name": "MedPlus",
    })
    assert disp.status_code == 200

    pa = c.get("/api/v1/prescriptions/recent", params={"pharmacy_id": "PHARMACY-A"})
    pb = c.get("/api/v1/prescriptions/recent", params={"pharmacy_id": "PHARMACY-B"})
    assert pa.status_code == 200 and pb.status_code == 200
    assert any(it["rx_code"] == rx for it in pa.json()["items"])
    assert all(it["rx_code"] != rx for it in pb.json()["items"])


def _extract_js_function(js, name):
    marker = f"function {name}("
    start = js.index(marker)
    brace = js.index("{", start)
    depth = 0
    for i in range(brace, len(js)):
        if js[i] == "{":
            depth += 1
        elif js[i] == "}":
            depth -= 1
            if depth == 0:
                return js[start:i + 1]
    raise AssertionError(f"unclosed function {name}()")


def _pharmacy_js_status(payload):
    content = (FRONTEND_DIR / "nexora_pharmacy_dispensing_1.html").read_text(encoding="utf-8")
    js = _inline_scripts(content)
    parts = [
        _extract_js_function(js, "finiteOr"),
        _extract_js_function(js, "unwrapPrescriptionPayload"),
        _extract_js_function(js, "rxTotals"),
        _extract_js_function(js, "normalizePrescription"),
    ]
    payload_path = Path(r"D:\NEXORA_CACHE\temp\pharmacy_js_payload.json")
    script_path = Path(r"D:\NEXORA_CACHE\temp\pharmacy_js_status.js")
    payload_path.write_text(json.dumps(payload), encoding="utf-8")
    script_path.write_text(
        "const fs = require('fs');\n"
        f"const payload = JSON.parse(fs.readFileSync({json.dumps(str(payload_path))}, 'utf8'));\n"
        + "\n".join(parts)
        + "\nconst rx = normalizePrescription(payload);\n"
        + "const totals = rxTotals(rx);\n"
        + "console.log(JSON.stringify({\n"
        + "  status: rx.status,\n"
        + "  medicineCount: rx.medicines.length,\n"
        + "  prescribed: rx.medicines.map(m => m.prescribed_qty),\n"
        + "  dispensed: rx.medicines.map(m => m.dispensed_qty),\n"
        + "  remaining: rx.medicines.map(m => m.remaining_qty),\n"
        + "  stepperMax: Math.max(0, ...rx.medicines.map(m => finiteOr(m.prescribed_qty, 0))),\n"
        + "  isDone: totals.isDone,\n"
        + "  hasMeds: totals.hasMeds\n"
        + "}));\n",
        encoding="utf-8",
    )
    out = subprocess.run(["node", str(script_path)], capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip().splitlines()[-1])


def test_pharmacy_fresh_rx_not_marked_dispensed(isolated_client):
    c, _store = isolated_client
    content = (FRONTEND_DIR / "nexora_pharmacy_dispensing_1.html").read_text(encoding="utf-8")
    input_tag = re.search(r'<input[^>]*id="rxIdLoadInput"[^>]*>', content, re.S).group(0)
    assert "onkeydown" not in input_tag.lower()
    assert re.search(r'<form[^>]*onsubmit="handleIdLoadSubmit\(event\)"', content, re.S | re.I)

    save = c.post("/api/v1/prescriptions/verify-and-save", json={
        "patient_name": "Fresh Pharmacy Patient",
        "doctor_name": "Dr Test",
        "clinic_name": "Clinic A",
        "clinic_id": "CLINIC-A",
        "confirmed_by_human": True,
        "medicines": [
            {"name": "Paracetamol", "dosage_form": "Tab", "strength": "500 mg",
             "morning": 1, "afternoon": 0, "night": 1, "dose_unit": "tab",
             "food_timing": "AF", "duration_days": 5},
        ],
    })
    assert save.status_code == 201
    rx_code = save.json()["rx_code"]

    fresh = c.get(f"/api/v1/prescriptions/lookup/{rx_code}").json()
    rx = fresh["prescription"]
    assert rx["status"] != "DISPENSED"
    assert len(rx["medicines"]) >= 1
    assert rx["medicines"][0]["prescribed_qty"] == 10
    assert rx["medicines"][0]["dispensed_qty"] == 0
    assert rx["medicines"][0]["remaining_qty"] == 10

    js_fresh = _pharmacy_js_status(fresh)
    assert js_fresh["status"] == "VERIFIED"
    assert js_fresh["medicineCount"] == len(rx["medicines"])
    assert js_fresh["prescribed"] == [10]
    assert js_fresh["dispensed"] == [0]
    assert js_fresh["remaining"] == [10]
    assert js_fresh["stepperMax"] == 10
    assert js_fresh["hasMeds"] is True
    assert js_fresh["isDone"] is False

    item_id = rx["medicines"][0]["id"]
    partial = c.post(f"/api/v1/prescriptions/{rx_code}/dispense", json={
        "pharmacist_confirmed": True,
        "pharmacy_id": "PHARMACY-A",
        "pharmacy_name": "MedPlus",
        "items": [{"item_id": item_id, "qty_dispensed": 4}],
    })
    assert partial.status_code == 200
    partial_json = c.get(f"/api/v1/prescriptions/lookup/{rx_code}").json()
    assert partial_json["prescription"]["status"] == "PARTIALLY_DISPENSED"
    js_partial = _pharmacy_js_status(partial_json)
    assert js_partial["status"] == "PARTIALLY_DISPENSED"
    assert js_partial["remaining"] == [6]
    assert js_partial["isDone"] is False

    final = c.post(f"/api/v1/prescriptions/{rx_code}/dispense", json={
        "pharmacist_confirmed": True,
        "pharmacy_id": "PHARMACY-A",
        "pharmacy_name": "MedPlus",
        "items": [{"item_id": item_id, "qty_dispensed": 6}],
    })
    assert final.status_code == 200
    final_json = c.get(f"/api/v1/prescriptions/lookup/{rx_code}").json()
    assert final_json["prescription"]["status"] == "DISPENSED"
    js_final = _pharmacy_js_status(final_json)
    assert js_final["status"] == "DISPENSED"
    assert js_final["remaining"] == [0]
    assert js_final["isDone"] is True
