from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

from config import DB_PATH, ensure_d_drive_temp
from local_store import LocalStore, normalize_name

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_CSV_PATH = Path(r"D:\NEXORA_CACHE\datasets\indian_medicine_data.csv")
CURATED_PATH = PROJECT_ROOT / "curated_medicines.json"

# Match parenthesized strengths like (500mg), (125 mg), (100 mg/5ml), (1.5g), (60Million spores)
STRENGTH_PAREN_RE = re.compile(
    r"\(([^()]*?(?:\d[\d\./]*)\s*(?:mcg|mg|g|kg|ml|iu|%|million spores|million|lakh|units|unit|iu/ml|mcg/ml|mg/ml|g/ml|w/v|v/v|w/w)[^()]*)\)",
    re.IGNORECASE,
)
# Fallback strength in name like 500mg, 650 mg, 100mg/5ml, 1% etc.
STRENGTH_FALLBACK_RE = re.compile(
    r"(?<![A-Za-z])(\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|iu|%)\s*(?:/\s*\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|l)?)?(?:\s*\+\s*\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|iu|%)\s*(?:/\s*\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|l)?)?)*)",
    re.IGNORECASE,
)

FORM_RULES: list[tuple[str, re.Pattern[str]]] = [
    ("Tab", re.compile(r"\b(tablet|tab\.?|tabs)\b", re.IGNORECASE)),
    ("Cap", re.compile(r"\b(capsule|cap\.?|caps)\b", re.IGNORECASE)),
    ("Syr", re.compile(r"\b(syrup|syr\.?)\b", re.IGNORECASE)),
    ("Susp", re.compile(r"\b(suspension|susp\.?)\b", re.IGNORECASE)),
    ("Inj", re.compile(r"\b(injection|inj\.?|vial|ampoule|infusion)\b", re.IGNORECASE)),
    ("Drop", re.compile(r"\b(drops?|drop)\b", re.IGNORECASE)),
    ("Oint", re.compile(r"\b(ointment|oint\.?)\b", re.IGNORECASE)),
    ("Gel", re.compile(r"\b(gel)\b", re.IGNORECASE)),
    ("Cream", re.compile(r"\b(cream)\b", re.IGNORECASE)),
    ("Lotion", re.compile(r"\b(lotion)\b", re.IGNORECASE)),
    ("Sachet", re.compile(r"\b(sachet|granules|powder for oral)\b", re.IGNORECASE)),
    ("Inh", re.compile(r"\b(inhaler|inhalation|respules?|rotacap|mdi|dpi)\b", re.IGNORECASE)),
    ("Powder", re.compile(r"\b(powder)\b", re.IGNORECASE)),
    ("Soap", re.compile(r"\b(soap)\b", re.IGNORECASE)),
    ("Solution", re.compile(r"\b(solution)\b", re.IGNORECASE)),
]


def normalize_space(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "").strip())


def clean_strength_token(token: str) -> str:
    s = normalize_space(token)
    # normalize mg/ml spacing/case lightly
    s = s.replace("Mg", "mg").replace("MG", "mg").replace("Ml", "mL").replace("ML", "mL").replace("mL", "mL").replace("ml", "mL")
    s = s.replace("Gm", "g").replace("GM", "g").replace("gm", "g")
    s = s.replace("Mcg", "mcg").replace("MCG", "mcg")
    s = s.replace("Iu", "IU").replace("iU", "IU")
    s = re.sub(r"\s*/\s*", "/", s)
    s = re.sub(r"\s*\+\s*", " + ", s)
    s = re.sub(r"(\d)\s*(mg|mcg|g|mL|IU|%)", r"\1 \2", s, flags=re.IGNORECASE)
    # fix mL again after spacing
    s = s.replace("ml", "mL").replace("Ml", "mL")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def extract_strengths_from_compositions(*parts: str | None) -> list[str]:
    strengths: list[str] = []
    for part in parts:
        text = normalize_space(part)
        if not text:
            continue
        for m in STRENGTH_PAREN_RE.finditer(text):
            token = clean_strength_token(m.group(1))
            if token and token not in strengths:
                strengths.append(token)
    # If multiple components (common in combos), join into single display strength when they appear in separate comp fields.
    non_empty_parts = [normalize_space(p) for p in parts if normalize_space(p)]
    if len(non_empty_parts) >= 2:
        part_strengths: list[str] = []
        for part in non_empty_parts:
            found = STRENGTH_PAREN_RE.findall(part)
            if found:
                part_strengths.append(clean_strength_token(found[0]))
        if len(part_strengths) >= 2:
            joined = " + ".join(part_strengths)
            if joined not in strengths:
                strengths.insert(0, joined)
    return strengths


def extract_strengths_fallback(name: str) -> list[str]:
    text = normalize_space(name)
    # avoid capturing pack-size-ish fragments poorly; this is a best-effort fallback
    matches = [clean_strength_token(m.group(1)) for m in STRENGTH_FALLBACK_RE.finditer(text)]
    out: list[str] = []
    for m in matches:
        # skip tiny meaningless captures
        if m and m not in out:
            out.append(m)
    # Prefer the last meaningful match group in names like '... 500mg + 125mg Tablet'
    if len(out) >= 2 and "+" in text:
        # try to capture combo around plus
        combo = re.search(r"(\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|iu|%)\s*\+\s*\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|iu|%)(?:\s*/\s*\d+(?:\.\d+)?\s*(?:mcg|mg|g|ml|l))?)", text, re.IGNORECASE)
        if combo:
            c = clean_strength_token(combo.group(1))
            if c in out:
                out.remove(c)
            out.insert(0, c)
    return out[:3]


def strip_strength_parentheses(text: str) -> str:
    # Remove parenthesized strength fragments, keep other parens if any remain meaningful.
    def repl(m: re.Match[str]) -> str:
        inner = m.group(1)
        if re.search(r"\d", inner) and re.search(r"mcg|mg|g|ml|iu|%|million|unit|spore", inner, re.IGNORECASE):
            return ""
        return m.group(0)
    cleaned = re.sub(r"\(([^()]*)\)", repl, text)
    cleaned = normalize_space(cleaned.replace("  ", " "))
    return cleaned.strip(" +-")


def parse_composition(*parts: str | None) -> tuple[str | None, str | None, list[str]]:
    raw_parts = [normalize_space(p) for p in parts if normalize_space(p)]
    composition_raw = " + ".join(raw_parts) if raw_parts else None
    generic_parts: list[str] = []
    for p in raw_parts:
        g = strip_strength_parentheses(p)
        if g:
            generic_parts.append(g)
    generic = " + ".join(generic_parts) if generic_parts else (composition_raw or None)
    strengths = extract_strengths_from_compositions(*raw_parts)
    return composition_raw, generic, strengths


def infer_form(name: str, pack_size_label: str | None, med_type: str | None = None) -> str | None:
    hay = " ".join([normalize_space(name), normalize_space(pack_size_label), normalize_space(med_type)]).lower()
    for form, rx in FORM_RULES:
        if rx.search(hay):
            return form
    return None


def parse_boolish(value: str | None) -> int:
    v = normalize_space(value).lower()
    return 1 if v in {"1", "true", "yes", "y"} else 0


def parse_price(value: str | None) -> float | None:
    v = normalize_space(value)
    if not v:
        return None
    v = v.replace(",", "")
    m = re.search(r"-?\d+(?:\.\d+)?", v)
    if not m:
        return None
    try:
        return float(m.group(0))
    except Exception:
        return None


def row_to_medicine(row: dict[str, str]) -> dict[str, Any] | None:
    name = normalize_space(row.get("name"))
    if not name:
        return None
    composition_raw, generic, strengths = parse_composition(row.get("short_composition1"), row.get("short_composition2"))
    if not strengths:
        strengths = extract_strengths_fallback(name)
    pack = normalize_space(row.get("pack_size_label")) or None
    med_type = normalize_space(row.get("type")) or None
    form = infer_form(name, pack, med_type)
    return {
        "source": "indian_csv",
        "external_id": normalize_space(row.get("id")) or None,
        "name": name,
        "generic": generic,
        "category": med_type,
        "manufacturer": normalize_space(row.get("manufacturer_name")) or None,
        "med_type": med_type,
        "pack_size_label": pack,
        "default_form": form,
        "strengths_json": strengths,
        "composition_raw": composition_raw,
        "price_inr": parse_price(row.get("price(₹)") or row.get("price") or row.get("price_inr")),
        "is_discontinued": parse_boolish(row.get("Is_discontinued")),
    }


def import_csv(store: LocalStore, csv_path: Path, batch_size: int = 5000) -> dict[str, Any]:
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    total = 0
    inserted = 0
    discontinued = 0
    batch: list[dict[str, Any]] = []

    # utf-8-sig handles BOM
    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for raw in reader:
            total += 1
            med = row_to_medicine(raw)  # type: ignore[arg-type]
            if not med:
                continue
            if med["is_discontinued"]:
                discontinued += 1
            batch.append(med)
            if len(batch) >= batch_size:
                store.bulk_upsert_medicines(batch)
                inserted += len(batch)
                batch.clear()
                if inserted % 25000 == 0:
                    print(f"  imported {inserted} rows...")
        if batch:
            store.bulk_upsert_medicines(batch)
            inserted += len(batch)

    return {"csv_rows_seen": total, "rows_upserted": inserted, "discontinued_rows_seen": discontinued}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Import Indian medicine CSV and curated generics into NEXORA local DB.")
    parser.add_argument("--csv", default=str(DEFAULT_CSV_PATH), help="Path to indian_medicine_data.csv")
    parser.add_argument("--db", default=str(DB_PATH), help="Path to SQLite DB")
    parser.add_argument("--curated", default=str(CURATED_PATH), help="Path to curated_medicines.json")
    parser.add_argument("--skip-csv", action="store_true", help="Only sync curated medicines")
    parser.add_argument("--batch-size", type=int, default=5000)
    args = parser.parse_args(argv)

    ensure_d_drive_temp()
    csv_path = Path(args.csv)
    db_path = Path(args.db)
    curated_path = Path(args.curated)

    print(f"DB: {db_path}")
    print(f"CSV: {csv_path}")
    print(f"Curated: {curated_path}")

    store = LocalStore(db_path)
    start = time.time()
    try:
        curated_count = store.sync_curated_medicines(curated_path)
        print(f"Curated synced: {curated_count}")

        csv_result = None
        if args.skip_csv:
            print("Skipping CSV import (--skip-csv).")
        elif not csv_path.exists():
            print(f"WARNING: CSV not found at {csv_path}. Skipping CSV import.")
            print("Manual download command:")
            print('  Invoke-WebRequest -Uri "https://raw.githubusercontent.com/junioralive/Indian-Medicine-Dataset/main/DATA/indian_medicine_data.csv" -OutFile "D:\\NEXORA_CACHE\\datasets\\indian_medicine_data.csv"')
        else:
            csv_result = import_csv(store, csv_path, batch_size=args.batch_size)
            print(f"CSV import: {csv_result}")

        print("Rebuilding FTS indexes...")
        store.rebuild_fts_indexes()

        stats = store.stats()
        elapsed = time.time() - start
        db_size_mb = (db_path.stat().st_size / (1024 * 1024)) if db_path.exists() else 0.0
        print("---")
        print(f"Total catalog: {stats['catalog_total_count']}")
        print(f"Active catalog: {stats['catalog_active_count']}")
        print(f"Discontinued catalog: {stats['catalog_total_count'] - stats['catalog_active_count']}")
        print(f"Curated: {stats['curated_count']}")
        print(f"Custom: {stats['custom_medicines_count']}")
        print(f"Templates: {stats['templates_count']}")
        print(f"DB size (MB): {db_size_mb:.2f}")
        print(f"Import/sync time (s): {elapsed:.2f}")
        if csv_result:
            print(f"CSV rows seen: {csv_result['csv_rows_seen']}")
            print(f"Discontinued rows seen in CSV: {csv_result['discontinued_rows_seen']}")
    finally:
        store.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
