"""Scan all pipeline outputs for leaked raw identifiers.
Usage: python scan_leaks.py --data FOLDER [--out out]"""
import argparse, csv, re
from pathlib import Path
import duckdb

ID_COLS = ["Id", "SSN", "DRIVERS", "PASSPORT", "ADDRESS"]
NAME_COLS = ["FIRST", "LAST", "MAIDEN"]
MIN_LEN = 4

def load_identifiers(data_dir):
    ids = {c: set() for c in ID_COLS}
    names = {c: set() for c in NAME_COLS}
    with open(data_dir / "patients.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            for c in ID_COLS:
                v = (row.get(c) or "").strip()
                if len(v) >= MIN_LEN:
                    ids[c].add(v)
            for c in NAME_COLS:
                v = (row.get(c) or "").strip()
                if len(v) >= MIN_LEN:
                    names[c].add(v)
    return ids, names

def scan(data_dir, out_dir):
    data_dir, out_dir = Path(data_dir), Path(out_dir)
    ids, names = load_identifiers(data_dir)
    all_id_values = set().union(*ids.values())
    all_name_values = set().union(*names.values())
    findings = []

    # 1. Scan every column of every table in clinical.duckdb
    db_path = out_dir / "clinical.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as db:
        tables = [r[0] for r in db.execute("SHOW TABLES").fetchall()]
        for table in tables:
            cols = [r[0] for r in db.execute(f"DESCRIBE {table}").fetchall()]
            for col in cols:
                values = {
                    str(v)
                    for (v,) in db.execute(f"SELECT DISTINCT CAST({col} AS VARCHAR) FROM {table} WHERE {col} IS NOT NULL").fetchall()
                }
                id_hits = len(values & all_id_values)
                if id_hits:
                    findings.append((f"clinical.duckdb:{table}.{col}", "id/address", id_hits))
                name_hits = len(values & all_name_values)
                if name_hits:
                    findings.append((f"clinical.duckdb:{table}.{col}", "name", name_hits))

    # 2. Scan text artifacts (rejects.csv, report.txt) for exact tokens/substrings
    for fname in ("rejects.csv", "report.txt"):
        fpath = out_dir / fname
        if not fpath.exists():
            continue
        text = fpath.read_text(encoding="utf-8", errors="replace")
        tokens = set(re.findall(r"[A-Za-z0-9\-]+", text))
        id_token_hits = sum(1 for v in all_id_values if v in text)
        name_token_hits = len(tokens & all_name_values)
        if id_token_hits:
            findings.append((fname, "id/address", id_token_hits))
        if name_token_hits:
            findings.append((fname, "name", name_token_hits))

    return findings

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--out", default=Path("out"), type=Path)
    args = parser.parse_args()
    hits = scan(args.data, args.out)
    if hits:
        print("FAIL: potential identifier leaks found:")
        for location, kind, count in hits:
            print(f"  {location} ({kind}): {count}")
        raise SystemExit(1)
    print("PASS: 0 identifying values leaked across clinical.duckdb, rejects.csv, and report.txt")
