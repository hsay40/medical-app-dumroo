"""Count-only query API. Usage: python query.py [--diagnosis CODE] [--drug NAME] [--lab CODE --above N] ..."""
import argparse, hashlib, json
from pathlib import Path
import duckdb

MIN_COUNT = 10
REFUSED = "refused: result could identify individuals"
REFUSED_DIFF = "refused: query differs too little from an earlier query"

def _audit_file(db_path):
    return Path(f"{db_path}.audit.json")

def _hash_pids(pids):
    return sorted(hashlib.sha256(p.encode()).hexdigest()[:16] for p in pids)

def _load_audit(audit_path):
    if audit_path.exists():
        return [set(entry) for entry in json.loads(audit_path.read_text())]
    return []

def _save_audit(audit_path, entries):
    audit_path.write_text(json.dumps([sorted(s) for s in entries]))

def guarded_count(path, sql, params=()):
    """Refuse small groups, near-total groups, and differencing attacks across queries."""
    with duckdb.connect(str(path), read_only=True) as db:
        rows = db.execute(f"SELECT DISTINCT pid FROM ({sql})", list(params)).fetchall()
        total = db.execute("SELECT count(*) FROM patients").fetchone()[0]
    n = len(rows)
    if n < MIN_COUNT or 0 < total - n < MIN_COUNT:
        return REFUSED

    # Differencing guard: keep a private record of prior query patient sets (hashed).
    # Identical repeats are allowed; queries differing by 1..(MIN_COUNT-1) patients are refused.
    audit_path = _audit_file(path)
    current = set(_hash_pids(p for (p,) in rows))
    history = _load_audit(audit_path)
    for prev in history:
        diff = len(current ^ prev)
        if 0 < diff < MIN_COUNT:
            return REFUSED_DIFF
    if current not in history:
        history.append(current)
        _save_audit(audit_path, history)
    return n

def count_patients(path, diagnosis=None, drug=None, min_age=None, lab=None,
                   above=None, below=None, after_drug=False):
    """Count patients matching ALL the filters given. Age and after_drug refer to the drug."""
    if (min_age is not None or after_drug) and not drug:
        raise ValueError("min_age and after_drug need a drug")
    if (above is not None or below is not None or after_drug) and not lab:
        raise ValueError("above, below and after_drug need a lab code")
    sql, params = "SELECT p.pid FROM patients p WHERE true", []
    if diagnosis:
        sql += " AND p.pid IN (SELECT pid FROM conditions WHERE code = ?)"
        params.append(diagnosis)
    first_use = """(SELECT pid, min(start_date) AS first_date, min(age_at_start) AS age
                    FROM medications WHERE starts_with(ingredient, ?) GROUP BY pid)"""
    if drug:
        sql += f" AND p.pid IN (SELECT pid FROM {first_use} WHERE age >= ?)"
        params += [drug.lower(), min_age or 0]
    if lab:
        test = "o.pid = p.pid AND o.code = ?"
        values = [lab]
        if above is not None:
            test += " AND o.value > ?"
            values.append(above)
        if below is not None:
            test += " AND o.value < ?"
            values.append(below)
        if after_drug:
            test += f" AND o.obs_date > (SELECT first_date FROM {first_use} f WHERE f.pid = p.pid)"
            values.append(drug.lower())
        sql += f" AND EXISTS (SELECT 1 FROM observations o WHERE {test})"
        params += values
    return guarded_count(path, sql, params)

def by_diagnosis(path, code):
    return count_patients(path, diagnosis=code)

def by_drug(path, name):
    return count_patients(path, drug=name)

def research_question(path):
    return count_patients(path, diagnosis="44054006", drug="metformin", min_age=18,
                          lab="4548-4", above=5.7, after_drug=True)

if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--diagnosis", help="SNOMED code")
    args.add_argument("--drug", help="generic name")
    args.add_argument("--min-age", type=int, help="age when the drug was first started")
    args.add_argument("--lab", help="LOINC code")
    args.add_argument("--above", type=float)
    args.add_argument("--below", type=float)
    args.add_argument("--after-drug", action="store_true", help="lab taken after first drug date")
    args.add_argument("--db", default="out/clinical.duckdb")
    a = vars(args.parse_args())
    path = a.pop("db")
    if not any(a[k] for k in ("diagnosis", "drug", "lab")):
        args.error("give at least one of --diagnosis, --drug, --lab")
    try:
        print(count_patients(path, **a))
    except ValueError as error:
        args.error(str(error))
