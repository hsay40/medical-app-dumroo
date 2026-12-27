"""Clinical data pipeline: load -> validate -> normalise -> de-identify.
Usage: python pipeline.py --data FOLDER [--out out]"""
import argparse, hashlib, hmac, os, re, secrets
from pathlib import Path
import duckdb
from query import research_question

REQUIRED = {
    "patients": ["Id", "BIRTHDATE", "DEATHDATE", "GENDER", "RACE", "ETHNICITY"],
    "conditions": ["START", "STOP", "PATIENT", "CODE"],
    "medications": ["START", "STOP", "PATIENT", "CODE", "DESCRIPTION"],
    "observations": ["DATE", "PATIENT", "CODE", "VALUE", "UNITS"],
}

def load_secret():
    if value := os.environ.get("PIPELINE_SECRET"):
        return value.encode()
    path = Path(".secret")  # never commit or share this file
    if not path.exists():
        path.write_text(secrets.token_hex(32))
    return path.read_text().strip().encode()

def day(col):
    """Calendar date as written. No timezone conversion."""
    return (f"CAST(COALESCE(try_strptime(left({col},10),'%Y-%m-%d'),"
            f"try_strptime(left({col},10),'%d-%m-%Y')) AS DATE)")

def generic_names(description):
    """Best-effort ingredient names from an RxNorm description."""
    text = re.sub(r"\[.*?\]", " ", description.lower())
    text = re.sub(r"\b\d+\s*(hr|day|actuat|ml)\b", " ", text)
    names = [re.split(r"\s\d", " " + part)[0].strip(" {}()") for part in text.split(" / ")]
    return [n.replace(" hydrochloride", "") for n in names if n] or [text.strip()]

def load(db, folder, name):
    path = str(folder / f"{name}.csv").replace("'", "''")
    db.execute(f"""CREATE TABLE raw_{name} AS SELECT row_number() OVER () AS row_no, *
        FROM read_csv('{path}', all_varchar=true, header=true, delim=',', quote='"',
        escape='"', store_rejects=true, rejects_table='bad_{name}', rejects_scan='scan_{name}')""")
    columns = [r[0] for r in db.execute(f"DESCRIBE raw_{name}").fetchall()]
    missing = set(REQUIRED[name]) - set(columns)
    if missing:
        raise SystemExit(f"{name}.csv is missing columns: {sorted(missing)}")
    db.execute(f"""INSERT INTO rejects SELECT DISTINCT '{name}', line, 'malformed_csv_line'
                   FROM bad_{name}""")
    return [c for c in columns if c != "row_no"]

def reject(db, name, rules):
    """Each rejected row is logged once, under the first rule it breaks."""
    for reason, condition in rules:
        db.execute(f"INSERT INTO rejects SELECT '{name}', row_no, '{reason}' FROM s_{name} WHERE {condition}")
        db.execute(f"DELETE FROM s_{name} WHERE {condition}")

def dedupe(db, name, columns):
    keys = ",".join(f'"{c}"' for c in columns)
    db.execute(f"""CREATE TABLE s_{name} AS SELECT *,
        row_number() OVER (PARTITION BY {keys} ORDER BY row_no) AS copy FROM raw_{name}""")
    reject(db, name, [("exact_duplicate", "copy > 1")])

def run(folder, out):
    out.mkdir(parents=True, exist_ok=True)
    key = load_secret()
    db = duckdb.connect()  # raw identifiers stay in memory only
    db.execute("CREATE TABLE rejects(file VARCHAR, row_no BIGINT, reason VARCHAR)")
    columns = {name: load(db, folder, name) for name in REQUIRED}

    def digest(text):
        return hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    db.create_function("pseudo", lambda i: "P-" + digest("id:" + i)[:16], ["VARCHAR"], "VARCHAR")
    db.create_function("offset_days", lambda i: int(digest("shift:" + i)[:8], 16) % 365 + 1,
                       ["VARCHAR"], "INTEGER")

    for name in REQUIRED:
        dedupe(db, name, columns[name])

    db.execute(f"ALTER TABLE s_patients ADD birth DATE; UPDATE s_patients SET birth={day('BIRTHDATE')}")
    db.execute(f"ALTER TABLE s_patients ADD death DATE; UPDATE s_patients SET death={day('DEATHDATE')}")
    reject(db, "patients", [
        ("blank_patient_id", "Id IS NULL"),
        ("bad_birthdate", "birth IS NULL OR birth > current_date"),
        ("bad_deathdate", "DEATHDATE IS NOT NULL AND (death IS NULL OR death < birth OR death > current_date)"),
        ("conflicting_patient_id", "Id IN (SELECT Id FROM s_patients GROUP BY Id HAVING count(*) > 1)"),
    ])

    for name, start in [("conditions", "START"), ("medications", "START"), ("observations", "DATE")]:
        db.execute(f'ALTER TABLE s_{name} ADD d DATE; UPDATE s_{name} SET d={day(chr(34)+start+chr(34))}')
        rules = [
            ("unknown_patient", "PATIENT IS NULL OR PATIENT NOT IN (SELECT Id FROM s_patients)"),
            ("blank_code", "CODE IS NULL"),
            ("bad_date", "d IS NULL OR d > current_date"),
            ("before_birth", f"d < (SELECT birth FROM s_patients p WHERE p.Id = s_{name}.PATIENT)"),
        ]
        if name != "observations":
            db.execute(f"ALTER TABLE s_{name} ADD e DATE; UPDATE s_{name} SET e={day('STOP')}")
            rules.append(("bad_stop_date", "STOP IS NOT NULL AND (e IS NULL OR e < d)"))
        reject(db, name, rules)

    # One unit per test. HbA1c is always %, other codes use their most common unit.
    db.execute("""ALTER TABLE s_observations ADD num DOUBLE;
        UPDATE s_observations SET num = TRY_CAST(VALUE AS DOUBLE);
        CREATE TABLE converted AS SELECT row_no FROM s_observations
            WHERE CODE='4548-4' AND UNITS='mmol/mol' AND num IS NOT NULL;
        UPDATE s_observations SET num = round(0.09148*num + 2.152, 2), UNITS='%'
            WHERE row_no IN (SELECT row_no FROM converted)""")
    reject(db, "observations", [
        ("blank_value", "VALUE IS NULL"),
        ("hba1c_not_numeric", "CODE='4548-4' AND (num IS NULL OR NOT isfinite(num))"),
        ("hba1c_unknown_unit", "CODE='4548-4' AND UNITS IS DISTINCT FROM '%'"),
        ("hba1c_implausible", "CODE='4548-4' AND (num < 2 OR num > 25)"),
    ])
    # Different spellings of the same unit are merged, not rejected.
    respelled = 0
    for where, unit in [("UNITS='[iU]/L'", "U/L"),
                        ("CODE='33914-3' AND UNITS='mL/min'", "mL/min/{1.73_m2}")]:
        respelled += db.execute(f"SELECT count(*) FROM s_observations WHERE {where}").fetchone()[0]
        db.execute(f"UPDATE s_observations SET UNITS='{unit}' WHERE {where}")
    # Globulin labelled g/L holds g/dL-sized numbers (below 10): fix the label, not the value.
    wrong_label = "CODE='10834-0' AND UNITS='g/L' AND num < 10"
    relabelled = db.execute(f"SELECT count(*) FROM s_observations WHERE {wrong_label}").fetchone()[0]
    db.execute(f"UPDATE s_observations SET UNITS='g/dL' WHERE {wrong_label}")
    db.execute("""CREATE TABLE units AS SELECT CODE, mode(UNITS) AS unit FROM s_observations
                  WHERE num IS NOT NULL AND UNITS IS NOT NULL GROUP BY CODE""")
    reject(db, "observations", [("unit_mismatch",
        "num IS NOT NULL AND UNITS IS DISTINCT FROM (SELECT unit FROM units u "
        "WHERE u.CODE = s_observations.CODE) AND CODE IN (SELECT CODE FROM units)")])

    db.execute("CREATE TABLE drug_map(description VARCHAR, ingredient VARCHAR)")
    descriptions = db.execute("SELECT DISTINCT DESCRIPTION FROM s_medications WHERE DESCRIPTION IS NOT NULL").fetchall()
    pairs = [(d, n) for (d,) in descriptions for n in generic_names(d)]
    if pairs:
        db.executemany("INSERT INTO drug_map VALUES (?, ?)", pairs)

    target = out / "clinical.duckdb"
    target.unlink(missing_ok=True)
    Path(f"{target}.audit.json").unlink(missing_ok=True)
    db.execute("ATTACH '%s' AS o" % str(target).replace("'", "''"))
    # Age is worked out from real dates BEFORE shifting, so shifting cannot change it.
    db.execute("""CREATE TABLE o.patients AS
        WITH met AS (SELECT PATIENT, min(d) AS first_met FROM s_medications m
            JOIN drug_map g ON g.description = m.DESCRIPTION
            WHERE g.ingredient LIKE 'metformin%' GROUP BY PATIENT)
        SELECT pseudo(Id) AS pid, GENDER AS gender, RACE AS race, ETHNICITY AS ethnicity,
            least(date_sub('year', birth, first_met), 90) AS age_at_metformin,
            CASE WHEN date_sub('year', birth, COALESCE(death, current_date)) < 90
                 THEN birth + offset_days(Id) END AS birth_date,
            death + offset_days(Id) AS death_date,
            first_met + offset_days(Id) AS first_metformin
        FROM s_patients LEFT JOIN met ON met.PATIENT = Id""")
    db.execute("""CREATE TABLE o.conditions AS SELECT pseudo(PATIENT) AS pid, CODE AS code,
        d + offset_days(PATIENT) AS start_date, e + offset_days(PATIENT) AS stop_date FROM s_conditions""")
    db.execute("""CREATE TABLE o.medications AS SELECT pseudo(PATIENT) AS pid, CODE AS code,
        g.ingredient, d + offset_days(PATIENT) AS start_date, e + offset_days(PATIENT) AS stop_date,
        least(date_sub('year', p.birth, d), 90) AS age_at_start
        FROM s_medications m JOIN s_patients p ON p.Id = m.PATIENT LEFT JOIN drug_map g ON g.description = m.DESCRIPTION""")
    # Free-text results are dropped from the output: they could carry identifying text.
    db.execute("""CREATE TABLE o.observations AS SELECT pseudo(PATIENT) AS pid, CODE AS code,
        num AS value, UNITS AS unit, d + offset_days(PATIENT) AS obs_date
        FROM s_observations WHERE num IS NOT NULL AND isfinite(num)""")
    text_rows = db.execute("SELECT count(*) FROM s_observations WHERE num IS NULL OR NOT isfinite(num)").fetchone()[0]

    db.execute("COPY (SELECT * FROM rejects ORDER BY file, row_no) TO '%s' (HEADER)"
               % str(out / "rejects.csv").replace("'", "''"))
    report = []
    for name in REQUIRED:
        kept = db.execute(f"SELECT count(*) FROM s_{name}").fetchone()[0]
        removed = db.execute(f"SELECT count(*) FROM rejects WHERE file='{name}'").fetchone()[0]
        report.append(f"{name}: read {kept + removed}, kept {kept}, removed {removed}")
    for file, reason, n in db.execute("SELECT file, reason, count(*) FROM rejects GROUP BY ALL ORDER BY ALL").fetchall():
        report.append(f"  {file} / {reason}: {n}")
    converted = db.execute("SELECT count(*) FROM converted").fetchone()[0]
    report.append(f"HbA1c rows converted from mmol/mol: {converted}")
    report.append(f"Rows with a unit respelled: {respelled}")
    report.append(f"Globulin rows with a wrong unit label fixed: {relabelled}")
    report.append(f"Text results kept out of the output: {text_rows}")
    db.execute("DETACH o")
    report.append(f"Research question: {research_question(target)}")
    (out / "report.txt").write_text("\n".join(report) + "\n")
    print("\n".join(report))

if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--data", required=True, type=Path)
    args.add_argument("--out", default=Path("out"), type=Path)
    a = args.parse_args()
    run(a.data, a.out)
