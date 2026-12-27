"""Zero-dependency Vercel serverless API (stdlib sqlite3 + csv) mirroring pipeline.py, query.py, and scan_leaks.py."""
import csv, hashlib, hmac, json, math, os, re, sqlite3, tempfile
from contextlib import closing
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

os.environ.setdefault("PIPELINE_SECRET", "vercel-synthetic-demo-only")
SECRET = os.environ["PIPELINE_SECRET"].encode()
DEMO_DIR = Path(tempfile.gettempdir()) / "clinical-demo-web"
DATA_DIR = DEMO_DIR / "data"
OUT_DIR = DEMO_DIR / "out"
DB_PATH = OUT_DIR / "clinical.sqlite"
AUDIT_PATH = OUT_DIR / "clinical.sqlite.audit.json"

REQUIRED = {
    "patients": ["Id", "BIRTHDATE", "DEATHDATE", "GENDER", "RACE", "ETHNICITY"],
    "conditions": ["START", "STOP", "PATIENT", "CODE"],
    "medications": ["START", "STOP", "PATIENT", "CODE", "DESCRIPTION"],
    "observations": ["DATE", "PATIENT", "CODE", "VALUE", "UNITS"],
}
MIN_COUNT = 10
REFUSED = "refused: result could identify individuals"
REFUSED_DIFF = "refused: query differs too little from an earlier query"
ID_COLS = ["Id", "SSN", "DRIVERS", "PASSPORT", "ADDRESS"]
NAME_COLS = ["FIRST", "LAST", "MAIDEN"]


def _digest(text):
    return hmac.new(SECRET, text.encode(), hashlib.sha256).hexdigest()


def _pseudo(pid):
    return "P-" + _digest("id:" + pid)[:16]


def _offset_days(pid):
    return int(_digest("shift:" + pid)[:8], 16) % 365 + 1


def _parse_day(val):
    if not val or not val.strip():
        return None
    s = val.strip()[:10]
    for fmt in ("%Y-%m-%d", "%d-%m-%Y"):
        try:
            if fmt == "%Y-%m-%d":
                return date.fromisoformat(s)
            d, m, y = map(int, s.split("-"))
            return date(y, m, d)
        except Exception:
            pass
    return None


def _age_years(birth, d):
    years = d.year - birth.year
    if (d.month, d.day) < (birth.month, birth.day):
        years -= 1
    return years


def _generic_names(description):
    text = re.sub(r"\[.*?\]", " ", description.lower())
    text = re.sub(r"\b\d+\s*(hr|day|actuat|ml)\b", " ", text)
    names = [re.split(r"\s\d", " " + part)[0].strip(" {}()") for part in text.split(" / ")]
    return [n.replace(" hydrochloride", "") for n in names if n] or [text.strip()]


def _write_csv(folder, name, rows):
    with open(folder / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        header = REQUIRED[name]
        if name == "patients":
            extra = (
                "SSN DRIVERS PASSPORT PREFIX FIRST LAST SUFFIX MAIDEN MARITAL "
                "BIRTHPLACE ADDRESS CITY STATE COUNTY ZIP LAT LON "
                "HEALTHCARE_EXPENSES HEALTHCARE_COVERAGE"
            ).split()
            rows = [
                r
                + [
                    f"999-11-{1000+i}", f"DL{90000+i}", f"PP{80000+i}", "Ms.",
                    f"FakeFirst{i}", f"FakeLast{i}", "", "", "S", "Testville",
                    f"{100+i} Evergreen Terrace", "Testville", "TS", "Test", "00000", "0", "0", "0", "0",
                ]
                for i, r in enumerate(rows)
            ]
            header = header + extra
        csv.writer(f).writerows([header] + rows)


def _create_synthetic_csvs():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    ids = [f"fake-{i}" for i in range(30)]
    _write_csv(DATA_DIR, "patients", [[i, "1970-03-01", "", "F", "white", "nonhispanic"] for i in ids])
    _write_csv(
        DATA_DIR,
        "conditions",
        [["2000-01-01", "", i, "44054006"] for i in ids[:15]]
        + [["2000-01-01", "", ids[0], "rare-code"]]
        + [["2000-01-01", "", i, "common-code"] for i in ids[:28]]
        + [["2000-01-01", "", i, "diff-a"] for i in ids[:15]]
        + [["2000-01-01", "", i, "diff-b"] for i in ids[:14]],
    )
    _write_csv(
        DATA_DIR,
        "medications",
        [["2005-01-01T23:30:00Z", "", i, "860975", "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet"] for i in ids[:15]],
    )
    good = [["2006-01-01T00:00:00Z", i, "4548-4", "6.5", "%"] for i in ids[:15]]
    bad = [
        ["2006-01-01", ids[20], "4548-4", "48", "mg/dL"],
        ["2006-02-30", ids[21], "4548-4", "6.0", "%"],
        ["2006-01-01", "nobody", "4548-4", "6.0", "%"],
        good[0],
        ["2006-01-01", ids[22], "4548-4", "48", "mmol/mol"],
    ]
    _write_csv(DATA_DIR, "observations", good + bad)


def _run_pipeline(data_dir):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.unlink(missing_ok=True)
    AUDIT_PATH.unlink(missing_ok=True)
    today = date.today()
    rejects = []
    loaded = {}

    for name, req in REQUIRED.items():
        fpath = data_dir / f"{name}.csv"
        if not fpath.exists():
            raise ValueError(f"Missing {name}.csv in selected folder")
        with open(fpath, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            cols = reader.fieldnames or []
            missing = sorted(set(req) - set(cols))
            if missing:
                raise ValueError(f"{name}.csv missing columns: {missing}")
            seen = set()
            kept = []
            for idx, row in enumerate(reader, start=1):
                key = tuple((row.get(c) or "") for c in cols)
                if key in seen:
                    rejects.append((name, idx, "exact_duplicate"))
                else:
                    seen.add(key)
                    kept.append((idx, row))
            loaded[name] = (len(seen) + sum(1 for r in rejects if r[0] == name), kept)

    # Validate patients
    pt_id_counts = {}
    for _, row in loaded["patients"][1]:
        pid = (row.get("Id") or "").strip()
        if pid:
            pt_id_counts[pid] = pt_id_counts.get(pid, 0) + 1

    valid_patients = {}
    for row_no, row in loaded["patients"][1]:
        pid = (row.get("Id") or "").strip()
        b = _parse_day(row.get("BIRTHDATE"))
        d_raw = (row.get("DEATHDATE") or "").strip()
        d = _parse_day(d_raw)
        if not pid:
            rejects.append(("patients", row_no, "blank_patient_id"))
        elif b is None or b > today:
            rejects.append(("patients", row_no, "bad_birthdate"))
        elif d_raw and (d is None or d < b or d > today):
            rejects.append(("patients", row_no, "bad_deathdate"))
        elif pt_id_counts.get(pid, 0) > 1:
            rejects.append(("patients", row_no, "conflicting_patient_id"))
        else:
            valid_patients[pid] = (b, d, row)

    def _check_events(name, date_col):
        kept = []
        for row_no, row in loaded[name][1]:
            pid = (row.get("PATIENT") or "").strip()
            code = (row.get("CODE") or "").strip()
            dt = _parse_day(row.get(date_col))
            stop_raw = (row.get("STOP") or "").strip() if name != "observations" else ""
            stop_dt = _parse_day(stop_raw) if stop_raw else None
            if not pid or pid not in valid_patients:
                rejects.append((name, row_no, "unknown_patient"))
            elif not code:
                rejects.append((name, row_no, "blank_code"))
            elif dt is None or dt > today:
                rejects.append((name, row_no, "bad_date"))
            elif dt < valid_patients[pid][0]:
                rejects.append((name, row_no, "before_birth"))
            elif name != "observations" and stop_raw and (stop_dt is None or stop_dt < dt):
                rejects.append((name, row_no, "bad_stop_date"))
            else:
                kept.append((row_no, row, dt, stop_dt))
        return kept

    cond_kept = _check_events("conditions", "START")
    med_kept = _check_events("medications", "START")
    obs_pre = _check_events("observations", "DATE")

    # Observations unit + value normalization
    converted = 0
    respelled = 0
    relabelled = 0
    obs_stage = []
    for row_no, row, dt, _ in obs_pre:
        val_raw = (row.get("VALUE") or "").strip()
        code = (row.get("CODE") or "").strip()
        unit = (row.get("UNITS") or "").strip()
        if not val_raw:
            rejects.append(("observations", row_no, "blank_value"))
            continue
        try:
            num = float(val_raw)
            if not math.isfinite(num):
                num = None
        except ValueError:
            num = None

        if code == "4548-4":
            if unit == "mmol/mol" and num is not None:
                num = round(0.09148 * num + 2.152, 2)
                unit = "%"
                converted += 1
            if num is None:
                rejects.append(("observations", row_no, "hba1c_not_numeric"))
                continue
            if unit != "%":
                rejects.append(("observations", row_no, "hba1c_unknown_unit"))
                continue
            if num < 2 or num > 25:
                rejects.append(("observations", row_no, "hba1c_implausible"))
                continue

        if unit == "[iU]/L":
            unit = "U/L"
            respelled += 1
        elif code == "33914-3" and unit == "mL/min":
            unit = "mL/min/{1.73_m2}"
            respelled += 1
        elif code == "10834-0" and unit == "g/L" and num is not None and num < 10:
            unit = "g/dL"
            relabelled += 1
        obs_stage.append((row_no, row, dt, num, unit))

    # Modal unit per code
    unit_counts = {}
    for _, row, _, num, unit in obs_stage:
        if num is not None and unit:
            c = row["CODE"].strip()
            unit_counts.setdefault(c, {})
            unit_counts[c][unit] = unit_counts[c].get(unit, 0) + 1
    modal_unit = {c: max(u.items(), key=lambda kv: kv[1])[0] for c, u in unit_counts.items()}

    obs_final = []
    text_rows = 0
    for row_no, row, dt, num, unit in obs_stage:
        c = row["CODE"].strip()
        if num is not None and c in modal_unit and unit != modal_unit[c]:
            rejects.append(("observations", row_no, "unit_mismatch"))
            continue
        if num is None:
            text_rows += 1
        else:
            obs_final.append((row["PATIENT"].strip(), c, num, unit, dt))

    # Write clean SQLite store
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.execute("CREATE TABLE patients(pid TEXT, gender TEXT, race TEXT, ethnicity TEXT, birth_date TEXT, death_date TEXT)")
        db.execute("CREATE TABLE conditions(pid TEXT, code TEXT, start_date TEXT, stop_date TEXT)")
        db.execute("CREATE TABLE medications(pid TEXT, code TEXT, ingredient TEXT, start_date TEXT, stop_date TEXT, age_at_start INTEGER)")
        db.execute("CREATE TABLE observations(pid TEXT, code TEXT, value REAL, unit TEXT, obs_date TEXT)")

        for pid, (b, d, row) in valid_patients.items():
            shift = timedelta(days=_offset_days(pid))
            age_now = _age_years(b, d or today)
            b_str = (b + shift).isoformat() if age_now < 90 else None
            d_str = (d + shift).isoformat() if d else None
            db.execute("INSERT INTO patients VALUES (?,?,?,?,?,?)",
                       (_pseudo(pid), row.get("GENDER", ""), row.get("RACE", ""), row.get("ETHNICITY", ""), b_str, d_str))

        for _, row, dt, stop_dt in cond_kept:
            pid = row["PATIENT"].strip()
            shift = timedelta(days=_offset_days(pid))
            db.execute("INSERT INTO conditions VALUES (?,?,?,?)",
                       (_pseudo(pid), row["CODE"].strip(), (dt + shift).isoformat(), (stop_dt + shift).isoformat() if stop_dt else None))

        for _, row, dt, stop_dt in med_kept:
            pid = row["PATIENT"].strip()
            shift = timedelta(days=_offset_days(pid))
            age_s = min(_age_years(valid_patients[pid][0], dt), 90)
            for ing in _generic_names(row.get("DESCRIPTION") or ""):
                db.execute("INSERT INTO medications VALUES (?,?,?,?,?,?)",
                           (_pseudo(pid), row["CODE"].strip(), ing, (dt + shift).isoformat(), (stop_dt + shift).isoformat() if stop_dt else None, age_s))

        for pid, c, num, unit, dt in obs_final:
            shift = timedelta(days=_offset_days(pid))
            db.execute("INSERT INTO observations VALUES (?,?,?,?,?)",
                       (_pseudo(pid), c, num, unit, (dt + shift).isoformat()))
        db.commit()

    with open(OUT_DIR / "rejects.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["file", "row_no", "reason"])
        for r in sorted(rejects, key=lambda x: (x[0], x[1])):
            w.writerow(r)

    counts = {
        "patients": (loaded["patients"][0], len(valid_patients)),
        "conditions": (loaded["conditions"][0], len(cond_kept)),
        "medications": (loaded["medications"][0], len(med_kept)),
        "observations": (loaded["observations"][0], len(obs_final) + text_rows),
    }
    report = []
    for n, (tot, kept) in counts.items():
        rem = sum(1 for r in rejects if r[0] == n)
        report.append(f"{n}: read {tot}, kept {kept}, removed {rem}")
    reason_counts = {}
    for f_name, _, reason in rejects:
        reason_counts[(f_name, reason)] = reason_counts.get((f_name, reason), 0) + 1
    for (f_name, reason), cnt in sorted(reason_counts.items()):
        report.append(f"  {f_name} / {reason}: {cnt}")
    report.append(f"HbA1c rows converted from mmol/mol: {converted}")
    report.append(f"Rows with a unit respelled: {respelled}")
    report.append(f"Globulin rows with a wrong unit label fixed: {relabelled}")
    report.append(f"Text results kept out of the output: {text_rows}")
    (OUT_DIR / "report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")


def _scan_leaks():
    ids, names = set(), set()
    with open(DATA_DIR / "patients.csv", newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            for c in ID_COLS:
                v = (row.get(c) or "").strip()
                if len(v) >= 4:
                    ids.add(v)
            for c in NAME_COLS:
                v = (row.get(c) or "").strip()
                if len(v) >= 4:
                    names.add(v)
    leaks = 0
    with closing(sqlite3.connect(DB_PATH)) as db:
        for (tbl,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
            cols = [r[1] for r in db.execute(f"PRAGMA table_info({tbl})").fetchall()]
            for col in cols:
                vals = {str(v) for (v,) in db.execute(f"SELECT DISTINCT {col} FROM {tbl} WHERE {col} IS NOT NULL").fetchall()}
                leaks += len(vals & ids) + len(vals & names)
    for fname in ("rejects.csv", "report.txt"):
        txt = (OUT_DIR / fname).read_text(encoding="utf-8", errors="replace")
        tokens = set(re.findall(r"[A-Za-z0-9\-]+", txt))
        leaks += sum(1 for v in ids if v in txt) + len(tokens & names)
    return leaks


def ensure_demo_db(reset=False):
    if DB_PATH.exists() and not reset:
        return
    _create_synthetic_csvs()
    _run_pipeline(DATA_DIR)


def get_status():
    ensure_demo_db()
    report = (OUT_DIR / "report.txt").read_text(encoding="utf-8").splitlines()
    with open(OUT_DIR / "rejects.csv", newline="", encoding="utf-8") as f:
        rejects = [{"file": r["file"], "row_no": int(r["row_no"]), "reason": r["reason"]} for r in csv.DictReader(f)]
    with closing(sqlite3.connect(DB_PATH)) as db:
        diags = [r[0] for r in db.execute("SELECT DISTINCT code FROM conditions ORDER BY code LIMIT 25").fetchall()]
        drugs = [r[0] for r in db.execute("SELECT DISTINCT ingredient FROM medications ORDER BY ingredient LIMIT 25").fetchall()]
        labs = [r[0] for r in db.execute("SELECT DISTINCT code FROM observations ORDER BY code LIMIT 25").fetchall()]
        pts = db.execute("SELECT count(*) FROM patients").fetchone()[0]
    return {
        "patients": pts,
        "report": report,
        "rejects": rejects[:100],
        "total_rejects": len(rejects),
        "leaks_found": _scan_leaks(),
        "options": {"diagnoses": diags, "drugs": drugs, "labs": labs},
    }


def run_query(params):
    ensure_demo_db()
    diag = (params.get("diagnosis", [""])[0] or "").strip() or None
    drug = (params.get("drug", [""])[0] or "").strip() or None
    lab = (params.get("lab", [""])[0] or "").strip() or None
    min_age = params.get("min_age", [""])[0].strip()
    above = params.get("above", [""])[0].strip()
    below = params.get("below", [""])[0].strip()
    after_drug = params.get("after_drug", ["false"])[0].lower() in ("1", "true", "yes", "on")

    if not any([diag, drug, lab]):
        return 400, {"error": "Provide at least one of diagnosis, drug, or lab."}
    if (min_age or after_drug) and not drug:
        return 400, {"error": "min_age and after_drug need a drug"}
    if (above or below or after_drug) and not lab:
        return 400, {"error": "above, below and after_drug need a lab code"}

    sql, args = "SELECT p.pid FROM patients p WHERE 1=1", []
    if diag:
        sql += " AND p.pid IN (SELECT pid FROM conditions WHERE code = ?)"
        args.append(diag)
    first_use = "(SELECT pid, min(start_date) AS first_date, min(age_at_start) AS age FROM medications WHERE ingredient LIKE ? GROUP BY pid)"
    if drug:
        sql += f" AND p.pid IN (SELECT pid FROM {first_use} WHERE age >= ?)"
        args += [drug.lower() + "%", int(min_age) if min_age else 0]
    if lab:
        test = "o.pid = p.pid AND o.code = ?"
        vals = [lab]
        if above:
            test += " AND o.value > ?"
            vals.append(float(above))
        if below:
            test += " AND o.value < ?"
            vals.append(float(below))
        if after_drug:
            test += f" AND o.obs_date > (SELECT first_date FROM {first_use} f WHERE f.pid = p.pid)"
            vals.append(drug.lower() + "%")
        sql += f" AND EXISTS (SELECT 1 FROM observations o WHERE {test})"
        args += vals

    with closing(sqlite3.connect(DB_PATH)) as db:
        rows = db.execute(f"SELECT DISTINCT pid FROM ({sql})", args).fetchall()
        total = db.execute("SELECT count(*) FROM patients").fetchone()[0]

    n = len(rows)
    if n < MIN_COUNT or 0 < total - n < MIN_COUNT:
        return 200, {"result": REFUSED, "blocked": True}

    current = sorted(hashlib.sha256(p.encode()).hexdigest()[:16] for (p,) in rows)
    current_set = set(current)
    history = [set(x) for x in json.loads(AUDIT_PATH.read_text())] if AUDIT_PATH.exists() else []
    for prev in history:
        if 0 < len(current_set ^ prev) < MIN_COUNT:
            return 200, {"result": REFUSED_DIFF, "blocked": True}
    if current_set not in history:
        history.append(current_set)
        AUDIT_PATH.write_text(json.dumps([sorted(s) for s in history]))
    return 200, {"result": n, "blocked": False}


def handle_upload(payload):
    files = payload.get("files") or {}
    needed = {"patients.csv", "conditions.csv", "medications.csv", "observations.csv"}
    if not needed.issubset(files.keys()):
        missing = sorted(needed - set(files.keys()))
        return 400, {"error": f"Folder must contain: {', '.join(missing)}"}
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for name in needed:
        (DATA_DIR / name).write_text(files[name], encoding="utf-8")
    try:
        _run_pipeline(DATA_DIR)
    except ValueError as err:
        return 400, {"error": str(err)}
    return 200, get_status()


class handler(BaseHTTPRequestHandler):
    def _send(self, code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path.endswith("/status"):
            self._send(200, get_status())
        elif parsed.path.endswith("/reset"):
            ensure_demo_db(reset=True)
            self._send(200, get_status())
        elif parsed.path.endswith("/query"):
            code, payload = run_query(parse_qs(parsed.query))
            self._send(code, payload)
        else:
            self._send(404, {"error": "Unknown endpoint"})


def run_local(port=8000, data_dir=None):
    global DATA_DIR
    from http.server import ThreadingHTTPServer

    if data_dir:
        DATA_DIR = Path(data_dir)
        _run_pipeline(DATA_DIR)

    public_index = Path(__file__).resolve().parent.parent / "public" / "index.html"

    class LocalHandler(handler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                body = public_index.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            super().do_GET()

    print(f"Serving Mini Clinical Data Platform at http://127.0.0.1:{port}")
    ThreadingHTTPServer(("127.0.0.1", port), LocalHandler).serve_forever()


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="Run the web UI locally without Vercel's 4 MB upload limit.")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--data", type=Path, help="Optional local CSV folder to pre-load")
    args = p.parse_args()
    run_local(args.port, args.data)

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path.endswith("/upload"):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                return self._send(400, {"error": "Invalid JSON payload"})
            code, resp = handle_upload(payload)
            return self._send(code, resp)
        self._send(404, {"error": "Unknown endpoint"})


def run_local(port=8000, data_dir=None):
    global DATA_DIR
    from http.server import ThreadingHTTPServer

    if data_dir:
        DATA_DIR = Path(data_dir)
        _run_pipeline(DATA_DIR)

    public_index = Path(__file__).resolve().parent.parent / "public" / "index.html"

    class LocalHandler(handler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                body = public_index.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            super().do_GET()

    print(f"Serving Mini Clinical Data Platform at http://127.0.0.1:{port}")
    ThreadingHTTPServer(("127.0.0.1", port), LocalHandler).serve_forever()


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="Run the web UI locally without Vercel's 4 MB upload limit.")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--data", type=Path, help="Optional local CSV folder to pre-load")
    args = p.parse_args()
    run_local(args.port, args.data)
