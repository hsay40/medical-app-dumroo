"""Vercel serverless API wrapping pipeline.py, query.py, and scan_leaks.py on a synthetic cohort."""
import csv, json, os, sys, tempfile
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import duckdb
import pipeline, query, scan_leaks

os.environ.setdefault("PIPELINE_SECRET", "vercel-synthetic-demo-only")
DEMO_DIR = Path(tempfile.gettempdir()) / "clinical-demo"
DATA_DIR = DEMO_DIR / "data"
OUT_DIR = DEMO_DIR / "out"
DB_PATH = OUT_DIR / "clinical.duckdb"


def _write_csv(folder, name, rows):
    with open(folder / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        header = pipeline.REQUIRED[name]
        if name == "patients":
            extra = (
                "SSN DRIVERS PASSPORT PREFIX FIRST LAST SUFFIX MAIDEN MARITAL "
                "BIRTHPLACE ADDRESS CITY STATE COUNTY ZIP LAT LON "
                "HEALTHCARE_EXPENSES HEALTHCARE_COVERAGE"
            ).split()
            rows = [
                r
                + [
                    f"999-11-{1000+i}",
                    f"DL{90000+i}",
                    f"PP{80000+i}",
                    "Ms.",
                    f"FakeFirst{i}",
                    f"FakeLast{i}",
                    "",
                    "",
                    "S",
                    "Testville",
                    f"{100+i} Evergreen Terrace",
                    "Testville",
                    "TS",
                    "Test",
                    "00000",
                    "0",
                    "0",
                    "0",
                    "0",
                ]
                for i, r in enumerate(rows)
            ]
            header = header + extra
        csv.writer(f).writerows([header] + rows)


def ensure_demo_db(reset=False):
    if DB_PATH.exists() and not reset:
        return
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
        [
            [
                "2005-01-01T23:30:00Z",
                "",
                i,
                "860975",
                "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet",
            ]
            for i in ids[:15]
        ],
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
    pipeline.run(DATA_DIR, OUT_DIR)


def get_status():
    ensure_demo_db()
    report = (OUT_DIR / "report.txt").read_text(encoding="utf-8").splitlines()
    rejects = duckdb.sql(f"SELECT file, row_no, reason FROM read_csv('{OUT_DIR}/rejects.csv')").fetchall()
    leaks = scan_leaks.scan(DATA_DIR, OUT_DIR)
    return {
        "mode": "synthetic-demo (30 fake patients; real dataset excluded per rules)",
        "report": report,
        "rejects": [{"file": f, "row_no": int(r), "reason": reason} for f, r, reason in rejects],
        "leaks_found": len(leaks),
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
    try:
        res = query.count_patients(
            DB_PATH,
            diagnosis=diag,
            drug=drug,
            min_age=int(min_age) if min_age else None,
            lab=lab,
            above=float(above) if above else None,
            below=float(below) if below else None,
            after_drug=after_drug,
        )
        blocked = isinstance(res, str)
        return 200, {"result": res, "blocked": blocked}
    except ValueError as err:
        return 400, {"error": str(err)}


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
            self._send(200, {"ok": True, "message": "Audit log and synthetic DB reset."})
        elif parsed.path.endswith("/query"):
            code, payload = run_query(parse_qs(parsed.query))
            self._send(code, payload)
        else:
            self._send(404, {"error": "Unknown endpoint"})
