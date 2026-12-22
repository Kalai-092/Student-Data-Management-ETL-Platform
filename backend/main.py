import csv, io, json, os, re, uuid
from pathlib import Path
import requests
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, UploadFile
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from sqlalchemy import create_engine, text, URL
from sqlalchemy.exc import SQLAlchemyError

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")
env = os.getenv
RUNS = Path(env("AIRFLOW_PROJECT_DIR", r"C:\airflow-learning")) / "include/student_platform/runs"
AF, DAG = env("AIRFLOW_URL", "http://localhost:8080"), "student_platform_etl"
COLS = ["student_id", "name", "age", "email", "course", "marks"]
engine = create_engine(env("DB_URL") or URL.create("mysql+pymysql", env("DB_USER"), env("DB_PASSWORD"),
    env("DB_HOST", "localhost"), int(env("DB_PORT", "3306")), env("DB_NAME", "student_db")), pool_pre_ping=True)
app = FastAPI(title="Student Data Platform")

@app.exception_handler(SQLAlchemyError)
def db_error(request, exc):
    return JSONResponse({"detail": "Database unavailable. Check MySQL and backend/.env."}, 503)

def query(sql, **p):
    with engine.connect() as c:
        return [dict(r._mapping) for r in c.execute(text(sql), p)]

def airflow(method, path, **kw):
    try:
        if env("AIRFLOW_PASSWORD"):
            t = requests.post(f"{AF}/auth/token", json={"username": env("AIRFLOW_USERNAME", "admin"), "password": env("AIRFLOW_PASSWORD")}, timeout=10)
        else:
            t = requests.get(f"{AF}/auth/token", timeout=10)
        t.raise_for_status()
        r = requests.request(method, f"{AF}/api/v2/dags/{DAG}{path}", timeout=15,
                             headers={"Authorization": "Bearer " + t.json()["access_token"]}, **kw)
        r.raise_for_status()
        return r.json()
    except (requests.RequestException, KeyError, ValueError) as e:
        code = getattr(getattr(e, "response", None), "status_code", None)
        raise HTTPException(502, f"Airflow request failed ({code or 'not reachable'}). Check Airflow, credentials and that {DAG} is imported.")

def folder(uid):
    if not re.fullmatch(r"[0-9a-f]{32}", uid) or not (RUNS / uid / "raw.csv").exists():
        raise HTTPException(404, "Upload not found")
    return RUNS / uid

@app.get("/api/health")
def health():
    query("SELECT 1")
    return {"status": "ok", "database": "connected"}

@app.post("/api/upload", status_code=201)
def upload(file: UploadFile):
    if not (file.filename or "").lower().endswith(".csv"):
        raise HTTPException(400, "Only .csv files are accepted")
    data = file.file.read(2_000_001)
    if len(data) > 2_000_000:
        raise HTTPException(413, "File is larger than 2 MB")
    try:
        rows = list(csv.reader(io.StringIO(data.decode("utf-8-sig")), strict=True))
    except (UnicodeDecodeError, csv.Error):
        raise HTTPException(400, "File is not a valid UTF-8 CSV")
    head = [h.strip() for h in rows[0]] if rows else []
    if sorted(head) != sorted(COLS):
        raise HTTPException(422, "Columns must be exactly: " + ", ".join(COLS))
    body = [r for r in rows[1:] if r]
    limits = {"name": 100, "email": 150, "course": 100}
    for n, r in enumerate(body, 2):
        if len(r) != 6:
            raise HTTPException(422, f"Data row {n} has {len(r)} values, expected 6")
        if any(len(v) > limits.get(h, 20) for h, v in zip(head, r)):
            raise HTTPException(422, f"Data row {n} has a value that is too long")
    if not body:
        raise HTTPException(422, "The file has no data rows")
    uid = uuid.uuid4().hex
    (RUNS / uid).mkdir(parents=True)
    (RUNS / uid / "raw.csv").write_text(data.decode("utf-8-sig"), encoding="utf-8", newline="")
    return {"upload_id": uid, "columns": head, "total": len(body), "rows": body[:10]}

@app.get("/api/upload/preview")
def preview(upload_id: str):
    with open(folder(upload_id) / "raw.csv", encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))
    return {"columns": rows[0], "rows": rows[1:11]}

@app.get("/api/students")
def students(search: str = "", course: str = "", sort: str = "student_id", order: str = "asc", page: int = 1):
    if sort not in COLS + ["loaded_at"]:
        raise HTTPException(400, "Invalid sort column")
    where = "WHERE (name LIKE :s OR email LIKE :s OR CAST(student_id AS CHAR) LIKE :s) AND (:c = '' OR course = :c)"
    p = {"s": f"%{search}%", "c": course}
    total = query(f"SELECT COUNT(*) n FROM students {where}", **p)[0]["n"]
    items = query(f"SELECT * FROM students {where} ORDER BY {sort} {'DESC' if order == 'desc' else 'ASC'}, student_id LIMIT 10 OFFSET :o",
                  o=(max(page, 1) - 1) * 10, **p)
    return {"items": items, "total": total}

@app.get("/api/students/{student_id}")
def student(student_id: int):
    r = query("SELECT * FROM students WHERE student_id = :i", i=student_id)
    if not r:
        raise HTTPException(404, "Student not found")
    return r[0]

@app.get("/api/etl/quality-report")
def report():
    files = sorted(RUNS.glob("*/report.json"), key=lambda f: f.stat().st_mtime)
    return json.loads(files[-1].read_text()) if files else {}

@app.get("/api/dashboard/stats")
def stats():
    try:
        runs = airflow("GET", "/dagRuns", params={"order_by": "-run_after", "limit": 1})["dag_runs"]
        last, err = (runs[0] if runs else None), None
    except HTTPException as e:
        last, err = None, e.detail
    return {"total": query("SELECT COUNT(*) n FROM students")[0]["n"],
            "courses": query("SELECT course label, COUNT(*) value FROM students GROUP BY course ORDER BY value DESC"),
            "marks": query("SELECT CASE WHEN marks>=75 THEN '75 and above' WHEN marks>=50 THEN '50 to 74' ELSE 'Below 50' END label, COUNT(*) value FROM students GROUP BY 1"),
            "report": report(), "last_run": last, "airflow_error": err}

class Trigger(BaseModel):
    upload_id: str

@app.post("/api/etl/trigger", status_code=202)
def trigger(body: Trigger):
    folder(body.upload_id)
    run = airflow("POST", "/dagRuns", json={"logical_date": None, "conf": {"upload_id": body.upload_id}})
    return {"dag_run_id": run["dag_run_id"], "state": run["state"]}

@app.get("/api/etl/status/{dag_run_id}")
def status(dag_run_id: str):
    r = airflow("GET", f"/dagRuns/{requests.utils.quote(dag_run_id, safe='')}")
    d = RUNS / re.sub(r"[^0-9a-f]", "", str((r.get("conf") or {}).get("upload_id", "")))
    read = lambda n: (d / n).read_text() if (d / n).is_file() else None
    return {**r, "report": json.loads(read("report.json") or "{}"), "error": read("error.txt")}

@app.get("/api/etl/tasks/{dag_run_id}")
def tasks(dag_run_id: str):
    return airflow("GET", f"/dagRuns/{requests.utils.quote(dag_run_id, safe='')}/taskInstances")["task_instances"]

app.mount("/", StaticFiles(directory=ROOT.parent / "frontend", html=True))
