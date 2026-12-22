"""Runs your existing student_etl functions on one uploaded CSV."""
import functools, json, re, sys
from datetime import datetime
from pathlib import Path
import pandas as pd
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

sys.path.append("/usr/local/airflow/include/student_etl/etl")
RUNS = Path("/usr/local/airflow/include/student_platform/runs")

def step(fn):
    def run(**ctx):
        import student_etl as etl
        uid = str(ctx["dag_run"].conf.get("upload_id", ""))
        if not re.fullmatch(r"[0-9a-f]{32}", uid):
            raise ValueError("Start this DAG from the web app (no upload_id).")
        d = RUNS / uid
        etl.RAW_FILE, etl.CLEAN_FILE = str(d / "prepared.csv"), str(d / "clean.csv")
        try:
            fn(etl, d)
        except Exception as e:
            (d / "error.txt").write_text(f"{fn.__name__}: {type(e).__name__}: {str(e)[:300]}")
            raise
    return run

def save(d, **values):
    f = d / "report.json"
    data = json.loads(f.read_text()) if f.exists() else {}
    f.write_text(json.dumps({**data, **values}))


@step
def extract(etl, d):
    df = pd.read_csv(d / "raw.csv", dtype="string", skipinitialspace=True)
    df.columns = df.columns.str.strip()
    df = df.apply(lambda c: c.str.strip()).replace("", pd.NA)

    missing = int(df.isna().sum().sum())

    for c in ["student_id", "age", "marks"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    # Identify invalid values before cleaning
    invalid_id = (
        df["student_id"].isna() |
        (df["student_id"] % 1 != 0) |
        (df["student_id"] <= 0)
    )

    invalid_age = (
        df["age"].notna() &
        ~df["age"].between(1, 120)
    )

    invalid_marks = (
        df["marks"].notna() &
        ~df["marks"].between(0, 100)
    )

    invalid_rows = invalid_id | invalid_age | invalid_marks

    # Remove invalid rows and rows without required fields
    missing_required = df["name"].isna()
    invalid_count = int((invalid_rows | missing_required).sum())

    valid = df.loc[~(invalid_rows | missing_required)].copy()

    # Remove duplicate student IDs
    duplicates = int(valid.duplicated("student_id").sum())
    valid = valid.drop_duplicates("student_id", keep="first")

    valid.to_csv(d / "prepared.csv", index=False)

    save(
        d,
        source=len(df),
        missing=missing,
        invalid=invalid_count,
        duplicates=duplicates
    )


@step
def transform(etl, d):
    save(d, cleaned=etl.transform())

@step
def load(etl, d):
    save(d, loaded=etl.load())

@step
def verify(etl, d):
    from sqlalchemy import text, bindparam
    ids = pd.read_csv(etl.CLEAN_FILE).student_id.tolist()
    q = text("SELECT COUNT(*) FROM students WHERE student_id IN :ids").bindparams(bindparam("ids", expanding=True))
    with etl.get_engine().connect() as c:
        found = c.execute(q, {"ids": ids}).scalar()
    if found != len(ids):
        raise ValueError(f"Only {found} of {len(ids)} records found in MySQL")
    save(d, verified=found)

with DAG("student_platform_etl", start_date=datetime(2026, 12, 1), schedule=None, catchup=False,
         max_active_runs=1, is_paused_upon_creation=False, tags=["student", "platform"]):
    tasks = [PythonOperator(task_id=i, python_callable=f) for i, f in
             [("extract_data", extract), ("transform_data", transform),
              ("load_to_mysql", load), ("verify_records", verify)]]
    tasks[0] >> tasks[1] >> tasks[2] >> tasks[3]
