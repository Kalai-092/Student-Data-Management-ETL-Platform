# Student Data Management and ETL Platform

Flow: browser → FastAPI saves your CSV in its own folder → Airflow runs extract, transform, load, verify → MySQL → the dashboard reads the results.

Tech: HTML/CSS/JavaScript, FastAPI, Pandas, Airflow 3 (Astro), MySQL.

Folders: `backend/` API, `frontend/` website, `dags/` new DAG, `database/` SQL, `sample_data/` test CSV.

## Setup (PowerShell)
Needs Python 3.10+, Docker Desktop, Astro CLI, MySQL 8 and your existing `C:\airflow-learning`.

1. Unzip to `C:\student-platform` (outside the Airflow folder).
2. Add the one new DAG. No existing file is changed:
   `Copy-Item C:\student-platform\Student_Data_Management_ETL_Platform\dags\student_platform_dag.py C:\airflow-learning\dags\`
3. Start Airflow: `cd C:\airflow-learning; astro dev start`
4. MySQL already set up? Skip. Otherwise run `database\setup.sql` in MySQL Workbench.
5. `cd C:\student-platform\Student_Data_Management_ETL_Platform; Copy-Item backend\.env.example backend\.env; notepad backend\.env`
   Set `DB_PASSWORD`. For Airflow, use your UI login; leave the password empty if there is no login.
6. `.\run_project.bat`, then open http://localhost:8000 (the backend serves the website, so no CORS setup is needed).

## Use
Upload CSV → Upload and validate → Run ETL Pipeline → watch ETL pipeline → check Student records.
Verify in MySQL: `SELECT * FROM student_db.students ORDER BY student_id;`

## Tests to run
| Action | Expected |
|---|---|
| Open /api/health | database connected |
| Upload sample_data/students.csv | preview appears |
| Upload a .txt or wrong columns | error message |
| Run ETL | four tasks turn green |
| Run the same file again | no duplicate students |
| File with a repeated ID and a blank age | counted in Data quality |
| Stop Airflow, then run | error, no false success |

API docs: http://localhost:8000/docs

## Common errors
- **Database unavailable:** start the MySQL80 service; check `.env`.
- **Airflow request failed (401/403):** wrong login. **(404):** DAG not imported yet; run `astro dev run dags list-import-errors`.
- **Run stays queued:** unpause `student_platform_etl`; only one run executes at a time.
- **Access denied from Airflow:** MySQL must allow `etl_user` from Docker, as your current pipeline already does.

## Notes
- Your `student_etl_pipeline` still runs daily on `data/raw/students.csv`, and can overwrite rows you uploaded with the same IDs. Pause it if you don't want that.
- "Loaded date" is when a student was first inserted.
- Uploads are kept in `include/student_platform/runs/`; delete old ones when you like.
- Local use only: the app has no login.
