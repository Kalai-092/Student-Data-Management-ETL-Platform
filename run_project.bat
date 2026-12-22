@echo off
cd /d "%~dp0backend"
if not exist .env (copy .env.example .env & echo Edit backend\.env, then run this again. & pause & exit /b)
if not exist .venv python -m venv .venv
.venv\Scripts\python -m pip install -q -r requirements.txt
.venv\Scripts\python -m uvicorn main:app --host 127.0.0.1 --port 8000
pause
