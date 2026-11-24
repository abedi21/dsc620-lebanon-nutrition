@echo off
rem Daily run of the whole pipeline, started by Windows Task Scheduler (see schedule_windows.bat).
rem Every run also writes its steps to the mart.run_log table (start, end, rows, status).
cd /d "%~dp0.."
if not exist logs mkdir logs
echo ===== %date% %time% >> logs\pipeline.log
".venv\Scripts\python.exe" run_pipeline.py >> logs\pipeline.log 2>&1
