@echo off
REM Called by Windows Task Scheduler. Refreshes the dashboard with live data.
cd /d "%~dp0"
python run_pipeline.py --source live >> logs\scheduler.log 2>&1
