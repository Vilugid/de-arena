@echo off
title DE Arena - SQL & Python for Data Engineering
cd /d "%~dp0"

if not exist ".venv\Scripts\streamlit.exe" (
    echo Setting up Python virtual environment for DE Arena...
    python -m venv .venv
    ".venv\Scripts\pip.exe" install -r requirements.txt
)

echo Starting DE Arena on http://localhost:8501 ...
".venv\Scripts\streamlit.exe" run app.py --server.port 8501
pause
