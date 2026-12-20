@echo off
cd /d "%~dp0"
title Scalp AI
where python >nul 2>nul || (echo Python was not found. Install it from python.org and tick "Add to PATH". & pause & exit /b 1)
python -m pip install -q -r requirements.txt
python btc_scalp_caller.py %* & pause & exit /b
