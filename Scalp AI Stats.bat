@echo off
cd /d "%~dp0"
title Scalp AI - Stats
python btc_scalp_caller.py --stats & pause & exit /b
