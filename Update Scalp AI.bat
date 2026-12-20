@echo off
cd /d "%~dp0"
title Scalp AI - Update
python btc_scalp_caller.py --update & pause & exit /b
