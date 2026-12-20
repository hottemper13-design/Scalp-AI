@echo off
setlocal
cd /d "%~dp0"
echo === Scalp AI: building ScalpAI.exe ===
python --version || (echo Python was not found. Install it from python.org and tick "Add Python to PATH". & pause & exit /b 1)
python -m pip install -r requirements.txt pyinstaller || goto :err
python -m PyInstaller --noconfirm --clean --onefile --windowed --name ScalpAI --icon app.ico --add-data app.ico:. --collect-submodules websockets --collect-submodules polymarket_us --collect-submodules aiohttp --collect-all nacl --hidden-import _cffi_backend --hidden-import btc_scalp_caller --hidden-import updater --exclude-module tkinter --exclude-module matplotlib scalp_app.py || goto :err
echo.
echo Done! Your app is at:  %~dp0dist\ScalpAI.exe
pause
exit /b 0
:err
echo Build failed. Scroll up for the error.
pause
exit /b 1
