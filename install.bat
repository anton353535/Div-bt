@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0"
set "PY=%LOCALAPPDATA%\Python\pythoncore-3.14-64\python.exe"
if not exist "%PY%" (
  echo Python 3.14 x64 not found: %PY%
  echo Edit PY in install.bat or install Python 3.14 x64.
  pause
  exit /b 1
)
"%PY%" -m venv .venv || goto fail
".venv\Scripts\python.exe" -m pip install -r requirements.txt || goto fail
".venv\Scripts\python.exe" -X utf8 main.py --check-config || goto fail
".venv\Scripts\python.exe" -X utf8 -m unittest discover -s tests -v || goto fail
echo Installation and offline tests OK.
pause
exit /b 0
:fail
echo Installation or tests failed. See messages above.
pause
exit /b 1
