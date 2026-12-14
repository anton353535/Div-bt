@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  echo Run install.bat first.
  pause
  exit /b 1
)
".venv\Scripts\python.exe" -X utf8 main.py
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" pause
exit /b %RC%
