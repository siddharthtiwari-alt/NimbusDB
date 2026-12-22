@echo off
setlocal
cd /d "%~dp0"
if not exist build\nimbus.exe (
 call Build.cmd
 if errorlevel 1 goto finish
)
python -u day5.py --interactive
:finish
pause
