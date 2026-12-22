@echo off
setlocal
cd /d "%~dp0"
call Build.cmd
if errorlevel 1 goto finish
python -u day10.py
:finish
pause
