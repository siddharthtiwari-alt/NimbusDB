@echo off
setlocal
cd /d "%~dp0"
if not exist build\lock_lab.exe goto compile
if exist build\nimbus.exe goto demo
:compile
call Build.cmd
if errorlevel 1 goto finish
:demo
python -u day3.py
if errorlevel 1 goto finish
echo.
echo 6. A controlled deadlock experiment
build\lock_lab.exe
:finish
pause
