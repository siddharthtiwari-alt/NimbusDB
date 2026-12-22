@echo off
setlocal
cd /d "%~dp0"
if exist "..\..\work\nimbus-tools\w64devkit\bin\g++.exe" set "PATH=%CD%\..\..\work\nimbus-tools\w64devkit\bin;%PATH%"
where g++ >nul 2>nul
if errorlevel 1 (
 echo Install w64devkit and run Build.cmd from its shell. See README.md.
 exit /b 1
)
if not exist build mkdir build
g++ -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread -static src\main.cpp -o build\nimbus.exe -lws2_32
if errorlevel 1 exit /b 1
echo Built build\nimbus.exe
g++ -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread -static src\lock_lab.cpp -o build\lock_lab.exe
if errorlevel 1 exit /b 1
echo Built build\lock_lab.exe
