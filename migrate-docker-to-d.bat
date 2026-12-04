@echo off
chcp 65001 >nul
setlocal

net session >nul 2>&1
if errorlevel 1 (
    echo [INFO] Administrator rights required - requesting...
    powershell -NoProfile -Command "Start-Process -FilePath '%~f0' -Verb RunAs"
    exit /b
)

echo.
echo ============================================================
echo   Docker  migration:  C:  --^>  D:
echo ============================================================
echo.

set "SRC_DATA=C:\Users\WWW\AppData\Local\Docker\wsl"
set "DST_DATA=D:\DockerData\wsl"
set "SRC_APP=C:\Users\WWW\AppData\Local\Programs\DockerDesktop"
set "DST_APP=D:\Program\DockerDesktop"

if not exist "%DST_DATA%\disk\docker_data.vhdx" goto :notready
if not exist "%DST_APP%\Docker Desktop.exe" goto :notready

echo [1/4] Stopping WSL ...
wsl --shutdown >nul 2>&1
timeout /t 3 /nobreak >nul

echo [2/4] Data folder (images / containers) ...
call :swap "%SRC_DATA%" "%DST_DATA%"

echo [3/4] Application folder ...
call :swap "%SRC_APP%" "%DST_APP%"

echo [4/4] Verify ...
if exist "%SRC_DATA%\disk\docker_data.vhdx" (echo       data : OK) else (echo       data : FAILED)
if exist "%SRC_APP%\Docker Desktop.exe"        (echo       app  : OK) else (echo       app  : FAILED)
echo.
echo Done. Start Docker Desktop and run:  docker ps -a
echo Old copies are kept as *.old. Delete them only after Docker works.
echo.
pause
exit /b

:swap
dir /AL "%~1" >nul 2>&1
if not errorlevel 1 (
    echo       SKIP: already a junction
    exit /b 0
)
if not exist "%~1" (
    echo       SKIP: source not present
    exit /b 0
)
if exist "%~1.old" (
    echo       ERROR: %~1.old already exists, resolve manually
    exit /b 1
)
move "%~1" "%~1.old" >nul
if errorlevel 1 (
    echo       ERROR: cannot rename ^(still locked by a process^)
    exit /b 1
)
mklink /J "%~1" "%~2" >nul
if errorlevel 1 (
    echo       ERROR: junction failed - rolling back
    move "%~1.old" "%~1" >nul
    exit /b 1
)
echo       OK
exit /b 0

:notready
echo [ABORT] Prepared copies on D: not found. Nothing changed.
echo.
pause
exit /b
