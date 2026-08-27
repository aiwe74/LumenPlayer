@echo off
setlocal
cd /d "%~dp0"
set "PORT=46300"

rem ================================================
rem  LUMEN DLNA bridge manager (ASCII only, safe)
rem  Usage: dlna-bridge-manage.cmd start|stop|restart|status
rem ================================================

if /i "%~1"=="start"   goto start
if /i "%~1"=="stop"    goto stop
if /i "%~1"=="restart" goto restart
if /i "%~1"=="status"  goto status
if /i "%~1"=="firewall" goto firewall
echo Usage: dlna-bridge-manage.cmd start^|stop^|restart^|status^|firewall
echo Example: dlna-bridge-manage.cmd start
exit /b 1

rem ---------- start (skip if already running) ----------
:start
call :check
if defined PID (
  echo [RUNNING] bridge already running  PID=%PID%  port=%PORT%
  exit /b 0
)
echo [START] opening bridge window...
start "LUMEN DLNA" /D "%~dp0" node dlna-bridge.mjs
ping -n 3 127.0.0.1 >nul
call :check
if defined PID (
  echo [OK] bridge started  PID=%PID%
) else (
  echo [FAIL] bridge not detected. Is Node.js installed?  node -v
)
exit /b 0

rem ---------- stop ----------
:stop
call :check
if defined PID (
  taskkill /PID %PID% /F >nul 2>nul
  echo [STOPPED] bridge stopped  PID=%PID%
) else (
  echo [IDLE] bridge is not running
)
rem fallback: kill any leftover window with the bridge title
taskkill /F /FI "WINDOWTITLE eq LUMEN DLNA" >nul 2>nul
exit /b 0

rem ---------- restart ----------
:restart
echo [RESTART] stopping...
call :stop
ping -n 2 127.0.0.1 >nul
call :start
exit /b 0

rem ---------- status ----------
:status
call :check
if defined PID (
  echo [RUNNING] bridge is running  PID=%PID%  port=%PORT%
) else (
  echo [IDLE] bridge is not running
)
exit /b 0

rem ---------- firewall (needs admin) ----------
:firewall
echo Adding Windows Firewall inbound rule for TCP %PORT%...
netsh advfirewall firewall delete rule name="LUMEN DLNA %PORT%" >nul 2>nul
netsh advfirewall firewall add rule name="LUMEN DLNA %PORT%" dir=in action=allow protocol=TCP localport=%PORT%
if errorlevel 1 (
  echo.
  echo [FAIL] requires administrator rights.
  echo Run this script as Administrator, or run this command manually:
  echo   netsh advfirewall firewall add rule name="LUMEN DLNA %PORT%" dir=in action=allow protocol=TCP localport=%PORT%
) else (
  echo [OK] firewall rule added. DLNA devices can now fetch media from port %PORT%.
)
exit /b 0

rem ---------- find PID listening on %PORT% ----------
:check
set "PID="
for /f "tokens=5" %%a in ('netstat -ano ^| findstr ":%PORT%" ^| findstr /i "LISTENING"') do (
  if not defined PID set "PID=%%a"
)
exit /b 0
