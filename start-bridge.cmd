@echo off
setlocal
cd /d "%~dp0"
echo LUMEN DLNA bridge - keep this window open.
echo Close this window to stop the bridge.
node dlna-bridge.mjs
pause
