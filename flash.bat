@echo off
setlocal
set "SCRIPT=%~dp0flash_dl.py"

python "%SCRIPT%" %*
echo.
pause
