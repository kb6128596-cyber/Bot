@echo off
title Unlimited Python Radio - One-Click Start
color 0A

echo ===================================================
echo     Starting Local Icecast Server + Radio DJ
echo ===================================================
echo.

:: Start the mini icecast server in the background of THIS console
echo [System] Starting Icecast Server silently...
start /B python mini_icecast.py >nul 2>&1

:: Wait 2 seconds for server to start
timeout /t 2 /nobreak >nul

:: Start the radio in the foreground
echo [System] Starting Radio DJ...
echo.
python radio.py

pause
