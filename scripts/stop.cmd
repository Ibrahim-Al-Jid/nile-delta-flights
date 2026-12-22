@echo off
REM ==========================================================================
REM  Stops what start.cmd started, in reverse order, and says what it stopped.
REM  Spark first, then NiFi, then Kafka. Only the windows this project opened
REM  are touched, they are matched by their window title.
REM ==========================================================================
setlocal EnableExtensions
title Nile Delta Flights - stop

echo.
echo ==== stopping the Spark job ====
taskkill /FI "WINDOWTITLE eq Nile Delta Spark*" /T /F >nul 2>&1
if errorlevel 1 (echo   no Spark window was running) else (echo   Spark stopped)

echo.
echo ==== stopping NiFi ====
taskkill /FI "WINDOWTITLE eq Nile Delta NiFi*" /T /F >nul 2>&1
if errorlevel 1 (echo   no NiFi window was running) else (echo   NiFi stopped)

echo.
echo ==== stopping Kafka ====
taskkill /FI "WINDOWTITLE eq Nile Delta Kafka*" /T /F >nul 2>&1
if errorlevel 1 (echo   no Kafka window was running) else (echo   Kafka stopped)

echo.
echo NiFi and Kafka keep their data on disk: the NiFi flow is still there when you
echo start again, and the topic keeps its messages until it is deleted.
echo.
endlocal
exit /b 0
