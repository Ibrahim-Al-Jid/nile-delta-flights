@echo off
REM Starts NiFi in this window with JAVA_HOME on the JDK 21. Called by start.cmd.
REM %1 = JDK 21 home, %2 = NiFi home
setlocal
set "JAVA_HOME=%~1"
title Nile Delta NiFi
call "%~2\bin\run-nifi.bat"
