@echo off
REM Starts the Kafka broker in this window. Called by start.cmd, not by hand.
REM %1 = Kafka home, for example C:\kafka
setlocal
set "KAFKA_HOME=%~1"
set "KAFKA_HEAP_OPTS=-Xmx512m -Xms256m"
title Nile Delta Kafka
call "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" "%KAFKA_HOME%\config\kraft\server.properties"
