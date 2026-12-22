@echo off
REM ==========================================================================
REM  Flights over the Nile Delta: start the whole pipeline on Windows.
REM
REM  What this script does:
REM    1. checks the JDKs, NiFi, Kafka, Spark and PySpark it needs, and says
REM       plainly what is missing instead of failing somewhere later
REM    2. starts the Kafka broker in KRaft mode and waits for it to answer
REM    3. creates the topic flights-egypt if it does not exist
REM    4. starts NiFi with JAVA_HOME on the JDK 21 and waits for the UI
REM    5. starts the Spark job with JAVA_HOME on the JDK 1.8
REM    6. prints what a person still has to do by hand
REM
REM  What this script cannot do: import a NiFi template, press Start on the
REM  processors, or take the screenshots. Those are UI actions and evidence,
REM  and the list at the end says so.
REM
REM  Edit the block below once for this machine, then run:  scripts\start.cmd
REM ==========================================================================
setlocal EnableExtensions EnableDelayedExpansion
title Nile Delta Flights - start

set "PROJECT_ROOT=%~dp0.."
set "NIFI_HOME=C:\nifi-1.28.1"
set "KAFKA_HOME=C:\kafka"
set "JDK21_HOME=C:\Program Files\Java\jdk-21"
set "JDK8_HOME=C:\Program Files\Java\jdk1.8.0_202"
set "SPARK_HOME=C:\spark-3.2.4-bin-hadoop2.7"
set "PYTHON=python"
set "TOPIC=flights-egypt"
set "BOOTSTRAP=localhost:9092"
set "CHECKPOINT=%PROJECT_ROOT%\checkpoint\flights-egypt"
REM Set FRESH=1 to delete the checkpoint first and replay the topic from the start.
REM Leave it at 0 to resume from the last committed offset.
set "FRESH=0"
set "NIFI_URL=http://localhost:8080/nifi"

echo.
echo ==== 1. checking what this needs ====
set "MISSING="
if exist "%JDK21_HOME%\bin\java.exe" (echo   ok    JDK 21 for NiFi: %JDK21_HOME%) else (set "MISSING=!MISSING! JDK 21")
if exist "%JDK8_HOME%\bin\java.exe"  (echo   ok    JDK 1.8 for Spark: %JDK8_HOME%) else (set "MISSING=!MISSING! JDK 1.8")
if exist "%NIFI_HOME%\bin\run-nifi.bat" (echo   ok    NiFi 1.28.1: %NIFI_HOME%) else (set "MISSING=!MISSING! NiFi 1.28.1")
if exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (echo   ok    Kafka: %KAFKA_HOME%) else (set "MISSING=!MISSING! Kafka")
if exist "%KAFKA_HOME%\config\kraft\server.properties" (echo   ok    Kafka KRaft config) else (set "MISSING=!MISSING! Kafka KRaft config")
if exist "%SPARK_HOME%\bin\spark-submit.cmd" (echo   ok    Spark: %SPARK_HOME%) else (set "MISSING=!MISSING! Spark 3.2.4")
if exist "%PROJECT_ROOT%\spark\flights_stream.py" (echo   ok    the Spark job: spark\flights_stream.py) else (set "MISSING=!MISSING! spark\flights_stream.py")

%PYTHON% -c "import sys" >nul 2>&1
if errorlevel 1 (set "MISSING=!MISSING! Python") else (echo   ok    Python: & %PYTHON% --version)
%PYTHON% -c "import pyspark,sys; sys.exit(0 if pyspark.__version__.startswith('3.2') else 1)" >nul 2>&1
if errorlevel 1 (set "MISSING=!MISSING! pyspark 3.2.4") else (echo   ok    pyspark 3.2.x)

where curl >nul 2>&1
if errorlevel 1 (set "MISSING=!MISSING! curl") else (echo   ok    curl, used to wait for the NiFi UI)

if not "!MISSING!"=="" (
  echo.
  echo   MISSING:!MISSING!
  echo.
  echo   Install what is listed above, then set its path in the block at the top
  echo   of this file. Nothing was started.
  echo   Versions the project uses: JDK 21 for NiFi, JDK 1.8 for Spark,
  echo   NiFi 1.28.1, Kafka 3.9.0, Spark 3.2.4 on Scala 2.12, Python 3.10.11.
  exit /b 1
)

echo.
echo ==== 2. Kafka, KRaft mode ====
if not exist "%KAFKA_HOME%\kraft-formatted.marker" (
  echo   first run on this Kafka, formatting the KRaft storage
  for /f "tokens=*" %%i in ('call "%KAFKA_HOME%\bin\windows\kafka-storage.bat" random-uuid') do set "CLUSTER_ID=%%i"
  call "%KAFKA_HOME%\bin\windows\kafka-storage.bat" format -t !CLUSTER_ID! -c "%KAFKA_HOME%\config\kraft\server.properties" --standalone
  if errorlevel 1 (echo   formatting failed, stopping & exit /b 1)
  echo formatted with cluster id !CLUSTER_ID!> "%KAFKA_HOME%\kraft-formatted.marker"
) else (
  echo   KRaft storage already formatted
)
start "Nile Delta Kafka" "%PROJECT_ROOT%\scripts\windows\run-kafka.cmd" "%KAFKA_HOME%"
echo   waiting for the broker on %BOOTSTRAP%
set "BROKER_UP=0"
for /l %%s in (1,1,45) do (
  call "%KAFKA_HOME%\bin\windows\kafka-broker-api-versions.bat" --bootstrap-server %BOOTSTRAP% >nul 2>&1
  if not errorlevel 1 (set "BROKER_UP=1" & goto :broker_ready)
  timeout /t 2 /nobreak >nul
)
:broker_ready
if "!BROKER_UP!"=="0" (
  echo   the broker did not answer within 90 seconds. Check the Kafka window.
  exit /b 1
)
echo   broker is answering

echo.
echo ==== 3. the topic ====
call "%KAFKA_HOME%\bin\windows\kafka-topics.bat" --bootstrap-server %BOOTSTRAP% --list | findstr /x /c:"%TOPIC%" >nul 2>&1
if errorlevel 1 (
  echo   running: kafka-topics.bat --bootstrap-server %BOOTSTRAP% --create --topic %TOPIC% --partitions 1 --replication-factor 1
  call "%KAFKA_HOME%\bin\windows\kafka-topics.bat" --bootstrap-server %BOOTSTRAP% --create --topic %TOPIC% --partitions 1 --replication-factor 1
) else (
  echo   topic %TOPIC% already exists
)
call "%KAFKA_HOME%\bin\windows\kafka-topics.bat" --bootstrap-server %BOOTSTRAP% --describe --topic %TOPIC%

echo.
echo ==== 4. NiFi, with JAVA_HOME on the JDK 21 ====
start "Nile Delta NiFi" "%PROJECT_ROOT%\scripts\windows\run-nifi.cmd" "%JDK21_HOME%" "%NIFI_HOME%"
echo   waiting for %NIFI_URL%, this takes a minute or two
set "NIFI_UP=0"
for /l %%s in (1,1,90) do (
  curl -s -o nul --max-time 3 %NIFI_URL% && (set "NIFI_UP=1" & goto :nifi_ready)
  timeout /t 2 /nobreak >nul
)
:nifi_ready
if "!NIFI_UP!"=="1" (
  echo   the NiFi UI is answering
  start "" %NIFI_URL%
) else (
  echo   the NiFi UI did not answer within three minutes. Check the NiFi window,
  echo   and check that JAVA_HOME in it points at the JDK 21.
)

echo.
echo ==== 5. the Spark job, with JAVA_HOME on the JDK 1.8 ====
if "%FRESH%"=="1" (
  if exist "%CHECKPOINT%" (
    echo   FRESH=1, removing %CHECKPOINT% so the topic is replayed from the start
    rmdir /s /q "%CHECKPOINT%"
  )
)
if not exist "%CHECKPOINT%" mkdir "%CHECKPOINT%"
start "Nile Delta Spark" "%PROJECT_ROOT%\scripts\windows\run-spark.cmd" "%JDK8_HOME%" "%SPARK_HOME%" "%PROJECT_ROOT%" "%CHECKPOINT%"
echo   Spark is starting in its own window, checkpoint: %CHECKPOINT%

echo.
echo ==== what a person still does by hand ====
echo   1. The first time on this machine: import nifi\template\flights-egypt-nile-delta.xml
echo      in the NiFi UI, then add it to the canvas.
echo   2. Press Start on the processors, InvokeHTTP first, and leave GetFile stopped
echo      unless you are running the offline fallback.
echo   3. Take the screenshots the hand-in asks for. They are evidence, so they
echo      are taken by hand: canvas, filter relationships, controller services,
echo      console consumer, Spark console, and the back pressure test.
echo.
echo   To stop everything this script started:  scripts\stop.cmd
echo.
endlocal
exit /b 0
