@echo off
REM Starts the Spark job in this window with JAVA_HOME on the JDK 1.8. Called by start.cmd.
REM %1 = JDK 1.8 home, %2 = Spark home, %3 = project root, %4 = checkpoint folder
setlocal
set "JAVA_HOME=%~1"
title Nile Delta Spark
cd /d "%~3"
call "%~2\bin\spark-submit.cmd" --master local[*] ^
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 ^
  "%~3\spark\flights_stream.py" ^
  --bootstrap-servers localhost:9092 ^
  --topic flights-egypt ^
  --checkpoint "%~4" ^
  --starting-offsets earliest ^
  --output-mode update ^
  --pretty
