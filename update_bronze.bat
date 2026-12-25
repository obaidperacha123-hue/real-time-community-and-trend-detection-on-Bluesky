@echo off
REM Updates the bronze Delta table: makes sure Kafka + producer are running,
REM runs Spark once over everything new in Kafka, then writes a report.
REM Output: data\spark.log (Spark run) and data\bronze_report.txt (query results)
cd /d "%~dp0"
if not exist data mkdir data
set LOG=data\update_bronze.log
echo === Bronze update started %date% %time% > %LOG%

docker info >nul 2>&1
if errorlevel 1 (
  echo ERROR: Docker Desktop is not running. >> %LOG%
  echo ERROR: Docker Desktop is not running. Start it and run this again.
  pause
  exit /b 1
)

REM Remove any old always-on Spark container (from before Spark became on-demand,
REM or created when the project lived in another folder) - it would restart-loop.
docker rm -f spark-bronze >nul 2>&1

echo [1/4] Making sure Kafka is running...
docker compose up -d --wait kafka >> %LOG% 2>&1
if errorlevel 1 (
  echo ERROR: Kafka did not start >> %LOG%
  echo ERROR: Kafka did not start - see data\update_bronze.log
  pause
  exit /b 1
)

echo [2/4] Making sure the producer is running...
tasklist /V /FI "WINDOWTITLE eq Bluesky producer*" | find /I "cmd.exe" >nul
if errorlevel 1 (
  echo Producer not running - starting it, collecting data for 2 minutes >> %LOG%
  start "Bluesky producer" /min cmd /c ".venv\Scripts\python -u ingestion\producer.py >> data\producer.log 2>&1"
  echo      Producer started - collecting data for 2 minutes first...
  timeout /t 120 /nobreak >nul
)

echo [3/4] Running Spark: Kafka -^> bronze Delta table (a few minutes)...
docker compose run --rm spark-bronze > data\spark.log 2>&1
if errorlevel 1 (
  echo ERROR: Spark run failed >> %LOG%
  echo ERROR: Spark run failed - see data\spark.log
  pause
  exit /b 1
)
findstr /C:"done:" data\spark.log >> %LOG%

echo [4/4] Querying the bronze table...
docker compose run --rm spark-bronze /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m --conf spark.ui.enabled=false --packages io.delta:delta-spark_2.12:3.3.2 /app/query_bronze.py > data\bronze_report.txt 2> data\query_stderr.log
echo Report written >> %LOG%
echo === Bronze update finished %date% %time% >> %LOG%

echo.
echo Done. Report: data\bronze_report.txt
echo The producer keeps collecting; run this again any time to add the new data to bronze.
timeout /t 15
