@echo off
REM Starts the Spark bronze job, waits for a few micro-batches, then writes a report.
REM Output: data\spark.log (job log) and data\bronze_report.txt (query results)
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

echo [1/4] Making sure Kafka and the producer are running...
docker compose up -d kafka kafka-ui >> %LOG% 2>&1
tasklist /V /FI "WINDOWTITLE eq Bluesky producer*" | find /I "cmd.exe" >nul
if errorlevel 1 (
  echo Producer not running - starting it >> %LOG%
  start "Bluesky producer" /min cmd /c ".venv\Scripts\python -u ingestion\producer.py >> data\producer.log 2>&1"
)

echo [2/4] Starting Spark (first run downloads ~1 GB of image + jars, can take several minutes)...
docker compose up -d spark-bronze >> %LOG% 2>&1
if errorlevel 1 (
  echo ERROR: could not start spark-bronze >> %LOG%
  echo ERROR: could not start Spark - see data\update_bronze.log
  pause
  exit /b 1
)

echo [3/4] Letting the stream run for 4 minutes...
timeout /t 240 /nobreak >nul
docker logs spark-bronze > data\spark.log 2>&1

echo [4/4] Querying the bronze Delta table...
docker exec spark-bronze /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m --packages io.delta:delta-spark_2.12:3.3.2 --conf spark.ui.enabled=false /app/query_bronze.py > data\bronze_report.txt 2> data\query_stderr.log
echo Report written >> %LOG%
echo === Bronze update finished %date% %time% >> %LOG%

echo.
echo Done. Spark is still streaming in the background.
echo Report: data\bronze_report.txt    Spark UI: http://localhost:4050
timeout /t 15
