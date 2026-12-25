@echo off
REM Prints the bronze table report (does not ingest new data; use update_bronze.bat for that).
cd /d "%~dp0"
if not exist data mkdir data
docker compose run --rm spark-bronze /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m --conf spark.ui.enabled=false --packages io.delta:delta-spark_2.12:3.3.2 /app/query_bronze.py > data\bronze_report.txt 2> data\query_stderr.log
type data\bronze_report.txt
pause
