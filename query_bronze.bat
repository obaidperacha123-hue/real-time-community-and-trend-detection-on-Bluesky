@echo off
REM Runs the bronze table report and shows it. Spark must be running (update_bronze.bat).
cd /d "%~dp0"
if not exist data mkdir data
docker exec spark-bronze /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m --packages io.delta:delta-spark_2.12:3.3.2 --conf spark.ui.enabled=false /app/query_bronze.py > data\bronze_report.txt 2> data\query_stderr.log
type data\bronze_report.txt
pause
