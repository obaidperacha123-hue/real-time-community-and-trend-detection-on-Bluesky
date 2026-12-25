@echo off
REM Stops the producer and all containers (Kafka, Kafka UI, Spark). Data is kept in Docker volumes.
cd /d "%~dp0"
taskkill /FI "WINDOWTITLE eq Bluesky producer*" /T /F >nul 2>&1
docker compose --profile ui down
echo Stopped.
timeout /t 5
