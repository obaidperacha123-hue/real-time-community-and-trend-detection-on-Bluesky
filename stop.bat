@echo off
REM Stops the producer and the Kafka containers (data is kept in the Docker volume).
cd /d "%~dp0"
taskkill /FI "WINDOWTITLE eq Bluesky producer*" /T /F >nul 2>&1
docker compose down
echo Stopped.
timeout /t 5
