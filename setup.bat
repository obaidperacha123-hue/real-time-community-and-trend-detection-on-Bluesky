@echo off
REM First-time setup + run: starts Kafka, builds the Python env, launches the producer.
REM Output is logged to data\setup.log and data\producer.log
cd /d "%~dp0"
if not exist data mkdir data
set LOG=data\setup.log
echo === Setup started %date% %time% > %LOG%

echo [1/5] Checking Docker...
docker info >nul 2>&1
if errorlevel 1 (
  echo ERROR: Docker Desktop is not running. >> %LOG%
  echo ERROR: Docker Desktop is not running. Start it and run this again.
  pause
  exit /b 1
)
echo Docker OK >> %LOG%

REM Remove any old always-on Spark container (from before Spark became on-demand,
REM or created when the project lived in another folder) - it would restart-loop.
docker rm -f spark-bronze >nul 2>&1

echo [2/5] Starting Kafka containers...
docker compose up -d kafka >> %LOG% 2>&1
if errorlevel 1 (
  echo ERROR: docker compose up failed >> %LOG%
  echo ERROR: docker compose failed - see data\setup.log
  pause
  exit /b 1
)

echo [3/5] Waiting for Kafka to be healthy...
set N=0
:waitloop
set H=
for /f "delims=" %%s in ('docker inspect -f "{{.State.Health.Status}}" kafka 2^>nul') do set H=%%s
if "%H%"=="healthy" goto kafkaok
set /a N=N+1
if %N% geq 60 goto kafkafail
timeout /t 3 /nobreak >nul
goto waitloop
:kafkafail
echo ERROR: Kafka not healthy after 3 minutes (status: %H%) >> %LOG%
docker logs --tail 50 kafka >> %LOG% 2>&1
echo ERROR: Kafka did not become healthy - see data\setup.log
pause
exit /b 1
:kafkaok
echo Kafka healthy >> %LOG%

echo [4/5] Setting up Python environment...
set PY=
where py >nul 2>&1 && set PY=py -3
if not defined PY (where python >nul 2>&1 && set PY=python)
if not defined PY (
  echo ERROR: Python not found >> %LOG%
  echo ERROR: Python not found. Install Python 3.12 from python.org and run this again.
  pause
  exit /b 1
)
%PY% --version >> %LOG% 2>&1
if not exist .venv\Scripts\python.exe %PY% -m venv .venv >> %LOG% 2>&1
.venv\Scripts\python -m pip install --upgrade pip >> %LOG% 2>&1
.venv\Scripts\python -m pip install -r requirements.txt >> %LOG% 2>&1
if errorlevel 1 (
  echo ERROR: pip install failed >> %LOG%
  echo ERROR: pip install failed - see data\setup.log
  pause
  exit /b 1
)
echo Python env OK >> %LOG%

echo [5/5] Starting the producer in its own window...
start "Bluesky producer" /min cmd /c ".venv\Scripts\python -u ingestion\producer.py > data\producer.log 2>&1"
echo Producer started >> %LOG%
echo === Setup finished %date% %time% >> %LOG%

echo.
echo Done! The producer is running in a minimised window called "Bluesky producer".
echo Live log: data\producer.log
echo To stop everything, run stop.bat
timeout /t 15
