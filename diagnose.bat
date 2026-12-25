@echo off
REM Collects health info (disk, memory, containers, logs) into data\diag.txt
cd /d "%~dp0"
if not exist data mkdir data
set OUT=data\diag.txt
echo === Diagnostics %date% %time% > %OUT%
echo. >> %OUT%
echo ===== FREE DISK SPACE ===== >> %OUT%
powershell -NoProfile -Command "Get-PSDrive -PSProvider FileSystem | Where-Object { $_.Used -ne $null } | Select-Object Name,@{n='UsedGB';e={[math]::Round($_.Used/1GB,1)}},@{n='FreeGB';e={[math]::Round($_.Free/1GB,1)}} | Format-Table -AutoSize | Out-String" >> %OUT% 2>&1
echo ===== DOCKER DISK IMAGE LOCATION ===== >> %OUT%
powershell -NoProfile -Command "Get-ChildItem -Path C:\Users\$env:USERNAME\AppData\Local\Docker\wsl,D:\ -Recurse -Depth 4 -Filter *.vhdx -ErrorAction SilentlyContinue | Select-Object FullName,@{n='SizeGB';e={[math]::Round($_.Length/1GB,1)}} | Format-Table -AutoSize | Out-String -Width 200" >> %OUT% 2>&1
echo ===== MEMORY ===== >> %OUT%
powershell -NoProfile -Command "$o=Get-CimInstance Win32_OperatingSystem; 'TotalGB={0:N1} FreeGB={1:N1}' -f ($o.TotalVisibleMemorySize/1MB),($o.FreePhysicalMemory/1MB)" >> %OUT% 2>&1
echo. >> %OUT%
echo ===== CONTAINERS ===== >> %OUT%
docker ps -a --format "table {{.Names}}\t{{.Status}}" >> %OUT% 2>&1
echo. >> %OUT%
echo ===== CONTAINER CPU/MEMORY ===== >> %OUT%
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" >> %OUT% 2>&1
echo. >> %OUT%
echo ===== DOCKER DISK USAGE ===== >> %OUT%
docker system df >> %OUT% 2>&1
echo. >> %OUT%
echo ===== DISK INSIDE DOCKER VM (kafka data dir) ===== >> %OUT%
docker exec kafka df -h /var/lib/kafka/data >> %OUT% 2>&1
docker exec kafka du -sh /var/lib/kafka/data >> %OUT% 2>&1
echo. >> %OUT%
echo ===== KAFKA LOG (last 60 lines) ===== >> %OUT%
docker logs --tail 60 kafka >> %OUT% 2>&1
echo. >> %OUT%
echo ===== SPARK LOG (last 60 lines) ===== >> %OUT%
docker logs --tail 60 spark-bronze >> %OUT% 2>&1
echo === done === >> %OUT%
