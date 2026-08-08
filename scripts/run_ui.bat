@echo off
echo ===================================================
echo   Launching Raft Cluster with Web UI Dashboard
echo ===================================================

if not exist "build\raft_server.exe" (
    echo Error: Binaries not found. Building project now...
    cmake -B build -G "MinGW Makefiles"
    cmake --build build
)

start "Raft Node 1 (Port 8001)" cmd /k "build\raft_server.exe 1 8001 2:8002,3:8003 node_1.wal"
timeout /t 1 > nul

start "Raft Node 2 (Port 8002)" cmd /k "build\raft_server.exe 2 8002 1:8001,3:8003 node_2.wal"
timeout /t 1 > nul

start "Raft Node 3 (Port 8003)" cmd /k "build\raft_server.exe 3 8003 1:8001,2:8002 node_3.wal"
timeout /t 1 > nul

echo.
echo Launching Python Web Gateway Server...
echo.

python web_gateway.py

