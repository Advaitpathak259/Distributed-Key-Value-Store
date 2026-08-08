@echo off
echo ===================================================
echo     Launching 3-Node Raft Consensus Cluster
echo ===================================================

if not exist "build\raft_server.exe" (
    echo Error: Build directory or binaries not found. Please build the project first.
    exit /b 1
)

start "Raft Node 1 (Port 8001)" cmd /k "build\raft_server.exe 1 8001 2:8002,3:8003 node_1.wal"
timeout /t 1 > nul

start "Raft Node 2 (Port 8002)" cmd /k "build\raft_server.exe 2 8002 1:8001,3:8003 node_2.wal"
timeout /t 1 > nul

start "Raft Node 3 (Port 8003)" cmd /k "build\raft_server.exe 3 8003 1:8001,2:8002 node_3.wal"
timeout /t 1 > nul

echo.
echo All 3 Raft nodes launched in separate terminals!
echo Launching Interactive Client CLI...
echo.
build\raft_client.exe 8001,8002,8003
