# 🚀 Distributed Key-Value Store with Raft Consensus Engine in C++

A production-grade, highly performant distributed key-value store built in C++17 powered by the **Raft Consensus Protocol**. The system guarantees strong linearizable consistency, log replication across cluster nodes, crash resiliency via disk Write-Ahead Logging (WAL), automatic leader election, and leader redirection.

---

## 🌟 Key Architecture & Distributed Systems Concepts

- **Raft Consensus Protocol**:
  - **State Machine**: Nodes transition between `FOLLOWER`, `CANDIDATE`, and `LEADER`.
  - **Randomized Election Timeout**: Timers ($150\text{ms} - 300\text{ms}$) prevent split-vote scenarios.
  - **Heartbeats**: Periodic heartbeat messages ($50\text{ms}$) sent by Leader to enforce authority and replicate logs.
  - **Majority Quorum**: Write operations (`SET`, `DELETE`) are committed only after replication on a strict majority ($\lfloor N/2 \rfloor + 1$) of nodes.
- **Persistence & Crash Recovery (WAL)**:
  - Persistent state (`currentTerm`, `votedFor`, and log entries) written to disk (`.wal` file).
  - On node crash and reboot, the WAL is replayed to restore state seamlessly.
- **Cross-Platform Winsock/POSIX Networking**:
  - High-performance length-prefixed binary TCP socket server/client layer.
  - JSON RPC messaging for inter-node communication and client operations.
- **Interactive Client CLI**:
  - Auto-discovers cluster topology and transparently redirects operations (`SET`, `GET`, `DELETE`) to the active Leader node.

---

## 📂 Project Structure

```
raft-kv-store/
├── CMakeLists.txt              # CMake build configuration
├── README.md                   # Project documentation
├── scripts/
│   └── run_cluster.bat         # Automated 3-node cluster launcher script for Windows
└── src/
    ├── net/                    # Networking & Serialization layer
    │   ├── Json.hpp            # Lightweight JSON serializer/parser
    │   ├── Socket.hpp          # Cross-platform TCP socket wrapper (Winsock/POSIX)
    │   └── Socket.cpp
    ├── raft/                   # Core Raft Consensus Protocol
    │   ├── RaftTypes.hpp       # LogEntry, RPC args/replies definitions
    │   ├── RaftNode.hpp        # State machine & timer loops
    │   └── RaftNode.cpp
    ├── storage/                # Persistence & In-Memory KV store
    │   ├── KVStore.hpp         # Thread-safe KV state machine
    │   ├── KVStore.cpp
    │   ├── WALManager.hpp      # Write-Ahead Log disk persistence
    │   └── WALManager.cpp
    ├── server/
    │   └── server_main.cpp     # Cluster node process main entry
    └── client/
        └── client_main.cpp     # Interactive Client CLI
```

---

## 🛠️ Build & Run Instructions

### Prerequisites
- **Compiler**: GCC / MinGW with C++17 support (or MSVC / Clang)
- **Build System**: CMake 3.15+

### Step 1: Build the Project
Open terminal in the project directory:

```bash
mkdir build
cd build
cmake .. -G "MinGW Makefiles"
cmake --build .
```

This generates two executables:
- `build/raft_server.exe`
- `build/raft_client.exe`

---

## 🧪 Testing Leader Election & Replication

### Option A: Launch Cluster with Web UI Dashboard (Recommended)
Run the UI launcher batch script from the root directory:

```cmd
scripts\run_ui.bat
```

Or run the gateway server manually:
```cmd
python web_gateway.py
```
Then open `http://localhost:8080` in your browser.

The Web UI features:
- **Real-time Topology Monitor**: Live visualization of cluster node roles (`LEADER`, `FOLLOWER`, `CANDIDATE`), terms, heartbeat pulses, and commit indices.
- **Interactive KV Store Workbench**: Form interface to execute `SET`, `GET`, and `DELETE` commands, with live state machine search and JSON formatting.
- **Raft Log Timeline Inspector**: Replicated Write-Ahead Log (WAL) inspector showing term, index, and quorum commit status.
- **Visual Raft Simulator**: Standalone interactive browser simulator to test node elections, partitions, and network step-by-step.

---

### Option B: Automatic 3-Node Cluster CLI Launch (Windows)
Run the provided batch script from the root directory:

```cmd
scripts\run_cluster.bat
```

This launches:
1. Node 1 on port `8001`
2. Node 2 on port `8002`
3. Node 3 on port `8003`
4. Interactive Client CLI in the primary window.

---

### Option B: Manual Cluster Launch

Open 3 separate terminals for each node:

**Terminal 1 (Node 1)**:
```cmd
build\raft_server.exe 1 8001 2:8002,3:8003 node_1.wal
```

**Terminal 2 (Node 2)**:
```cmd
build\raft_server.exe 2 8002 1:8001,3:8003 node_2.wal
```

**Terminal 3 (Node 3)**:
```cmd
build\raft_server.exe 3 8003 1:8001,2:8002 node_3.wal
```

**Terminal 4 (Client CLI)**:
```cmd
build\raft_client.exe 8001,8002,8003
```

---

## 💻 Sample Client Operations

```text
raft-kv (8001)> SET user:101 "Alice"
[Port 8001] Not Leader. Redirecting...
SUCCESS: Set [user:101] = "Alice"

raft-kv (8002)> GET user:101
VALUE: "Alice"

raft-kv (8002)> SET status "Active"
SUCCESS: Set [status] = "Active"

raft-kv (8002)> DELETE user:101
SUCCESS: Deleted [user:101]
```

---

## ⚡ Simulating Node Failures & Resiliency

1. **Leader Crash Test**:
   - Close the terminal window of the elected **LEADER** node.
   - Observe remaining 2 nodes detect missing heartbeats within $150\text{ms}-300\text{ms}$ and elect a new Leader automatically!
   - Continue running `SET` and `GET` commands without data loss.
2. **Node Recovery Test**:
   - Relaunch the crashed node.
   - The node replays `node_X.wal` on startup, receives missing `AppendEntries` from the active Leader, and catches up to the cluster!
