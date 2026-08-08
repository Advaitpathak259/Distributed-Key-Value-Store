/**
 * Raft KV Store Web UI - Frontend Application Logic
 */

let currentMode = 'live'; // 'live' | 'sim'
let livePollInterval = null;
let activePorts = [8001, 8002, 8003];
let currentClusterState = null;

// Simulator State
class RaftSimCluster {
    constructor() {
        this.term = 1;
        this.leaderId = 1;
        this.nodes = [
            { id: 1, port: 8001, role: 'LEADER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} },
            { id: 2, port: 8002, role: 'FOLLOWER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} },
            { id: 3, port: 8003, role: 'FOLLOWER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} }
        ];
        this.partitioned = false;
    }

    stepTimer() {
        const activeLeader = this.nodes.find(n => n.role === 'LEADER' && n.online);
        if (!activeLeader || Math.random() < 0.3) {
            // Trigger election
            this.term++;
            const candidates = this.nodes.filter(n => n.online);
            if (candidates.length > 0) {
                const newLeader = candidates[Math.floor(Math.random() * candidates.length)];
                this.nodes.forEach(n => {
                    if (n.online) {
                        n.term = this.term;
                        if (n.id === newLeader.id) {
                            n.role = 'LEADER';
                            n.votedFor = n.id;
                        } else {
                            n.role = 'FOLLOWER';
                            n.votedFor = newLeader.id;
                        }
                    }
                });
                this.leaderId = newLeader.id;
            }
        }
    }

    executeCommand(action, key, value) {
        const leader = this.nodes.find(n => n.role === 'LEADER' && n.online);
        if (!leader) {
            return { success: false, message: 'No active leader in cluster!' };
        }

        const logEntry = {
            index: leader.logs.length + 1,
            term: this.term,
            command: JSON.stringify({ type: action, key: key, value: value })
        };

        // Replicate to majority online nodes
        const onlineNodes = this.nodes.filter(n => n.online);
        if (onlineNodes.length >= 2) {
            onlineNodes.forEach(n => {
                n.logs.push(logEntry);
                n.commitIndex = logEntry.index;
                if (action === 'SET') {
                    n.kvStore[key] = value;
                } else if (action === 'DELETE') {
                    delete n.kvStore[key];
                }
            });
            return { success: true, status: 'OK', executedOnPort: leader.port, value: leader.kvStore[key] || value };
        } else {
            return { success: false, message: 'Quorum lost! Cannot commit write.' };
        }
    }
}

const simCluster = new RaftSimCluster();

// DOM Elements
const btnModeLive = document.getElementById('btn-mode-live');
const btnModeSim = document.getElementById('btn-mode-sim');
const btnRefresh = document.getElementById('btn-refresh');
const lastUpdatedEl = document.getElementById('last-updated');

const statLeaderId = document.getElementById('stat-leader-id');
const statCurrentTerm = document.getElementById('stat-current-term');
const statNodesOnline = document.getElementById('stat-nodes-online');
const statLogCount = document.getElementById('stat-log-count');
const statKvCount = document.getElementById('stat-kv-count');

const nodesContainer = document.getElementById('nodes-container');
const traceLog = document.getElementById('trace-log');
const traceStatus = document.getElementById('trace-status');

const kvKeyInput = document.getElementById('kv-key');
const kvValInput = document.getElementById('kv-val');
const btnKvSet = document.getElementById('btn-kv-set');
const btnKvGet = document.getElementById('btn-kv-get');
const btnKvDel = document.getElementById('btn-kv-del');
const kvSearchInput = document.getElementById('kv-search');
const kvTableBody = document.getElementById('kv-table-body');
const kvTableCount = document.getElementById('kv-table-count');

const logEntriesList = document.getElementById('log-entries-list');
const simControlsBar = document.getElementById('sim-controls-bar');
const btnSimTick = document.getElementById('btn-sim-tick');
const btnSimPartition = document.getElementById('btn-sim-partition');
const btnSimReset = document.getElementById('btn-sim-reset');

// Initialize
document.addEventListener('DOMContentLoaded', () => {
    setupEventListeners();
    setMode('live');
});

function setupEventListeners() {
    btnModeLive.addEventListener('click', () => setMode('live'));
    btnModeSim.addEventListener('click', () => setMode('sim'));
    btnRefresh.addEventListener('click', fetchClusterData);

    btnKvSet.addEventListener('click', () => handleKvOperation('SET'));
    btnKvGet.addEventListener('click', () => handleKvOperation('GET'));
    btnKvDel.addEventListener('click', () => handleKvOperation('DELETE'));

    kvSearchInput.addEventListener('input', renderKvTable);

    btnSimTick.addEventListener('click', () => {
        simCluster.stepTimer();
        addTraceLine('Simulated election timer tick.', 'redirect');
        renderDashboard(getSimState());
    });

    btnSimPartition.addEventListener('click', () => {
        simCluster.partitioned = !simCluster.partitioned;
        if (simCluster.partitioned) {
            simCluster.nodes[2].online = false;
            addTraceLine('Network partition split: Node 3 disconnected.', 'error');
        } else {
            simCluster.nodes[2].online = true;
            addTraceLine('Network partition healed: Node 3 reconnected.', 'success');
        }
        renderDashboard(getSimState());
    });

    btnSimReset.addEventListener('click', () => {
        simCluster.term = 1;
        simCluster.leaderId = 1;
        simCluster.partitioned = false;
        simCluster.nodes = [
            { id: 1, port: 8001, role: 'LEADER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} },
            { id: 2, port: 8002, role: 'FOLLOWER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} },
            { id: 3, port: 8003, role: 'FOLLOWER', term: 1, votedFor: 1, commitIndex: 0, online: true, logs: [], kvStore: {} }
        ];
        addTraceLine('Simulator reset to initial state.', 'redirect');
        renderDashboard(getSimState());
    });
}

function setMode(mode) {
    currentMode = mode;
    if (mode === 'live') {
        btnModeLive.classList.add('active');
        btnModeSim.classList.remove('active');
        simControlsBar.classList.add('hidden');
        lastUpdatedEl.textContent = 'Auto-refreshing (1s)';
        fetchClusterData();
        if (!livePollInterval) {
            livePollInterval = setInterval(fetchClusterData, 1000);
        }
    } else {
        btnModeLive.classList.remove('active');
        btnModeSim.classList.add('active');
        simControlsBar.classList.remove('hidden');
        lastUpdatedEl.textContent = 'Simulator Mode';
        if (livePollInterval) {
            clearInterval(livePollInterval);
            livePollInterval = null;
        }
        renderDashboard(getSimState());
    }
}

async function fetchClusterData() {
    if (currentMode !== 'live') return;
    try {
        const response = await fetch(`/api/cluster/status?ports=${activePorts.join(',')}`);
        if (response.ok) {
            const data = await response.json();
            currentClusterState = data.nodes;
            renderDashboard(data.nodes);
            lastUpdatedEl.textContent = `Updated ${new Date().toLocaleTimeString()}`;
        } else {
            renderOfflineState();
        }
    } catch (err) {
        renderOfflineState();
    }
}

function getSimState() {
    return simCluster.nodes.map(n => ({
        id: n.id,
        port: n.port,
        online: n.online,
        role: n.role,
        currentTerm: n.term,
        votedFor: n.votedFor,
        leaderId: simCluster.leaderId,
        commitIndex: n.commitIndex,
        lastApplied: n.commitIndex,
        logSize: n.logs.length,
        kvStore: Object.entries(n.kvStore).map(([k, v]) => ({ key: k, value: v })),
        logs: n.logs
    }));
}

function renderDashboard(nodes) {
    currentClusterState = nodes;
    const onlineNodes = nodes.filter(n => n.online);
    const leaderNode = nodes.find(n => n.role === 'LEADER' && n.online);

    // Overview Stats
    statLeaderId.textContent = leaderNode ? `Node ${leaderNode.id} (: ${leaderNode.port})` : 'No Leader';
    statLeaderId.className = leaderNode ? 'stat-value highlight' : 'stat-value';

    const maxTerm = Math.max(0, ...nodes.map(n => n.currentTerm));
    statCurrentTerm.textContent = `Term ${maxTerm}`;

    statNodesOnline.textContent = `${onlineNodes.length} / ${nodes.length} Nodes`;

    const maxLogs = Math.max(0, ...nodes.map(n => n.logSize));
    statLogCount.textContent = `${maxLogs} Entries`;

    const kvItems = leaderNode ? leaderNode.kvStore : (nodes[0] ? nodes[0].kvStore : []);
    statKvCount.textContent = `${kvItems.length} Keys`;

    // Render Node Cards
    renderNodeCards(nodes);

    // Render KV Table
    renderKvTable();

    // Render Logs
    renderLogsTimeline(leaderNode ? leaderNode.logs : (nodes[0] ? nodes[0].logs : []));
}

function renderNodeCards(nodes) {
    nodesContainer.innerHTML = '';
    nodes.forEach(node => {
        const card = document.createElement('div');
        const roleClass = node.online ? `role-${node.role.toLowerCase()}` : 'offline';
        card.className = `node-card ${roleClass}`;

        const isLeader = node.role === 'LEADER' && node.online;

        card.innerHTML = `
            <div class="node-card-header">
                <div class="node-title-group">
                    <span class="node-name">Node ${node.id}</span>
                    <span class="node-port">:${node.port}</span>
                </div>
                <span class="role-pill ${node.online ? node.role : 'OFFLINE'}">${node.online ? node.role : 'OFFLINE'}</span>
            </div>

            <div class="node-metrics">
                <div class="metric-item">
                    <span class="metric-name">Term</span>
                    <span class="metric-val">${node.currentTerm}</span>
                </div>
                <div class="metric-item">
                    <span class="metric-name">Voted For</span>
                    <span class="metric-val">${node.votedFor > 0 ? 'Node ' + node.votedFor : 'None'}</span>
                </div>
                <div class="metric-item">
                    <span class="metric-name">Commit idx</span>
                    <span class="metric-val">${node.commitIndex}</span>
                </div>
            </div>

            <div class="heartbeat-bar">
                <div>
                    ${isLeader ? '<span class="pulse-indicator"></span>Sending Heartbeats (50ms)' : node.online ? 'Heartbeat OK' : 'No Signal'}
                </div>
                <div>Log size: ${node.logSize}</div>
            </div>
        `;
        nodesContainer.appendChild(card);
    });
}

function renderKvTable() {
    if (!currentClusterState) return;
    const leaderNode = currentClusterState.find(n => n.role === 'LEADER' && n.online) || currentClusterState[0];
    const items = leaderNode ? leaderNode.kvStore : [];

    const filterText = kvSearchInput.value.trim().toLowerCase();
    const filtered = items.filter(item => item.key.toLowerCase().includes(filterText));

    kvTableCount.textContent = `${filtered.length} Items`;

    if (filtered.length === 0) {
        kvTableBody.innerHTML = `
            <tr>
                <td colspan="4" class="empty-table">
                    ${filterText ? 'No matching keys found.' : 'No key-value entries committed yet. Use SET above.'}
                </td>
            </tr>
        `;
        return;
    }

    kvTableBody.innerHTML = filtered.map(item => `
        <tr>
            <td class="key-cell">${escapeHtml(item.key)}</td>
            <td class="val-cell" title="${escapeHtml(item.value)}">${escapeHtml(item.value)}</td>
            <td><span class="badge quorum">COMMITTED</span></td>
            <td>
                <button class="btn btn-secondary btn-sm" onclick="populateGet('${escapeHtml(item.key)}')">Inspect</button>
            </td>
        </tr>
    `).join('');
}

function renderLogsTimeline(logs) {
    if (!logs || logs.length === 0) {
        logEntriesList.innerHTML = '<div class="empty-log">Log is empty. Commit operations to view replicated entries.</div>';
        return;
    }

    logEntriesList.innerHTML = logs.slice().reverse().map(entry => {
        let cmdDisplay = entry.command;
        try {
            const parsed = JSON.parse(entry.command);
            cmdDisplay = `${parsed.type} [${parsed.key}] ${parsed.value ? '= "' + parsed.value + '"' : ''}`;
        } catch (e) {}

        return `
            <div class="log-item">
                <div class="log-item-left">
                    <span class="log-index">#${entry.index}</span>
                    <span class="log-term">Term ${entry.term}</span>
                    <span class="log-cmd">${escapeHtml(cmdDisplay)}</span>
                </div>
                <div class="log-item-right">
                    <span class="log-commit-badge">✓ Quorum Replicated</span>
                </div>
            </div>
        `;
    }).join('');
}

async function handleKvOperation(action) {
    const key = kvKeyInput.value.trim();
    const value = kvValInput.value.trim();

    if (!key) {
        showToast('Please specify a Key name.', 'warning');
        return;
    }

    if (action === 'SET' && !value) {
        showToast('Please specify a Value for SET operation.', 'warning');
        return;
    }

    traceStatus.textContent = 'Processing';
    addTraceLine(`Sending ${action} operation for key [${key}]...`, 'line');

    if (currentMode === 'live') {
        try {
            const res = await fetch('/api/kv/command', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ action, key, value, ports: activePorts })
            });
            const data = await res.json();
            if (data.success) {
                showToast(`Success: ${action} [${key}] executed on port ${data.executedOnPort}`, 'success');
                addTraceLine(`SUCCESS: Executed ${action} [${key}] on Leader at Port ${data.executedOnPort}`, 'success');
                if (action === 'GET') {
                    kvValInput.value = data.value || '';
                }
                fetchClusterData();
            } else {
                showToast(data.message || 'Operation failed', 'error');
                addTraceLine(`ERROR: ${data.message}`, 'error');
                if (data.attempts) {
                    data.attempts.forEach(att => addTraceLine(`  ↳ ${att}`, 'redirect'));
                }
            }
        } catch (err) {
            showToast('Gateway connection error', 'error');
            addTraceLine(`HTTP Error connecting to gateway backend.`, 'error');
        }
    } else {
        // Simulator mode
        const result = simCluster.executeCommand(action, key, value);
        if (result.success) {
            showToast(`Simulated: ${action} [${key}] committed across quorum.`, 'success');
            addTraceLine(`SIMULATOR SUCCESS: Replicated log index #${simCluster.nodes[0].commitIndex} across majority quorum.`, 'success');
            if (action === 'GET') {
                kvValInput.value = result.value || '';
            }
            renderDashboard(getSimState());
        } else {
            showToast(result.message, 'error');
            addTraceLine(`SIMULATOR ERROR: ${result.message}`, 'error');
        }
    }
    traceStatus.textContent = 'Idle';
}

function populateGet(key) {
    kvKeyInput.value = key;
    handleKvOperation('GET');
}

function renderOfflineState() {
    statLeaderId.textContent = 'No Gateway / Cluster';
    statLeaderId.className = 'stat-value';
    statNodesOnline.textContent = '0 / 3 Nodes Online';
    nodesContainer.innerHTML = `
        <div style="background: rgba(239, 68, 68, 0.1); border: 1px solid rgba(239, 68, 68, 0.3); border-radius: 12px; padding: 1.25rem; text-align: center;">
            <p style="color: #f87171; font-weight: 700; margin-bottom: 0.5rem;">C++ Cluster Offline</p>
            <p style="color: #94a3b8; font-size: 0.825rem; margin-bottom: 1rem;">No active C++ Raft server processes detected on ports 8001-8003, or gateway is disconnected.</p>
            <button class="btn btn-secondary btn-sm" onclick="setMode('sim')">Switch to Visual Simulator Mode</button>
        </div>
    `;
}

function addTraceLine(text, type = 'line') {
    const div = document.createElement('div');
    div.className = `trace-line ${type}`;
    div.textContent = `> ${text}`;
    traceLog.appendChild(div);
    traceLog.scrollTop = traceLog.scrollHeight;
}

function showToast(msg, type = 'info') {
    const container = document.getElementById('toast-container');
    const toast = document.createElement('div');
    toast.className = `toast ${type}`;
    toast.innerHTML = `<span>${type === 'success' ? '✅' : type === 'error' ? '❌' : '⚠️'}</span> ${escapeHtml(msg)}`;
    container.appendChild(toast);
    setTimeout(() => toast.remove(), 4000);
}

function escapeHtml(str) {
    if (!str) return '';
    return String(str)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#039;');
}
