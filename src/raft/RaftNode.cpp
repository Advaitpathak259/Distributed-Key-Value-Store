#include "RaftNode.hpp"
#include <iostream>
#include <sstream>
#include <algorithm>

namespace raft {

RaftNode::RaftNode(int nodeId, int port, const std::vector<PeerInfo>& peers, const std::string& walPath)
    : nodeId_(nodeId), port_(port), peers_(peers), wal_(walPath), rng_(std::random_device{}()) {
    
    // Load WAL persistent state
    PersistentState state = wal_.loadState();
    currentTerm_ = state.currentTerm;
    votedFor_ = state.votedFor;
    log_ = state.log;

    // Ensure dummy entry 0 at index 0 for 1-based indexing clarity
    if (log_.empty()) {
        LogEntry dummy;
        dummy.term = 0;
        dummy.index = 0;
        dummy.command = "";
        log_.push_back(dummy);
        updatePersistedState();
    }

    lastHeartbeatTime_ = std::chrono::steady_clock::now();
}

RaftNode::~RaftNode() {
    stop();
}

void RaftNode::start() {
    if (running_) return;
    running_ = true;

    serverThread_ = std::thread(&RaftNode::runServerLoop, this);
    electionThread_ = std::thread(&RaftNode::runElectionTimerLoop, this);
    heartbeatThread_ = std::thread(&RaftNode::runHeartbeatLoop, this);

    std::cout << "[Node " << nodeId_ << "] Started Raft Node on Port " << port_ 
              << " with " << peers_.size() << " peers." << std::endl;
}

void RaftNode::stop() {
    if (!running_) return;
    running_ = false;

    if (serverSocket_) {
        serverSocket_->closeSocket();
    }

    if (serverThread_.joinable()) serverThread_.join();
    if (electionThread_.joinable()) electionThread_.join();
    if (heartbeatThread_.joinable()) heartbeatThread_.join();

    std::cout << "[Node " << nodeId_ << "] Stopped Raft Node." << std::endl;
}

size_t RaftNode::getLogSize() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return log_.size() - 1; // Exclude dummy entry 0
}

std::chrono::milliseconds RaftNode::getRandomElectionTimeout() {
    std::uniform_int_distribution<int> dist(150, 300);
    return std::chrono::milliseconds(dist(rng_));
}

void RaftNode::updatePersistedState() {
    wal_.saveState(currentTerm_, votedFor_, log_);
}

void RaftNode::runServerLoop() {
    serverSocket_ = std::make_unique<Socket>();
    if (!serverSocket_->bindAndListen(port_)) {
        std::cerr << "[Node " << nodeId_ << "] Failed to bind server socket on port " << port_ << std::endl;
        return;
    }

    while (running_) {
        auto clientSocket = serverSocket_->acceptClient();
        if (!clientSocket || !clientSocket->isValid()) continue;

        // Handle connection in worker thread
        std::thread([this, sock = std::move(clientSocket)]() mutable {
            std::string req = sock->receiveData();
            if (!req.empty()) {
                std::string resp = handleRPCMessage(req);
                sock->sendData(resp);
            }
        }).detach();
    }
}

std::string RaftNode::handleRPCMessage(const std::string& rawMsg) {
    JsonObject obj = JsonObject::deserialize(rawMsg);
    std::string rpc = obj.get("rpc");

    if (rpc == "RequestVoteArgs") {
        RequestVoteArgs args = RequestVoteArgs::deserialize(obj);
        RequestVoteReply reply = handleRequestVote(args);
        return reply.serialize();
    } else if (rpc == "AppendEntriesArgs") {
        AppendEntriesArgs args = AppendEntriesArgs::deserialize(obj);
        AppendEntriesReply reply = handleAppendEntries(args);
        return reply.serialize();
    } else if (rpc == "ClientQuery") {
        std::string action = obj.get("action");
        if (action == "GET") {
            std::string key = obj.get("key");
            auto val = getClientValue(key);
            JsonObject resp;
            if (val.has_value()) {
                resp.set("status", "OK");
                resp.set("value", val.value());
            } else {
                resp.set("status", "KEY_NOT_FOUND");
            }
            return resp.serialize();
        } else { // SET / DELETE
            Command cmd;
            cmd.type = (action == "SET") ? CommandType::SET : CommandType::DEL;
            cmd.key = obj.get("key");
            cmd.value = obj.get("value");
            
            std::string result = executeClientCommand(cmd);
            JsonObject resp;
            resp.set("status", result);
            if (result != "OK") {
                std::lock_guard<std::mutex> lock(mutex_);
                resp.setInt("leaderId", leaderId_);
            }
            return resp.serialize();
        }
    } else if (rpc == "StatusQuery") {
        std::lock_guard<std::mutex> lock(mutex_);
        JsonObject resp;
        resp.set("status", "OK");
        resp.setInt("nodeId", nodeId_);
        
        std::string roleStr = "FOLLOWER";
        if (role_ == NodeRole::LEADER) roleStr = "LEADER";
        else if (role_ == NodeRole::CANDIDATE) roleStr = "CANDIDATE";
        resp.set("role", roleStr);

        resp.setInt("currentTerm", currentTerm_);
        resp.setInt("votedFor", votedFor_);
        resp.setInt("leaderId", leaderId_);
        resp.setInt("commitIndex", commitIndex_);
        resp.setInt("lastApplied", lastApplied_);
        resp.setInt("logSize", log_.size() > 0 ? log_.size() - 1 : 0);

        auto kvs = kvStore_.getAll();
        std::ostringstream kvSs;
        bool firstKv = true;
        for (const auto& [k, v] : kvs) {
            if (!firstKv) kvSs << "|||";
            firstKv = false;
            kvSs << k << ":::" << v;
        }
        resp.set("kvStore", kvSs.str());

        std::ostringstream logSs;
        bool firstLog = true;
        for (size_t i = 1; i < log_.size(); ++i) {
            if (!firstLog) logSs << "|||";
            firstLog = false;
            logSs << log_[i].term << ":::" << log_[i].index << ":::" << log_[i].command;
        }
        resp.set("logs", logSs.str());

        return resp.serialize();
    }

    JsonObject err;
    err.set("status", "UNKNOWN_RPC");
    return err.serialize();
}

RequestVoteReply RaftNode::handleRequestVote(const RequestVoteArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    RequestVoteReply reply;
    reply.term = currentTerm_;
    reply.voteGranted = false;

    if (args.term < currentTerm_) {
        return reply;
    }

    if (args.term > currentTerm_) {
        currentTerm_ = args.term;
        role_ = NodeRole::FOLLOWER;
        votedFor_ = -1;
        leaderId_ = -1;
        updatePersistedState();
    }

    int64_t lastLogIndex = log_.size() - 1;
    int64_t lastLogTerm = log_.back().term;

    bool logUpToDate = (args.lastLogTerm > lastLogTerm) ||
                       (args.lastLogTerm == lastLogTerm && args.lastLogIndex >= lastLogIndex);

    if ((votedFor_ == -1 || votedFor_ == args.candidateId) && logUpToDate) {
        reply.voteGranted = true;
        votedFor_ = args.candidateId;
        lastHeartbeatTime_ = std::chrono::steady_clock::now();
        updatePersistedState();
        std::cout << "[Node " << nodeId_ << "] Voted for Candidate " << args.candidateId 
                  << " in Term " << currentTerm_ << std::endl;
    }

    reply.term = currentTerm_;
    return reply;
}

AppendEntriesReply RaftNode::handleAppendEntries(const AppendEntriesArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    AppendEntriesReply reply;
    reply.term = currentTerm_;
    reply.success = false;
    reply.matchIndex = 0;

    if (args.term < currentTerm_) {
        return reply;
    }

    if (args.term > currentTerm_ || role_ == NodeRole::CANDIDATE) {
        currentTerm_ = args.term;
        role_ = NodeRole::FOLLOWER;
        votedFor_ = -1;
        updatePersistedState();
    }

    leaderId_ = args.leaderId;
    lastHeartbeatTime_ = std::chrono::steady_clock::now();

    // Check if log contains entry at prevLogIndex matching prevLogTerm
    if (args.prevLogIndex >= static_cast<int64_t>(log_.size()) || log_[args.prevLogIndex].term != args.prevLogTerm) {
        reply.term = currentTerm_;
        reply.matchIndex = log_.size() - 1;
        return reply;
    }

    // Append new entries not already in log
    int64_t insertIndex = args.prevLogIndex + 1;
    for (const auto& entry : args.entries) {
        if (insertIndex < static_cast<int64_t>(log_.size())) {
            if (log_[insertIndex].term != entry.term) {
                log_.erase(log_.begin() + insertIndex, log_.end());
                log_.push_back(entry);
            }
        } else {
            log_.push_back(entry);
        }
        insertIndex++;
    }

    updatePersistedState();

    // Update commit index if leader commit is higher
    if (args.leaderCommit > commitIndex_) {
        commitIndex_ = std::min(args.leaderCommit, static_cast<int64_t>(log_.size() - 1));
        applyCommittedEntries();
    }

    reply.success = true;
    reply.term = currentTerm_;
    reply.matchIndex = log_.size() - 1;
    return reply;
}

void RaftNode::runElectionTimerLoop() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ == NodeRole::LEADER) continue;

        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - lastHeartbeatTime_);

        if (elapsed >= getRandomElectionTimeout()) {
            std::cout << "[Node " << nodeId_ << "] Heartbeat timeout (" << elapsed.count() 
                      << "ms). Starting election..." << std::endl;
            startElection();
        }
    }
}

void RaftNode::startElection() {
    role_ = NodeRole::CANDIDATE;
    currentTerm_++;
    votedFor_ = nodeId_;
    lastHeartbeatTime_ = std::chrono::steady_clock::now();
    updatePersistedState();

    int votesReceived = 1; // Vote for self
    int votesNeeded = (static_cast<int>(peers_.size()) + 1) / 2 + 1;

    RequestVoteArgs args;
    args.term = currentTerm_;
    args.candidateId = nodeId_;
    args.lastLogIndex = log_.size() - 1;
    args.lastLogTerm = log_.back().term;

    int termAtStart = currentTerm_;

    // Release lock while performing network RPC calls to peers
    std::vector<PeerInfo> peersCopy = peers_;
    mutex_.unlock();

    for (const auto& peer : peersCopy) {
        std::string rawReply = sendRPC(peer.host, peer.port, args.serialize());
        if (rawReply.empty()) continue;

        JsonObject obj = JsonObject::deserialize(rawReply);
        RequestVoteReply reply = RequestVoteReply::deserialize(obj);

        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != NodeRole::CANDIDATE || currentTerm_ != termAtStart) break;

        if (reply.term > currentTerm_) {
            currentTerm_ = reply.term;
            role_ = NodeRole::FOLLOWER;
            votedFor_ = -1;
            updatePersistedState();
            return;
        }

        if (reply.voteGranted) {
            votesReceived++;
            if (votesReceived >= votesNeeded) {
                role_ = NodeRole::LEADER;
                leaderId_ = nodeId_;
                std::cout << "\n==========================================" << std::endl;
                std::cout << "👑 [Node " << nodeId_ << "] ELECTED LEADER FOR TERM " << currentTerm_ << std::endl;
                std::cout << "==========================================\n" << std::endl;

                for (const auto& p : peers_) {
                    nextIndex_[p.id] = log_.size();
                    matchIndex_[p.id] = 0;
                }
                sendAppendEntriesToPeers();
                return;
            }
        }
    }

    mutex_.lock();
}

void RaftNode::runHeartbeatLoop() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ == NodeRole::LEADER) {
            sendAppendEntriesToPeers();
        }
    }
}

void RaftNode::sendAppendEntriesToPeers() {
    for (const auto& peer : peers_) {
        sendAppendEntriesToPeer(peer);
    }
}

void RaftNode::sendAppendEntriesToPeer(PeerInfo peer) {
    int64_t prevLogIndex = nextIndex_[peer.id] - 1;
    if (prevLogIndex >= static_cast<int64_t>(log_.size())) {
        prevLogIndex = log_.size() - 1;
    }

    int64_t prevLogTerm = log_[prevLogIndex].term;

    AppendEntriesArgs args;
    args.term = currentTerm_;
    args.leaderId = nodeId_;
    args.prevLogIndex = prevLogIndex;
    args.prevLogTerm = prevLogTerm;
    args.leaderCommit = commitIndex_;

    for (size_t i = prevLogIndex + 1; i < log_.size(); ++i) {
        args.entries.push_back(log_[i]);
    }

    int64_t currentTermCopy = currentTerm_;

    // Send RPC asynchronously or in inline call
    std::string reqStr = args.serialize();
    std::thread([this, peer, reqStr, prevLogIndex, currentTermCopy]() {
        std::string rawReply = sendRPC(peer.host, peer.port, reqStr);
        if (rawReply.empty()) return;

        JsonObject obj = JsonObject::deserialize(rawReply);
        AppendEntriesReply reply = AppendEntriesReply::deserialize(obj);

        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != NodeRole::LEADER || currentTerm_ != currentTermCopy) return;

        if (reply.term > currentTerm_) {
            currentTerm_ = reply.term;
            role_ = NodeRole::FOLLOWER;
            votedFor_ = -1;
            updatePersistedState();
            return;
        }

        if (reply.success) {
            nextIndex_[peer.id] = reply.matchIndex + 1;
            matchIndex_[peer.id] = reply.matchIndex;

            // Check if entry can be committed
            for (int64_t N = log_.size() - 1; N > commitIndex_; --N) {
                if (log_[N].term == currentTerm_) {
                    int count = 1; // Self vote
                    for (const auto& p : peers_) {
                        if (matchIndex_[p.id] >= N) count++;
                    }
                    int majority = (static_cast<int>(peers_.size()) + 1) / 2 + 1;
                    if (count >= majority) {
                        commitIndex_ = N;
                        applyCommittedEntries();
                        break;
                    }
                }
            }
        } else {
            // Decrement nextIndex and retry on next heartbeat
            if (nextIndex_[peer.id] > 1) {
                nextIndex_[peer.id]--;
            }
        }
    }).detach();
}

void RaftNode::applyCommittedEntries() {
    while (commitIndex_ > lastApplied_) {
        lastApplied_++;
        const auto& entry = log_[lastApplied_];
        if (!entry.command.empty()) {
            Command cmd = Command::deserialize(entry.command);
            std::string res = kvStore_.apply(cmd);
            std::cout << "[Node " << nodeId_ << "] Applied Log #" << lastApplied_ 
                      << " (" << cmd.key << "=" << cmd.value << ") -> " << res << std::endl;
        }
    }
}

std::string RaftNode::executeClientCommand(const Command& cmd) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (role_ != NodeRole::LEADER) {
        return "NOT_LEADER";
    }

    LogEntry entry;
    entry.term = currentTerm_;
    entry.index = log_.size();
    entry.command = cmd.serialize();

    log_.push_back(entry);
    updatePersistedState();

    int64_t targetIndex = entry.index;
    sendAppendEntriesToPeers();

    // Wait until command is committed by majority
    lock.unlock();
    auto startWait = std::chrono::steady_clock::now();
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        std::lock_guard<std::mutex> l(mutex_);
        if (role_ != NodeRole::LEADER) return "LEADER_LOST";
        if (commitIndex_ >= targetIndex) {
            return "OK";
        }
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - startWait);
        if (elapsed.count() > 3000) {
            return "TIMEOUT";
        }
    }

    return "NODE_STOPPING";
}

std::optional<std::string> RaftNode::getClientValue(const std::string& key) {
    return kvStore_.get(key);
}

std::string RaftNode::sendRPC(const std::string& host, int port, const std::string& request) {
    Socket sock;
    if (!sock.connectTo(host, port, 500)) {
        return "";
    }
    if (!sock.sendData(request)) {
        return "";
    }
    return sock.receiveData();
}

} // namespace raft
