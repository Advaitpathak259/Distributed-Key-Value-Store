#ifndef RAFTNODE_HPP
#define RAFTNODE_HPP

#include "RaftTypes.hpp"
#include "../net/Socket.hpp"
#include "../storage/KVStore.hpp"
#include "../storage/WALManager.hpp"

#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <thread>
#include <chrono>
#include <random>
#include <memory>

namespace raft {

class RaftNode {
public:
    RaftNode(int nodeId, int port, const std::vector<PeerInfo>& peers, const std::string& walPath);
    ~RaftNode();

    void start();
    void stop();

    // Client Facing RPC / Query API
    std::string executeClientCommand(const Command& cmd);
    std::optional<std::string> getClientValue(const std::string& key);

    // RPC Message Dispatcher
    std::string handleRPCMessage(const std::string& rawMsg);

    // Getters for status monitoring
    int getNodeId() const { return nodeId_; }
    NodeRole getRole() const { return role_; }
    int64_t getCurrentTerm() const { return currentTerm_; }
    int getLeaderId() const { return leaderId_; }
    size_t getLogSize() const;

private:
    // Raft RPC Handlers
    RequestVoteReply handleRequestVote(const RequestVoteArgs& args);
    AppendEntriesReply handleAppendEntries(const AppendEntriesArgs& args);

    // Internal State Machine Loops
    void runServerLoop();
    void runElectionTimerLoop();
    void runHeartbeatLoop();

    // Raft Consensus Actions
    void startElection();
    void sendAppendEntriesToPeers();
    void sendAppendEntriesToPeer(PeerInfo peer);
    void applyCommittedEntries();
    void updatePersistedState();

    // Helper functions
    std::chrono::milliseconds getRandomElectionTimeout();
    std::string sendRPC(const std::string& host, int port, const std::string& request);

    // Core Node Info
    int nodeId_;
    int port_;
    std::vector<PeerInfo> peers_;
    std::atomic<bool> running_{false};

    // State Variables (Protected by mutex_)
    mutable std::mutex mutex_;
    NodeRole role_{NodeRole::FOLLOWER};
    int64_t currentTerm_{0};
    int votedFor_{-1};
    int leaderId_{-1};
    std::vector<LogEntry> log_;

    int64_t commitIndex_{0};
    int64_t lastApplied_{0};

    // Leader volatile state
    std::map<int, int64_t> nextIndex_;
    std::map<int, int64_t> matchIndex_;

    // Timers & Threads
    std::chrono::steady_clock::time_point lastHeartbeatTime_;
    std::thread serverThread_;
    std::thread electionThread_;
    std::thread heartbeatThread_;

    // Subsystems
    std::unique_ptr<Socket> serverSocket_;
    KVStore kvStore_;
    WALManager wal_;
    
    std::mt19937 rng_;
};

} // namespace raft

#endif // RAFTNODE_HPP
