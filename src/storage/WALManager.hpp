#ifndef WALMANAGER_HPP
#define WALMANAGER_HPP

#include <string>
#include <vector>
#include <fstream>
#include <mutex>
#include "../raft/RaftTypes.hpp"

namespace raft {

struct PersistentState {
    int64_t currentTerm = 0;
    int64_t votedFor = -1;
    std::vector<LogEntry> log;
};

class WALManager {
public:
    explicit WALManager(const std::string& filepath);
    ~WALManager() = default;

    // Load state from WAL file on node boot
    PersistentState loadState();

    // Persist currentTerm, votedFor, and complete log
    void saveState(int64_t currentTerm, int64_t votedFor, const std::vector<LogEntry>& log);

private:
    std::string filepath_;
    mutable std::mutex mutex_;
};

} // namespace raft

#endif // WALMANAGER_HPP
