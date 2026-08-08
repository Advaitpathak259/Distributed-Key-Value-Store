#include "WALManager.hpp"
#include <sstream>
#include <iostream>

namespace raft {

WALManager::WALManager(const std::string& filepath) : filepath_(filepath) {}

PersistentState WALManager::loadState() {
    std::lock_guard<std::mutex> lock(mutex_);
    PersistentState state;
    std::ifstream file(filepath_);
    if (!file.is_open()) {
        return state; // Returns empty log and term 0
    }

    std::string line;
    if (std::getline(file, line)) {
        JsonObject metaObj = JsonObject::deserialize(line);
        state.currentTerm = metaObj.getInt("currentTerm", 0);
        state.votedFor = metaObj.getInt("votedFor", -1);
    }

    while (std::getline(file, line)) {
        if (!line.empty()) {
            state.log.push_back(LogEntry::deserialize(line));
        }
    }

    file.close();
    return state;
}

void WALManager::saveState(int64_t currentTerm, int64_t votedFor, const std::vector<LogEntry>& log) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ofstream file(filepath_, std::ios::trunc);
    if (!file.is_open()) {
        std::cerr << "Failed to open WAL file for writing: " << filepath_ << std::endl;
        return;
    }

    JsonObject metaObj;
    metaObj.setInt("currentTerm", currentTerm);
    metaObj.setInt("votedFor", votedFor);
    file << metaObj.serialize() << "\n";

    for (const auto& entry : log) {
        file << entry.serialize() << "\n";
    }

    file.flush();
    file.close();
}

} // namespace raft
