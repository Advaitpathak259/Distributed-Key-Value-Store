#ifndef KVSTORE_HPP
#define KVSTORE_HPP

#include <string>
#include <unordered_map>
#include <mutex>
#include <optional>

namespace raft {

enum class CommandType {
    SET,
    DEL,
    NOOP
};

struct Command {
    CommandType type;
    std::string key;
    std::string value;

    std::string serialize() const;
    static Command deserialize(const std::string& raw);
};

class KVStore {
public:
    KVStore() = default;

    // Thread-safe operations
    void set(const std::string& key, const std::string& val);
    std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    
    // Apply a log command to the state machine
    std::string apply(const Command& cmd);

    // Snapshot state for debugging / visualization
    std::unordered_map<std::string, std::string> getAll() const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::string> store_;
};

} // namespace raft

#endif // KVSTORE_HPP
