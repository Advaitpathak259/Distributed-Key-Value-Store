#include "KVStore.hpp"
#include "../net/Json.hpp"
#include <iostream>

namespace raft {

std::string Command::serialize() const {
    JsonObject obj;
    std::string typeStr = "NOOP";
    if (type == CommandType::SET) typeStr = "SET";
    else if (type == CommandType::DEL) typeStr = "DELETE";

    obj.set("type", typeStr);
    obj.set("key", key);
    obj.set("value", value);
    return obj.serialize();
}

Command Command::deserialize(const std::string& raw) {
    JsonObject obj = JsonObject::deserialize(raw);
    Command cmd;
    std::string t = obj.get("type", "NOOP");
    if (t == "SET") cmd.type = CommandType::SET;
    else if (t == "DELETE") cmd.type = CommandType::DEL;
    else cmd.type = CommandType::NOOP;

    cmd.key = obj.get("key");
    cmd.value = obj.get("value");
    return cmd;
}

void KVStore::set(const std::string& key, const std::string& val) {
    std::lock_guard<std::mutex> lock(mutex_);
    store_[key] = val;
}

std::optional<std::string> KVStore::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = store_.find(key);
    if (it != store_.end()) {
        return it->second;
    }
    return std::nullopt;
}

bool KVStore::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.erase(key) > 0;
}

std::string KVStore::apply(const Command& cmd) {
    if (cmd.type == CommandType::SET) {
        set(cmd.key, cmd.value);
        return "OK";
    } else if (cmd.type == CommandType::DEL) {
        bool removed = del(cmd.key);
        return removed ? "OK" : "KEY_NOT_FOUND";
    }
    return "NOOP";
}

std::unordered_map<std::string, std::string> KVStore::getAll() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_;
}

} // namespace raft
