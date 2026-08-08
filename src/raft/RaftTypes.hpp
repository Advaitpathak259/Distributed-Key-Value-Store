#ifndef RAFTTYPES_HPP
#define RAFTTYPES_HPP

#include <string>
#include <vector>
#include <cstdint>
#include "../net/Json.hpp"

namespace raft {

enum class NodeRole {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

struct LogEntry {
    int64_t term;
    int64_t index;
    std::string command; // Serialized Command JSON

    std::string serialize() const {
        JsonObject obj;
        obj.setInt("term", term);
        obj.setInt("index", index);
        obj.set("command", command);
        return obj.serialize();
    }

    static LogEntry deserialize(const std::string& raw) {
        JsonObject obj = JsonObject::deserialize(raw);
        LogEntry entry;
        entry.term = obj.getInt("term");
        entry.index = obj.getInt("index");
        entry.command = obj.get("command");
        return entry;
    }
};

struct PeerInfo {
    int id;
    std::string host;
    int port;
};

// RPC Message Types
struct RequestVoteArgs {
    int64_t term;
    int candidateId;
    int64_t lastLogIndex;
    int64_t lastLogTerm;

    std::string serialize() const {
        JsonObject obj;
        obj.set("rpc", "RequestVoteArgs");
        obj.setInt("term", term);
        obj.setInt("candidateId", candidateId);
        obj.setInt("lastLogIndex", lastLogIndex);
        obj.setInt("lastLogTerm", lastLogTerm);
        return obj.serialize();
    }

    static RequestVoteArgs deserialize(const JsonObject& obj) {
        RequestVoteArgs args;
        args.term = obj.getInt("term");
        args.candidateId = static_cast<int>(obj.getInt("candidateId"));
        args.lastLogIndex = obj.getInt("lastLogIndex");
        args.lastLogTerm = obj.getInt("lastLogTerm");
        return args;
    }
};

struct RequestVoteReply {
    int64_t term;
    bool voteGranted;

    std::string serialize() const {
        JsonObject obj;
        obj.set("rpc", "RequestVoteReply");
        obj.setInt("term", term);
        obj.setBool("voteGranted", voteGranted);
        return obj.serialize();
    }

    static RequestVoteReply deserialize(const JsonObject& obj) {
        RequestVoteReply reply;
        reply.term = obj.getInt("term");
        reply.voteGranted = obj.getBool("voteGranted");
        return reply;
    }
};

struct AppendEntriesArgs {
    int64_t term;
    int leaderId;
    int64_t prevLogIndex;
    int64_t prevLogTerm;
    std::vector<LogEntry> entries;
    int64_t leaderCommit;

    std::string serialize() const {
        JsonObject obj;
        obj.set("rpc", "AppendEntriesArgs");
        obj.setInt("term", term);
        obj.setInt("leaderId", leaderId);
        obj.setInt("prevLogIndex", prevLogIndex);
        obj.setInt("prevLogTerm", prevLogTerm);
        obj.setInt("leaderCommit", leaderCommit);
        
        std::ostringstream ss;
        ss << "[";
        for (size_t i = 0; i < entries.size(); ++i) {
            if (i > 0) ss << "|||";
            ss << entries[i].serialize();
        }
        ss << "]";
        obj.set("entries", ss.str());

        return obj.serialize();
    }

    static AppendEntriesArgs deserialize(const JsonObject& obj) {
        AppendEntriesArgs args;
        args.term = obj.getInt("term");
        args.leaderId = static_cast<int>(obj.getInt("leaderId"));
        args.prevLogIndex = obj.getInt("prevLogIndex");
        args.prevLogTerm = obj.getInt("prevLogTerm");
        args.leaderCommit = obj.getInt("leaderCommit");

        std::string rawEntries = obj.get("entries");
        if (rawEntries.size() >= 2 && rawEntries.front() == '[' && rawEntries.back() == ']') {
            std::string content = rawEntries.substr(1, rawEntries.size() - 2);
            if (!content.empty()) {
                size_t pos = 0;
                while (pos < content.size()) {
                    size_t nextPos = content.find("|||", pos);
                    std::string token;
                    if (nextPos == std::string::npos) {
                        token = content.substr(pos);
                        pos = content.size();
                    } else {
                        token = content.substr(pos, nextPos - pos);
                        pos = nextPos + 3;
                    }
                    if (!token.empty()) {
                        args.entries.push_back(LogEntry::deserialize(token));
                    }
                }
            }
        }
        return args;
    }
};

struct AppendEntriesReply {
    int64_t term;
    bool success;
    int64_t matchIndex;

    std::string serialize() const {
        JsonObject obj;
        obj.set("rpc", "AppendEntriesReply");
        obj.setInt("term", term);
        obj.setBool("success", success);
        obj.setInt("matchIndex", matchIndex);
        return obj.serialize();
    }

    static AppendEntriesReply deserialize(const JsonObject& obj) {
        AppendEntriesReply reply;
        reply.term = obj.getInt("term");
        reply.success = obj.getBool("success");
        reply.matchIndex = obj.getInt("matchIndex");
        return reply;
    }
};

} // namespace raft

#endif // RAFTTYPES_HPP
