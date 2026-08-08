#ifndef JSON_HPP
#define JSON_HPP

#include <string>
#include <map>
#include <vector>
#include <sstream>
#include <algorithm>
#include <cctype>
#include <iostream>

namespace raft {

// Lightweight string-based JSON object serializer/parser for Raft RPC messages
class JsonObject {
public:
    std::map<std::string, std::string> fields;

    void set(const std::string& key, const std::string& val) {
        fields[key] = val;
    }

    void setInt(const std::string& key, int64_t val) {
        fields[key] = std::to_string(val);
    }

    void setBool(const std::string& key, bool val) {
        fields[key] = val ? "true" : "false";
    }

    std::string get(const std::string& key, const std::string& defaultVal = "") const {
        auto it = fields.find(key);
        if (it != fields.end()) return it->second;
        return defaultVal;
    }

    int64_t getInt(const std::string& key, int64_t defaultVal = 0) const {
        auto it = fields.find(key);
        if (it != fields.end()) {
            try {
                return std::stoll(it->second);
            } catch (...) {
                return defaultVal;
            }
        }
        return defaultVal;
    }

    bool getBool(const std::string& key, bool defaultVal = false) const {
        auto it = fields.find(key);
        if (it != fields.end()) {
            return it->second == "true" || it->second == "1";
        }
        return defaultVal;
    }

    std::string serialize() const {
        std::ostringstream ss;
        ss << "{";
        bool first = true;
        for (const auto& [k, v] : fields) {
            if (!first) ss << ",";
            first = false;
            ss << "\"" << escape(k) << "\":\"" << escape(v) << "\"";
        }
        ss << "}";
        return ss.str();
    }

    static JsonObject deserialize(const std::string& raw) {
        JsonObject obj;
        std::string str = trim(raw);
        if (str.empty() || str.front() != '{' || str.back() != '}') return obj;

        str = str.substr(1, str.length() - 2); // remove { }
        bool inQuotes = false;
        bool escaped = false;
        std::string currentToken;
        std::vector<std::string> pairs;

        for (char c : str) {
            if (escaped) {
                currentToken += c;
                escaped = false;
            } else if (c == '\\') {
                escaped = true;
            } else if (c == '"') {
                inQuotes = !inQuotes;
                currentToken += c;
            } else if (c == ',' && !inQuotes) {
                pairs.push_back(currentToken);
                currentToken.clear();
            } else {
                currentToken += c;
            }
        }
        if (!currentToken.empty()) pairs.push_back(currentToken);

        for (const auto& pair : pairs) {
            size_t colon = pair.find(':');
            if (colon != std::string::npos) {
                std::string k = unquote(trim(pair.substr(0, colon)));
                std::string v = unquote(trim(pair.substr(colon + 1)));
                obj.fields[k] = v;
            }
        }

        return obj;
    }

private:
    static std::string escape(const std::string& s) {
        std::ostringstream ss;
        for (char c : s) {
            if (c == '"') ss << "\\\"";
            else if (c == '\\') ss << "\\\\";
            else if (c == '\n') ss << "\\n";
            else if (c == '\r') ss << "\\r";
            else if (c == '\t') ss << "\\t";
            else ss << c;
        }
        return ss.str();
    }

    static std::string trim(const std::string& s) {
        size_t start = s.find_first_not_of(" \t\r\n");
        if (start == std::string::npos) return "";
        size_t end = s.find_last_not_of(" \t\r\n");
        return s.substr(start, end - start + 1);
    }

    static std::string unquote(const std::string& s) {
        std::string t = trim(s);
        if (t.size() >= 2 && t.front() == '"' && t.back() == '"') {
            std::string res;
            bool escaped = false;
            for (size_t i = 1; i < t.size() - 1; ++i) {
                char c = t[i];
                if (escaped) {
                    if (c == 'n') res += '\n';
                    else if (c == 'r') res += '\r';
                    else if (c == 't') res += '\t';
                    else res += c;
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else {
                    res += c;
                }
            }
            return res;
        }
        return t;
    }
};

} // namespace raft

#endif // JSON_HPP
