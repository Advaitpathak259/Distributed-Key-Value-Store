#include "../net/Socket.hpp"
#include "../net/Json.hpp"
#include <iostream>
#include <string>
#include <vector>
#include <sstream>

struct NodeAddress {
    int id;
    int port;
};

std::string sendRequest(int port, const raft::JsonObject& req) {
    raft::Socket sock;
    if (!sock.connectTo("127.0.0.1", port, 1000)) {
        return "";
    }
    if (!sock.sendData(req.serialize())) {
        return "";
    }
    return sock.receiveData();
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cout << "Usage: raft_client <ServerPort1,ServerPort2,...>" << std::endl;
        std::cout << "Example: raft_client 8001,8002,8003" << std::endl;
        return 1;
    }

    raft::Socket::initNetwork();

    std::vector<int> ports;
    std::stringstream ss(argv[1]);
    std::string token;
    while (std::getline(ss, token, ',')) {
        ports.push_back(std::stoi(token));
    }

    std::cout << "==========================================" << std::endl;
    std::cout << "  Raft Distributed KV Store Client CLI    " << std::endl;
    std::cout << "==========================================" << std::endl;
    std::cout << "Commands:" << std::endl;
    std::cout << "  SET <key> <value>   - Store key-value pair" << std::endl;
    std::cout << "  GET <key>           - Retrieve value by key" << std::endl;
    std::cout << "  DELETE <key>        - Delete key from store" << std::endl;
    std::cout << "  EXIT                - Exit client" << std::endl;
    std::cout << "==========================================" << std::endl;

    int activePortIndex = 0;

    while (true) {
        std::cout << "\nraft-kv (" << ports[activePortIndex] << ")> ";
        std::string line;
        if (!std::getline(std::cin, line) || line == "EXIT" || line == "exit") {
            break;
        }

        std::stringstream lineStream(line);
        std::string cmd, key, value;
        lineStream >> cmd >> key;

        if (cmd == "SET" || cmd == "set") {
            std::getline(lineStream, value);
            // Trim leading space in value
            if (!value.empty() && value.front() == ' ') value = value.substr(1);

            raft::JsonObject req;
            req.set("rpc", "ClientQuery");
            req.set("action", "SET");
            req.set("key", key);
            req.set("value", value);

            bool success = false;
            for (size_t i = 0; i < ports.size(); ++i) {
                int targetPort = ports[(activePortIndex + i) % ports.size()];
                std::string respRaw = sendRequest(targetPort, req);
                if (!respRaw.empty()) {
                    raft::JsonObject resp = raft::JsonObject::deserialize(respRaw);
                    std::string status = resp.get("status");
                    if (status == "OK") {
                        std::cout << "SUCCESS: Set [" << key << "] = \"" << value << "\"" << std::endl;
                        activePortIndex = (activePortIndex + i) % ports.size();
                        success = true;
                        break;
                    } else if (status == "NOT_LEADER") {
                        std::cout << "[Port " << targetPort << "] Not Leader. Redirecting..." << std::endl;
                    } else {
                        std::cout << "RESPONSE: " << status << std::endl;
                        success = true;
                        break;
                    }
                }
            }
            if (!success) std::cout << "ERROR: Could not reach active cluster leader." << std::endl;

        } else if (cmd == "GET" || cmd == "get") {
            raft::JsonObject req;
            req.set("rpc", "ClientQuery");
            req.set("action", "GET");
            req.set("key", key);

            bool success = false;
            for (size_t i = 0; i < ports.size(); ++i) {
                int targetPort = ports[(activePortIndex + i) % ports.size()];
                std::string respRaw = sendRequest(targetPort, req);
                if (!respRaw.empty()) {
                    raft::JsonObject resp = raft::JsonObject::deserialize(respRaw);
                    std::string status = resp.get("status");
                    if (status == "OK") {
                        std::cout << "VALUE: \"" << resp.get("value") << "\"" << std::endl;
                    } else {
                        std::cout << "KEY NOT FOUND" << std::endl;
                    }
                    success = true;
                    break;
                }
            }
            if (!success) std::cout << "ERROR: Could not reach active cluster node." << std::endl;

        } else if (cmd == "DELETE" || cmd == "delete") {
            raft::JsonObject req;
            req.set("rpc", "ClientQuery");
            req.set("action", "DELETE");
            req.set("key", key);

            bool success = false;
            for (size_t i = 0; i < ports.size(); ++i) {
                int targetPort = ports[(activePortIndex + i) % ports.size()];
                std::string respRaw = sendRequest(targetPort, req);
                if (!respRaw.empty()) {
                    raft::JsonObject resp = raft::JsonObject::deserialize(respRaw);
                    std::string status = resp.get("status");
                    if (status == "OK") {
                        std::cout << "SUCCESS: Deleted [" << key << "]" << std::endl;
                        activePortIndex = (activePortIndex + i) % ports.size();
                        success = true;
                        break;
                    } else if (status == "NOT_LEADER") {
                        std::cout << "[Port " << targetPort << "] Not Leader. Redirecting..." << std::endl;
                    } else {
                        std::cout << "RESPONSE: " << status << std::endl;
                        success = true;
                        break;
                    }
                }
            }
            if (!success) std::cout << "ERROR: Could not reach active cluster leader." << std::endl;
        } else {
            std::cout << "Unknown command. Use SET, GET, DELETE, or EXIT." << std::endl;
        }
    }

    raft::Socket::cleanupNetwork();
    return 0;
}
