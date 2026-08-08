#include "../raft/RaftNode.hpp"
#include <iostream>
#include <string>
#include <vector>
#include <sstream>
#include <csignal>

static std::unique_ptr<raft::RaftNode> g_node = nullptr;

void signalHandler(int signum) {
    std::cout << "\nCaught signal " << signum << ". Shutting down node..." << std::endl;
    if (g_node) {
        g_node->stop();
    }
    raft::Socket::cleanupNetwork();
    exit(signum);
}

int main(int argc, char* argv[]) {
    if (argc < 4) {
        std::cout << "Usage: raft_server <NodeID> <Port> <Peer1ID:Port1,Peer2ID:Port2,...> [WALPath]" << std::endl;
        std::cout << "Example: raft_server 1 8001 2:8002,3:8003 data_node1.wal" << std::endl;
        return 1;
    }

    raft::Socket::initNetwork();
    signal(SIGINT, signalHandler);

    int nodeId = std::stoi(argv[1]);
    int port = std::stoi(argv[2]);
    std::string peersArg = argv[3];
    std::string walPath = (argc >= 5) ? argv[4] : ("node_" + std::to_string(nodeId) + ".wal");

    std::vector<raft::PeerInfo> peers;
    std::stringstream ss(peersArg);
    std::string peerToken;

    while (std::getline(ss, peerToken, ',')) {
        size_t colonPos = peerToken.find(':');
        if (colonPos != std::string::npos) {
            int pId = std::stoi(peerToken.substr(0, colonPos));
            int pPort = std::stoi(peerToken.substr(colonPos + 1));
            peers.push_back({pId, "127.0.0.1", pPort});
        }
    }

    std::cout << "==========================================" << std::endl;
    std::cout << "Starting Raft Node " << nodeId << " on Port " << port << std::endl;
    std::cout << "WAL File: " << walPath << std::endl;
    std::cout << "Peers Count: " << peers.size() << std::endl;
    std::cout << "==========================================" << std::endl;

    g_node = std::make_unique<raft::RaftNode>(nodeId, port, peers, walPath);
    g_node->start();

    std::cout << "Press ENTER to stop server..." << std::endl;
    std::cin.get();

    g_node->stop();
    raft::Socket::cleanupNetwork();
    return 0;
}
