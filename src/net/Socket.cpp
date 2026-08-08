#include "Socket.hpp"
#include <iostream>
#include <cstring>

namespace raft {

void Socket::initNetwork() {
#ifdef _WIN32
    WSADATA wsaData;
    int res = WSAStartup(MAKEWORD(2, 2), &wsaData);
    if (res != 0) {
        std::cerr << "WSAStartup failed with error: " << res << std::endl;
    }
#endif
}

void Socket::cleanupNetwork() {
#ifdef _WIN32
    WSACleanup();
#endif
}

Socket::Socket() : fd_(INVALID_SOCKET) {}

Socket::Socket(socket_t fd) : fd_(fd) {}

Socket::~Socket() {
    closeSocket();
}

Socket::Socket(Socket&& other) noexcept : fd_(other.fd_) {
    other.fd_ = INVALID_SOCKET;
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        closeSocket();
        fd_ = other.fd_;
        other.fd_ = INVALID_SOCKET;
    }
    return *this;
}

bool Socket::bindAndListen(int port, int backlog) {
    fd_ = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (fd_ == INVALID_SOCKET) {
        return false;
    }

    int opt = 1;
#ifdef _WIN32
    setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#else
    setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (bind(fd_, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR) {
        closeSocket();
        return false;
    }

    if (listen(fd_, backlog) == SOCKET_ERROR) {
        closeSocket();
        return false;
    }

    return true;
}

std::unique_ptr<Socket> Socket::acceptClient() {
    if (!isValid()) return nullptr;

    sockaddr_in clientAddr{};
    socklen_t clientLen = sizeof(clientAddr);
    socket_t clientFd = accept(fd_, (struct sockaddr*)&clientAddr, &clientLen);

    if (clientFd == INVALID_SOCKET) {
        return nullptr;
    }

    return std::make_unique<Socket>(clientFd);
}

bool Socket::connectTo(const std::string& host, int port, int timeoutMs) {
    fd_ = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (fd_ == INVALID_SOCKET) {
        return false;
    }

    // Set timeout for socket read/write operations
#ifdef _WIN32
    DWORD timeout = timeoutMs;
    setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, (const char*)&timeout, sizeof(timeout));
    setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, (const char*)&timeout, sizeof(timeout));
#else
    struct timeval tv;
    tv.tv_sec = timeoutMs / 1000;
    tv.tv_usec = (timeoutMs % 1000) * 1000;
    setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof(tv));
    setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, (const char*)&tv, sizeof(tv));
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = inet_addr(host.c_str());

    if (connect(fd_, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR) {
        closeSocket();
        return false;
    }

    return true;
}

bool Socket::sendData(const std::string& data) {
    if (!isValid()) return false;
    
    // Add framing header (4-byte length prefix)
    uint32_t len = htonl(static_cast<uint32_t>(data.size()));
    std::string framed;
    framed.resize(sizeof(len) + data.size());
    std::memcpy(&framed[0], &len, sizeof(len));
    std::memcpy(&framed[sizeof(len)], data.data(), data.size());

    size_t totalSent = 0;
    while (totalSent < framed.size()) {
        int sent = send(fd_, framed.data() + totalSent, static_cast<int>(framed.size() - totalSent), 0);
        if (sent <= 0) return false;
        totalSent += sent;
    }
    return true;
}

std::string Socket::receiveData(size_t maxBytes) {
    if (!isValid()) return "";

    // Read 4-byte length prefix
    uint32_t lenNetwork = 0;
    size_t totalRead = 0;
    char* lenBuf = reinterpret_cast<char*>(&lenNetwork);

    while (totalRead < sizeof(uint32_t)) {
        int bytes = recv(fd_, lenBuf + totalRead, static_cast<int>(sizeof(uint32_t) - totalRead), 0);
        if (bytes <= 0) return "";
        totalRead += bytes;
    }

    uint32_t msgLen = ntohl(lenNetwork);
    if (msgLen == 0 || msgLen > maxBytes) return "";

    std::string payload;
    payload.resize(msgLen);

    totalRead = 0;
    while (totalRead < msgLen) {
        int bytes = recv(fd_, &payload[totalRead], static_cast<int>(msgLen - totalRead), 0);
        if (bytes <= 0) return "";
        totalRead += bytes;
    }

    return payload;
}

void Socket::closeSocket() {
    if (fd_ != INVALID_SOCKET) {
#ifdef _WIN32
        closesocket(fd_);
#else
        close(fd_);
#endif
        fd_ = INVALID_SOCKET;
    }
}

bool Socket::isValid() const {
    return fd_ != INVALID_SOCKET;
}

} // namespace raft
