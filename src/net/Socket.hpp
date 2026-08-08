#ifndef SOCKET_HPP
#define SOCKET_HPP

#include <string>
#include <memory>

#ifdef _WIN32
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0600
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET socket_t;
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
typedef int socket_t;
#define INVALID_SOCKET -1
#define SOCKET_ERROR -1
#endif

namespace raft {

class Socket {
public:
    static void initNetwork();
    static void cleanupNetwork();

    Socket();
    explicit Socket(socket_t fd);
    ~Socket();

    // Disable copy semantics
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    // Enable move semantics
    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    bool bindAndListen(int port, int backlog = 10);
    std::unique_ptr<Socket> acceptClient();
    bool connectTo(const std::string& host, int port, int timeoutMs = 2000);

    bool sendData(const std::string& data);
    std::string receiveData(size_t maxBytes = 65536);

    void closeSocket();
    bool isValid() const;
    socket_t getFd() const { return fd_; }

private:
    socket_t fd_;
};

} // namespace raft

#endif // SOCKET_HPP
