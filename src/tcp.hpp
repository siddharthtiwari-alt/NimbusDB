#pragma once
#include <chrono>
#include <utility>
#include <stdexcept>
#include <string>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
using Handle = SOCKET;
using Length = int;
constexpr Handle invalid = INVALID_SOCKET;
#else
#include <arpa/inet.h>
#include <csignal>
#include <sys/socket.h>
#include <unistd.h>
using Handle = int;
using Length = socklen_t;
constexpr Handle invalid = -1;
#endif

namespace tcp {
struct Runtime {
    Runtime() {
#ifdef _WIN32
        WSADATA data{};
        if (WSAStartup(MAKEWORD(2,2), &data)) throw std::runtime_error("Winsock startup failed");
#else
        std::signal(SIGPIPE, SIG_IGN);
#endif
    }
    ~Runtime() {
#ifdef _WIN32
        WSACleanup();
#endif
    }
};

// Resource ownership (RAII): leaving scope closes this socket even on error.
struct Socket {
    Handle id;
    explicit Socket(Handle h = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)) : id(h) {
        if (id == invalid) throw std::runtime_error("Could not open socket");
    }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept : id(std::exchange(other.id, invalid)) {}
    ~Socket() {
        if (id == invalid) return;
#ifdef _WIN32
        closesocket(id);
#else
        close(id);
#endif
    }
};

inline sockaddr_in loopback(unsigned short port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    return address;
}

inline void timeout(Handle id) {
#ifdef _WIN32
    const DWORD limit = 3000;
#else
    const timeval limit{3, 0};
#endif
    for (int option : {SO_RCVTIMEO, SO_SNDTIMEO}) {
        if (setsockopt(id, SOL_SOCKET, option, reinterpret_cast<const char*>(&limit),
                       sizeof limit) != 0) throw std::runtime_error("Timeout setup failed");
    }
}

// TCP transports bytes. One send may write only a prefix of the response.
inline void send_line(Handle id, std::string message) {
    message += '\n';
    std::size_t sent = 0;
    while (sent < message.size()) {
        const int n = send(id, message.data() + sent, int(message.size() - sent), 0);
        if (n <= 0) throw std::runtime_error("Send failed");
        sent += n;
    }
}

// One newline-terminated message per connection. No partial writes to the store.
inline std::string read_line(Handle id, std::size_t max_bytes) {
    std::string line;
    char buffer[512];
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    for (;;) {
        const int n = recv(id, buffer, sizeof buffer, 0);
        if (n <= 0 || std::chrono::steady_clock::now() > deadline)
            throw std::runtime_error("Incomplete line or timeout");
        for (int i = 0; i < n; ++i) {
            if (buffer[i] == '\n') return line;
            if (line.size() >= max_bytes) throw std::runtime_error("Line too long");
            if (static_cast<unsigned char>(buffer[i]) < 32 || buffer[i] == 127)
                throw std::runtime_error("Invalid control character");
            line += buffer[i];
        }
    }
}
} // namespace tcp
