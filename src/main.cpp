#include "tcp.hpp"
#include "workers.hpp"
#include <optional>
#include <charconv>
#include <iostream>

constexpr std::size_t max_request = Wal::limit;

unsigned short parse_port(const std::string& text) {
    unsigned short port{};
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, port);
    if (parsed.ec != std::errc{} || parsed.ptr != end || text.empty())
        throw std::runtime_error("Expected a port from 0 to 65535");
    return port;
}

void serve(unsigned short port, const std::string& path, const Membership* members = nullptr, bool raft = false, bool replicate = false, bool lab = false) {
    tcp::Socket listener;
#ifndef _WIN32
    // POSIX keeps closed connections in TIME_WAIT. Allow a replacement
    // listener on this port after a crash. Windows has different reuse rules.
    const int reuse = 1;
    if (setsockopt(listener.id, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0)
        throw std::runtime_error("Cannot configure TCP listener");
#endif
    auto address = tcp::loopback(port);
    auto* addr = reinterpret_cast<sockaddr*>(&address);
    if (::bind(listener.id, addr, sizeof address) != 0)
        throw std::runtime_error("Cannot bind port. Try another port.");
    std::optional<Wal> journal;
    if (!path.empty()) journal.emplace(path);
    Store store(journal ? &*journal : nullptr); // Finish replay before listening.
    std::optional<Cluster> cluster;
    if (members) cluster.emplace(*members, raft, replicate, lab);
    Workers pool(store, cluster ? &*cluster : nullptr);
    if (listen(listener.id, 64) != 0) throw std::runtime_error("Listen failed");

    // Tests use port 0 so the operating system chooses a free port.
    Length size = sizeof address;
    if (getsockname(listener.id, addr, &size) != 0) throw std::runtime_error("Port lookup failed");
    if (cluster) cluster->start();
    std::cout << "LISTENING 127.0.0.1:" << ntohs(address.sin_port) << std::endl;
    for (;;) {
        pool.submit(tcp::Socket(accept(listener.id, nullptr, nullptr)));
    }
}

std::string ask(unsigned short port, const std::string& command) {
    if (command.size() > max_request) throw std::runtime_error("Command too long");
    tcp::Socket client;
    auto address = tcp::loopback(port);
    if (connect(client.id, reinterpret_cast<sockaddr*>(&address), sizeof address) != 0)
        throw std::runtime_error("Cannot connect. Check the server and port.");
    tcp::timeout(client.id);
    tcp::send_line(client.id, command);
    return tcp::read_line(client.id, max_request + 16);
}

// Each attempt uses exactly the same bytes, even when the leader changes.
// Query the supplied loopback ports in order, with bounded backoff.
int retry(const std::string& list, const std::string& command) {
    Once request;
    if (!request.parse(command))
        throw std::runtime_error("Only ONCE id SET|DEL|INCR ... is retryable");
    std::vector<unsigned short> ports;
    std::istringstream input(list);
    std::string text;
    while (std::getline(input,text,',')) {
        const auto port = parse_port(text);
        if (!port || ports.size() >= 16) throw std::runtime_error("Invalid port list");
        ports.push_back(port);
    }
    if (ports.empty()) throw std::runtime_error("Missing ports");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    for (int round = 0; round < 6; ++round) {
        if (round) std::this_thread::sleep_for(std::chrono::milliseconds(80 << (round-1)));
        for (auto port : ports) {
            if (std::chrono::steady_clock::now() >= deadline) break;
            try {
                const auto result = ask(port,command);
                if (result.rfind("ERR not leader",0)!=0 && result.rfind("ERR timeout",0)!=0 &&
                    result.rfind("ERR leadership changed",0)!=0 && result!="ERR server busy" &&
                    result!="ERR expired" && result!="ERR too many uncommitted requests") {
                    std::cout << result << '\n';
                    return result.rfind("ERR",0)==0 ? 1 : 0;
                }
                std::cerr << port << " " << result << '\n';
            } catch (const std::runtime_error& error) {
                std::cerr << port << " " << error.what() << '\n';
            }
        }
    }
    std::cerr << "Outcome unknown. Keep the same request ID and command.\n";
    return 2;
}

int main(int argc, char** argv) {
    try {
        if (argc < 3 || argc > 4) throw std::runtime_error("Usage: nimbus serve PORT [FILE.wal] | nimbus cli PORT | nimbus node ID CONFIG | nimbus raft ID CONFIG | nimbus replica|lab ID CONFIG | nimbus retry PORTS \"ONCE id COMMAND\"");
        const std::string mode = argv[1];
        tcp::Runtime network;
        if (mode=="retry" && argc==4) return retry(argv[2],argv[3]);
        if (mode == "node" || mode == "raft" || mode == "replica" || mode == "lab") {
            if (argc != 4) throw std::runtime_error("Usage: nimbus node ID CONFIG | nimbus raft ID CONFIG | nimbus replica|lab ID CONFIG | nimbus retry PORTS \"ONCE id COMMAND\"");
            const Membership members(argv[2], argv[3]);
            const bool raft = mode != "node";
            serve(members.ports.at(members.self), raft ? "" : members.wal_path.string(), &members, raft, mode == "replica" || mode == "lab", mode == "lab");
            return 0;
        }
        const auto port = parse_port(argv[2]);
        if (mode == "serve") {
            // Port zero without a file preserves Day 1's disposable node lab.
            const std::string path = argc == 4 ? argv[3] :
                (port ? "node-" + std::to_string(port) + ".wal" : "");
            if (argc == 4 && path.empty()) throw std::runtime_error("Empty WAL path");
            serve(port, path);
        } else if (mode == "cli" && port != 0 && argc == 3) {
            std::cout << "SET key value | GET key | DEL key | INCR key | SIZE | PING | CLUSTER | RAFT | EVENTS | SNAPSHOT | LOCAL GET key | QUIT\n";
            std::string line;
            while (std::cout << port << "> " && std::getline(std::cin, line) && line != "QUIT") {
                if (!line.empty()) std::cout << ask(port, line) << '\n';
            }
        } else throw std::runtime_error("Use serve or cli. Client port must be nonzero.");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
