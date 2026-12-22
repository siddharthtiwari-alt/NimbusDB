#pragma once
#include "tcp.hpp"
#include "election.hpp"
#include "faults.hpp"
#include <optional>
#include <deque>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <thread>
#ifndef _WIN32
#include <sys/select.h>
#endif

// One UDP monitor handles independent reachability and optional election protocols.
class Cluster {
    using Clock = std::chrono::steady_clock;
    using Ms = std::chrono::milliseconds;
    static constexpr Ms interval{250}, suspect{750}, unreachable{2000};
    const Membership& config;
    tcp::Socket udp{::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP)};
    const Clock::time_point started = Clock::now();
    struct Peer {
        Clock::time_point last_ack{};
        std::string outstanding;
    };
    std::map<std::string, Peer> peers;
    std::mutex state;
    std::atomic<bool> stopping{false};
    std::thread monitor;
    std::uint64_t sequence = 0;

    std::optional<Election> election;
    std::optional<Faults> faults;
    const bool replicated;
    struct Request {
        std::string command;
        ReplicatedLog::Reply reply;
        Clock::time_point deadline;
    };
    std::deque<Request> requests;

    void process_request() {
        std::unique_lock<std::mutex> lock(state);
        if (requests.empty()) return;
        auto job = std::move(requests.front());
        requests.pop_front();
        lock.unlock();
        if (Clock::now() > job.deadline) job.reply.set_value("ERR expired");
        else if (faults && job.command.rfind("LAB ",0)==0)
            job.reply.set_value(faults->configure(config,job.command));
        else dispatch(election->submit(job.command, std::move(job.reply)));
    }
    std::string snapshot = "DISABLED";
    std::deque<std::string> history;

    // Capture short-lived candidacies that CLI polling might otherwise miss.
    // Caller owns state, or is still constructing the monitor.
    void publish(const std::string& current) {
        if (snapshot == current) return;
        snapshot = current;
        history.push_back(current);
        if (history.size() > 12) history.pop_front();
        // Per-peer indexes in a 16-member cluster can make status lines long.
        std::size_t total = 0;
        for (const auto& line : history) total += line.size() + 3;
        while (total > Wal::limit && history.size() > 1) {
            total -= history.front().size() + 3;
            history.pop_front();
        }
    }

    void dispatch(const Election::Outbox& packets) {
        const auto current = election->status();
        {
            std::lock_guard<std::mutex> guard(state);
            publish(current);
        }
        for (const auto& packet : packets)
            send_packet(config.ports.at(packet.to), packet.body);
    }

    void send_packet(unsigned short port, const std::string& message) {
        if (faults && faults->intercept(port,message)) return;
        send_now(port,message);
    }

    void send_now(unsigned short port, const std::string& message) {
        auto target = tcp::loopback(port);
        // UDP is best effort. Failed sends never count as evidence of health.
        ::sendto(udp.id, message.data(), static_cast<int>(message.size()), 0,
                 reinterpret_cast<sockaddr*>(&target), sizeof target);
    }

    void probe_all() {
        const auto token = std::to_string(started.time_since_epoch().count()) + "-" +
                           std::to_string(++sequence);
        for (auto& entry : peers) {
            entry.second.outstanding = token; // Only the monitor accesses this field.
            send_packet(config.ports.at(entry.first), "NDB1 PROBE " + config.self + " " + token);
        }
    }

    void receive_one() {
        sockaddr_in from{};
        Length size = sizeof from;
        char data[Wal::limit + 256];
        const int n = recvfrom(udp.id, data, sizeof data, 0,
                               reinterpret_cast<sockaddr*>(&from), &size);
        // Unreachable UDP peers can also produce a socket error on Windows.
        if (n <= 0 || n >= static_cast<int>(sizeof data) ||
            from.sin_addr.s_addr != htonl(INADDR_LOOPBACK)) return;
        std::istringstream packet(std::string(data, n));
        std::string magic, kind, sender, token, extra;
        if (!(packet >> magic >> kind >> sender >> token) ||
            !peers.count(sender) ||
            config.ports.at(sender) != ntohs(from.sin_port) ||
            token.size() > 48 || token.find_first_not_of("0123456789-") != std::string::npos) return;
        if (election && magic == (replicated ? "RAFT2" : "RAFT1")) {
            RaftRpc rpc;
            if (rpc.decode(kind,token,packet,replicated))
                dispatch(election->receive(kind, sender, rpc, Clock::now()));
            return;
        }
        if (magic != "NDB1" || packet >> extra) return;
        if (kind == "PROBE") {
            send_packet(ntohs(from.sin_port), "NDB1 ACK " + config.self + " " + token);
        } else if (kind == "ACK") {
            auto& peer = peers.at(sender);
            if (token != peer.outstanding) return; // Late or duplicate reply.
            peer.outstanding.clear();
            std::lock_guard<std::mutex> guard(state);
            peer.last_ack = Clock::now();
        }
    }

    void run() {
        auto next = Clock::now();
        while (!stopping.load()) {
            const auto now = Clock::now();
            if (election) {
                auto outgoing = election->tick(now);
                if (!outgoing.empty()) dispatch(outgoing);
            }
            if (replicated) process_request();
            if (faults) faults->drain([this](auto port,const auto& msg){ send_now(port,msg); });
            if (now >= next) {
                probe_all();
                next = now + interval;
            }
            fd_set read_set;
            FD_ZERO(&read_set);
            FD_SET(udp.id, &read_set);
            timeval timeout{0, 25000}; // Wake regularly for timers and shutdown.
#ifdef _WIN32
            const int nfds = 0; // Winsock ignores this argument.
#else
            const int nfds = udp.id + 1;
#endif
            const int ready = select(nfds, &read_set, nullptr, nullptr, &timeout);
            if (ready > 0) receive_one();
            if (ready < 0) std::this_thread::sleep_for(Ms(25));
        }
    }

public:
    Cluster(const Membership& members, bool enable_raft, bool replicate, bool lab) : config(members), replicated(replicate) {
        if (lab) faults.emplace();
        for (const auto& item : config.ports)
            if (item.first != config.self) peers.emplace(item.first, Peer{});
        auto local = tcp::loopback(config.ports.at(config.self));
#ifndef _WIN32
        if (udp.id >= FD_SETSIZE) throw std::runtime_error("UDP descriptor exceeds select limit");
#endif
        if (::bind(udp.id, reinterpret_cast<sockaddr*>(&local), sizeof local) != 0)
            throw std::runtime_error("Cannot bind cluster UDP port");
        if (enable_raft) {
            election.emplace(config, replicate);
            publish(election->status());
        }
    }

    void start() {
        monitor = std::thread([this] {
            try { run(); }
            catch (const std::exception& error) {
                std::cerr << "Fatal monitor failure: " << error.what() << std::endl;
                std::_Exit(EXIT_FAILURE);
            }
        });
    }

    bool suppress_reply(const std::string& line, const std::string& result) {
        return faults && faults->lose_reply(line,result);
    }

    bool replica_mode() const { return replicated; }

    // Workers wait on futures without holding the monitor mutex. Only the
    // monitor mutates Raft state, including the map of outstanding clients.
    std::string submit(const std::string& command) {
        const auto until = Clock::now() + Ms(1800);
        ReplicatedLog::Reply reply;
        auto result = reply.get_future();
        {
            std::lock_guard<std::mutex> guard(state);
            if (requests.size() >= 16) return "ERR server busy";
            requests.push_back({command, std::move(reply), until});
        }
        if (result.wait_until(until) != std::future_status::ready)
            return "ERR timeout; outcome unknown";
        return result.get();
    }

    bool election_mode() const { return election.has_value(); }

    std::string raft_status() {
        std::lock_guard<std::mutex> guard(state);
        return snapshot;
    }
    ~Cluster() {
        stopping.store(true);
        if (monitor.joinable()) monitor.join();
    }

    std::string events() {
        std::lock_guard<std::mutex> guard(state);
        if (!election) return "DISABLED";
        std::string result;
        for (const auto& event : history) {
            if (!result.empty()) result += " | ";
            result += event;
        }
        return result;
    }

    std::string status() {
        std::lock_guard<std::mutex> guard(state);
        const auto now = Clock::now();
        std::ostringstream out;
        out << "SELF " << config.self;
        for (const auto& [name, peer] : peers) {
            const bool seen = peer.last_ack != Clock::time_point{};
            const auto age = std::chrono::duration_cast<Ms>(now - (seen ? peer.last_ack : started));
            const char* label = age >= unreachable ? "UNREACHABLE" :
                                age >= suspect ? "SUSPECT" : seen ? "UP" : "UNKNOWN";
            out << " " << name << ":" << label << ":"
                << (seen ? std::to_string(age.count()) : "-");
        }
        return out.str();
    }
};
