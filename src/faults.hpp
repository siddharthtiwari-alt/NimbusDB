#pragma once
#include "membership.hpp"
#include "retry.hpp"
#include <chrono>
#include <deque>
#include <mutex>

// Only the optional lab mode installs this filter. It never touches OS networking.
class Faults {
    using Clock = std::chrono::steady_clock;
    struct Packet {
        Clock::time_point due;
        unsigned short port;
        std::string bytes;
    };
    std::deque<Packet> held;
    std::set<unsigned short> blocked;
    unsigned delay_ms = 0, every = 0;
    std::uint64_t sequence = 0, dropped = 0, delayed = 0;
    std::mutex reply_mutex;
    std::string lose_id;
public:
    // The monitor owns packet rules and the delay queue. A worker may only
    // consume the one-shot reply fault after receiving a result from Raft.
    bool lose_reply(const std::string& text, const std::string& reply) {
        Once request;
        if (reply.rfind("ERR",0)==0 || !request.parse(text)) return false;
        std::lock_guard<std::mutex> lock(reply_mutex);
        if (lose_id != request.id) return false;
        lose_id.clear();
        return true;
    }

    std::string configure(const Membership& config, const std::string& command) {
        if (command=="LAB STATS")
            return "BLOCKED " + std::to_string(blocked.size()) +
                   " DROPPED " + std::to_string(dropped) +
                   " DELAYED " + std::to_string(delayed) +
                   " QUEUED " + std::to_string(held.size());
        if (command.rfind("LAB LOSE ",0)==0) {
            auto id=command.substr(9);
            if (!Once::valid_id(id)) return "ERR invalid request ID";
            std::lock_guard<std::mutex> lock(reply_mutex);
            lose_id=id;
            return "OK";
        }
        if (command=="LAB HEAL") {
            blocked.clear();
            delay_ms=every=0;
            std::lock_guard<std::mutex> lock(reply_mutex);
            lose_id.clear();
        } else if (command.rfind("LAB BLOCK ",0)==0) {
            std::istringstream input(command.substr(10));
            std::string name;
            std::set<unsigned short> next;
            while (input>>name) {
                if (name==config.self || !config.ports.count(name)) return "ERR unknown peer";
                next.insert(config.ports.at(name));
            }
            if (next.empty()) return "ERR missing peer";
            blocked=std::move(next);
        } else if (command.rfind("LAB NET ",0)==0) {
            std::istringstream input(command.substr(8));
            int ms,n;
            std::string extra;
            if (!(input>>ms>>n) || input>>extra || ms<0 || ms>2000 || n<0 || n>10000)
                return "ERR use LAB NET delay_ms(0-2000) drop_every(0-10000)";
            delay_ms=ms;
            every=n;
            sequence=0;
        } else return "ERR unknown lab command";
        dropped+=held.size();
        held.clear(); // No delayed packets can cross a newly installed partition.
        return "OK";
    }

    bool intercept(unsigned short port,const std::string& message) {
        if (blocked.count(port) || (every && ++sequence % every==0) || held.size()>=512) {
            ++dropped;
            return true;
        }
        if (!delay_ms) return false;
        held.push_back({Clock::now()+std::chrono::milliseconds(delay_ms),port,message});
        ++delayed;
        return true;
    }

    template<class Send>
    void drain(Send send) {
        while (!held.empty() && held.front().due<=Clock::now()) {
            send(held.front().port,held.front().bytes);
            held.pop_front();
        }
    }
};
