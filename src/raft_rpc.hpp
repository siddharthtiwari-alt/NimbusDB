#pragma once
#include "wal.hpp"
#include "snapshot.hpp"
#include <algorithm>
#include <iterator>
#include <charconv>
#include <sstream>

// RAFT2 handles a single request or response per UDP datagram.
// APPEND prevIndex prevTerm leaderCommit entryTerm [command with spaces]
// An entryTerm of 0 means a heartbeat with no entry.
struct RaftRpc {
    using Number = std::uint64_t;
    Number term{}, index{}, previous_term{}, commit{}, entry_term{};
    Number offset{}, total{}, checksum{};
    std::string command;

    static bool parse(const std::string& token, Number& value) {
        const auto end = token.data()+token.size();
        const auto result = std::from_chars(token.data(),end,value);
        return result.ec == std::errc{} && result.ptr == end;
    }

    bool decode(const std::string& kind, const std::string& token,
                std::istringstream& packet, bool replicated) {
        if (!parse(token,term) || !term) return false;
        auto read = [&](Number& value) {
            std::string text;
            return (packet >> text) && parse(text,value);
        };
        if (replicated && kind=="INSTALL") {
            if (!read(index) || !read(previous_term) || !read(offset) || !read(total) ||
                !read(checksum) || !index || !previous_term || previous_term>term ||
                total>Wal::max_image || offset>=total || checksum>0xffffffffu ||
                packet.get()!=' ') return false;
            command.assign(std::istreambuf_iterator<char>(packet),std::istreambuf_iterator<char>());
            return offset%Snapshot::chunk==0 && command.size()==std::min<Number>(Snapshot::chunk,total-offset);
        } else if (replicated && kind=="INSTALLED") {
            if (!read(index) || !read(offset)) return false;
        } else if (replicated && kind=="FLOOR") {
            if (!read(index) || !read(previous_term) || !index || !previous_term) return false;
        } else if (replicated && kind == "APPEND") {
            if (!read(index) || !read(previous_term) || !read(commit) || !read(entry_term))
                return false;
            if ((index==0) != (previous_term==0) || previous_term > term) return false;
            if (entry_term) {
                if (entry_term > term || entry_term < previous_term || packet.get() != ' ')
                    return false;
                std::getline(packet,command);
                if (command.empty() || command.size() > Wal::limit) return false;
                for (unsigned char c : command) if (c < 32 || c == 127) return false;
            }
        } else if (replicated && kind == "REQUEST") {
            if (!read(index) || !read(previous_term) || previous_term > term ||
                ((index==0) != (previous_term==0))) return false;
        } else if (replicated && (kind == "MATCH" || kind == "REJECT")) {
            if (!read(index)) return false;
        } else if (kind != "GRANT" && kind != "DENY" &&
                   (replicated || (kind != "REQUEST" && kind != "BEAT" && kind != "ACK"))) {
            return false;
        }
        std::string extra;
        return !(packet >> extra);
    }
};
