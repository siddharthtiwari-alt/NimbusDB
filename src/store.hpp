#pragma once

#include "wal.hpp"
#include <charconv>
#include <limits>
#include <mutex>
#include <string>
#include <unordered_map>

// All workers share one map and one ordered log.
class Store {
    friend struct Snapshot;
    std::unordered_map<std::string, std::string> rows;

    Wal* log;
    std::mutex state_mutex;
    bool failed = false;

    // Called with state_mutex already held. Never recursively call execute().
    std::string increment(const std::string& key) {
        std::int64_t value = 0;
        const auto it = rows.find(key);
        if (it != rows.end()) {
            const auto& text = it->second;
            const auto end = text.data() + text.size();
            const auto parsed = std::from_chars(text.data(), end, value);
            if (parsed.ec != std::errc{} || parsed.ptr != end)
                return "ERR expected signed 64-bit integer";
        }
        if (value == std::numeric_limits<std::int64_t>::max())
            return "ERR integer overflow";
        const auto result = std::to_string(value + 1);
        // Log the resulting SET so Day 2's replay format stays unchanged.
        if (log) log->append("SET " + key + " " + result);
        rows.insert_or_assign(key, result);
        return "VALUE " + result;
    }

    std::string apply(const std::string& line, bool replaying) {
        if (line == "PING") return "PONG";
        if (line == "SIZE") return "COUNT " + std::to_string(rows.size());

        // Split only the first two spaces. The remaining value may contain spaces.
        const auto space = line.find(' ');
        const auto op = line.substr(0, space);
        if (op != "SET" && op != "GET" && op != "DEL" && (op != "INCR" || replaying)) {
            return "ERR unknown command";
        }
        if (space == std::string::npos) return "ERR missing key";

        const auto next = line.find(' ', space + 1);
        const auto key = line.substr(space + 1, next - (space + 1));
        if (key.empty() || key.size() > 128) return "ERR invalid key";

        if (op == "SET") {
            if (next == std::string::npos || next + 1 == line.size()) {
                return "ERR missing value";
            }
            if (log && !replaying) log->append(line);
            rows.insert_or_assign(key, line.substr(next + 1));
            return "OK";
        }

        if (next != std::string::npos) return "ERR unexpected argument";
        if (op == "INCR") return increment(key);
        if (op == "DEL") {
            const auto it = rows.find(key);
            if (it == rows.end()) return "NOT_FOUND";
            if (log && !replaying) log->append(line);
            rows.erase(it);
            return "DELETED";
        }

        // find() doesn't create a row when the key is absent.
        const auto found = rows.find(key);
        if (found == rows.end()) return "NOT_FOUND";
        return "VALUE " + found->second;
    }
public:
    explicit Store(Wal* wal) : log(wal) {
        if (log) log->replay([this](const std::string& line) {
            const auto reply = apply(line, true);
            return reply == "OK" || reply == "DELETED";
        });
    }

    std::string execute(const std::string& line) {
        // One critical section orders validation, WAL sync and mutation.
        // Readers copy the value before this guard releases the mutex.
        std::lock_guard<std::mutex> lock(state_mutex);
        if (failed) throw std::runtime_error("Store unavailable after failure");
        try {
            return apply(line, false);
        } catch (...) {
            failed = true; // No worker may append after an uncertain disk write.
            throw;
        }
    }
};
