#pragma once
#include "store.hpp"
#include <map>
#include <string>

// Clients create one globally unique ID per logical write and keep it on retry.
struct Once {
    std::string id, command;
    static bool valid_id(const std::string& s) {
        return !s.empty() && s.size() <= 64 &&
            s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-.:")
                == std::string::npos;
    }
    bool parse(const std::string& text) {
        if (text.rfind("ONCE ",0) != 0 || text.size() > Wal::limit) return false;
        for (unsigned char c : text) if (c < 32 || c == 127) return false;
        const auto end = text.find(' ',5);
        if (end == std::string::npos) return false;
        id = text.substr(5,end-5);
        command = text.substr(end+1);
        return valid_id(id) && (command.rfind("SET ",0)==0 ||
                command.rfind("DEL ",0)==0 || command.rfind("INCR ",0)==0);
    }
};

// Owned by the Raft monitor. Replay rebuilds receipts in the same order as rows.
class Receipts {
    friend struct Snapshot;
    struct Result { std::string command, reply; };
    std::map<std::string,Result> completed;
public:
    std::string apply(Store& machine, const std::string& text) {
        if (text.rfind("ONCE ",0)!=0) return machine.execute(text);
        Once request;
        if (!request.parse(text)) return "ERR invalid ONCE request";
        const auto found = completed.find(request.id);
        if (found != completed.end()) {
            if (found->second.command != request.command)
                return "ERR request ID reused for a different command";
            return found->second.reply;
        }
        const auto reply = machine.execute(request.command);
        completed.emplace(request.id,Result{request.command,reply});
        return reply;
    }
};
