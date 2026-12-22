#pragma once
#include "membership.hpp"
#include "replication.hpp"
#include "raft_rpc.hpp"
#include <optional>
#include <chrono>
#include <limits>
#include <random>
#include <vector>

// The Day 5 lab runs with no log. Day 6 adds log-aware voting and AppendEntries.
// Only the cluster monitor calls this state machine. Its clock is monotonic.
class Election {
    using Clock = std::chrono::steady_clock;
    long long recovery_us = 0;
    using Time = Clock::time_point;
    using Ms = std::chrono::milliseconds;
    using Term = std::uint64_t;
    enum class Role { follower, candidate, leader };
    const Membership& members;
    Wal journal;
    std::optional<ReplicatedLog> log;
    Term term = 0;
    std::string voted_for = "."; // Not a valid node ID.
    Role role = Role::follower;
    std::string leader = ".";
    std::set<std::string> votes;
    std::mt19937 rng{std::random_device{}()};
    Time deadline{}, next_beat{};
    static constexpr Ms heartbeat{150};

    std::size_t majority() const { return members.ports.size() / 2 + 1; }

    void reset_timer(Time now) {
        deadline = now + Ms(std::uniform_int_distribution<int>(650, 1150)(rng));
    }

    // One synced record contains both fields. Send nothing until append succeeds.
    void persist(Term next, const std::string& vote) {
        journal.append(std::to_string(next) + " " + vote);
        term = next;
        voted_for = vote;
    }

    void follow(const std::string& id) {
        if (role == Role::leader && log) log->step_down();
        role = Role::follower;
        leader = id;
        votes.clear();
    }

public:
    struct Packet { std::string to, body; };
    using Outbox = std::vector<Packet>;

private:
    Packet message(const std::string& to, const std::string& kind) const {
        const bool snapshot=log && kind=="APPEND" && log->peers.at(to).next<=log->floor();
        std::string body = log ? "RAFT2 " : "RAFT1 ";
        body += (snapshot ? "INSTALL" : kind) + " " + members.self + " " + std::to_string(term);
        if (log && kind == "REQUEST")
            body += " " + std::to_string(log->last()) + " " + std::to_string(log->at(log->last()));
        if (log && kind == "APPEND") body += snapshot ? log->chunk(to) : log->payload(to);
        return {to, body};
    }

    Outbox broadcast(const std::string& kind) const {
        Outbox result;
        for (const auto& entry : members.ports)
            if (entry.first != members.self) result.push_back(message(entry.first, kind));
        return result;
    }

public:
    Election(const Membership& config, bool replicate) :
        members(config), journal(config.wal_path.parent_path() / ((replicate ? "replica-" : "election-") + config.self + ".raft"), Wal::limit + 64, replicate) {
        if (replicate) log.emplace(journal);
        const auto start = Clock::now();
        journal.replay([this](const std::string& line) {
            if (log && line.rfind("S ",0)==0) {
                const auto end=line.find('\n');
                if (end==std::string::npos || term) return false;
                std::istringstream header(line.substr(2,end-2));
                Term index{},included{};
                if (!(header>>term>>voted_for>>index>>included) || !header.eof() ||
                    !term || !included || included>term ||
                    (voted_for!="." && !members.ports.count(voted_for))) return false;
                return log->recover_snapshot(index,included,line.substr(end+1));
            }
            if (log && (line.rfind("E ",0)==0 || line.rfind("C ",0)==0))
                return log->restore(line,term);
            std::istringstream record(line);
            std::string value, vote, extra;
            Term saved{};
            if (!(record >> value >> vote) || record >> extra || !RaftRpc::parse(value, saved) || !saved ||
                saved < term || (vote != "." && !members.ports.count(vote))) return false;
            if (saved == term && (voted_for != "." || vote == ".")) return false;
            term = saved;
            voted_for = vote;
            return true;
        });
        recovery_us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count();
        reset_timer(Clock::now());
    }

    Outbox tick(Time now) {
        if (role == Role::leader) {
            if (now < next_beat) return {};
            next_beat = now + heartbeat;
            return broadcast(log ? "APPEND" : "BEAT");
        }
        if (now < deadline) return {};
        if (term == std::numeric_limits<Term>::max())
            throw std::runtime_error("Election term exhausted");
        persist(term + 1, members.self);
        role = Role::candidate;
        leader = ".";
        votes = {members.self};
        reset_timer(now);
        return broadcast("REQUEST");
    }

    Outbox receive(const std::string& kind, const std::string& sender,
                   const RaftRpc& rpc, Time now) {
        const Term incoming = rpc.term;
        if (sender == members.self || !members.ports.count(sender)) return {};
        if (incoming < term) {
            if (kind == "REQUEST" || kind == "BEAT" || kind == "APPEND" || kind == "INSTALL") return {message(sender, "DENY")};
            return {}; // Never answer an obsolete response with another response.
        }
        if (incoming > term) {
            const bool was_leader = role == Role::leader;
            persist(incoming, ".");
            follow(".");
            if (was_leader) reset_timer(now);
        }

        if (kind == "REQUEST") {
            // Raft compares last term first; only equal terms use length.
            if (log && std::make_pair(rpc.previous_term,rpc.index) <
                       std::make_pair(log->at(log->last()),log->last()))
                return {message(sender,"DENY")};
            if (voted_for != "." && voted_for != sender) return {message(sender, "DENY")};
            if (voted_for == ".") persist(term, sender);
            reset_timer(now);
            return {message(sender, "GRANT")};
        }
        if (log && kind=="INSTALL") {
            follow(sender);
            reset_timer(now);
            const auto next=log->install(rpc.index,rpc.previous_term,rpc.offset,rpc.total,
                                         rpc.checksum,rpc.command,term,voted_for);
            auto response=message(sender,"INSTALLED");
            response.body+=" "+std::to_string(rpc.index)+" "+std::to_string(next);
            return {response};
        }
        if (log && kind == "APPEND") {
            follow(sender);
            reset_timer(now);
            if (rpc.index < log->floor()) {
                auto floor=message(sender,"FLOOR");
                floor.body+=" "+std::to_string(log->floor())+" "+std::to_string(log->floor_term());
                return {floor};
            }
            const bool ok = log->accept(rpc.index, rpc.previous_term, rpc.commit,
                                        rpc.entry_term, rpc.command);
            auto response = message(sender, ok ? "MATCH" : "REJECT");
            response.body += " " + std::to_string(rpc.index + (ok && rpc.entry_term != 0));
            return {response};
        }
        if (log && role == Role::leader) {
            if (kind=="INSTALLED" && log->advance_transfer(sender,rpc.index,rpc.offset))
                return {message(sender,"APPEND")};
            if (kind=="FLOOR") {
                auto& p=log->peers.at(sender);
                if (rpc.index>=p.next && rpc.index>=log->floor() && rpc.index<=log->last() &&
                    log->at(rpc.index)==rpc.previous_term) {
                    p.next=rpc.index+1;
                    return {message(sender,"APPEND")};
                }
            }
            if (kind == "REJECT" && log->backtrack(sender,rpc.index))
                return {message(sender,"APPEND")};
            if (kind == "MATCH") {
                const auto before = log->commit_index();
                const auto old_match = log->peers.at(sender).match;
                log->acknowledge(sender,rpc.index,term,majority());
                if (log->commit_index() > before) return broadcast("APPEND");
                if (log->peers.at(sender).match > old_match &&
                    log->peers.at(sender).next <= log->last())
                    return {message(sender,"APPEND")};
            }
        }
        if (kind == "BEAT") {
            follow(sender);
            reset_timer(now);
            return {message(sender, "ACK")};
        }
        if (kind == "GRANT" && role == Role::candidate) {
            votes.insert(sender); // Duplicate packets cannot create additional votes.
            if (votes.size() >= majority()) {
                role = Role::leader;
                leader = members.self;
                if (log) log->lead(members, term);
                next_beat = now + heartbeat;
                return broadcast(log ? "APPEND" : "BEAT");
            }
        }
        return {};
    }

    Outbox submit(const std::string& command, ReplicatedLog::Reply reply) {
        if (command=="SNAPSHOT") {
            reply.set_value(log->compact(term,voted_for));
            if (role==Role::leader) return broadcast("APPEND");
        } else if (command.rfind("LOCAL GET ",0)==0 || command == "LOCAL SIZE") {
            reply.set_value(log->local(command.substr(6)));
        } else if (role != Role::leader) {
            reply.set_value("ERR not leader; leader=" + leader);
        } else if (command.rfind("ONCE ",0)==0 && !Once{}.parse(command)) {
            reply.set_value("ERR use ONCE id SET|DEL|INCR ...");
        } else if (command.rfind("ONCE ",0)!=0 && command != "SIZE" && command.rfind("SET ",0) != 0 &&
                   command.rfind("DEL ",0) != 0 && command.rfind("INCR ",0) != 0 &&
                   command.rfind("GET ",0) != 0) {
            reply.set_value("ERR unsupported replica command");
        } else if (log->propose(term, command, std::move(reply))) {
            // Reads also go through the log so a stale leader cannot serve them.
            return broadcast("APPEND");
        }
        return {};
    }

    std::string status() const {
        const char* label = role == Role::leader ? "LEADER" :
                            role == Role::candidate ? "CANDIDATE" : "FOLLOWER";
        std::ostringstream out;
        out << "ID " << members.self << " ROLE " << label << " TERM " << term
            << " LEADER " << leader << " VOTED " << voted_for
            << " VOTES " << votes.size() << " QUORUM " << majority();
        if (log) out << log->status() << " RECOVERY_US " << recovery_us;
        return out.str();
    }
};
