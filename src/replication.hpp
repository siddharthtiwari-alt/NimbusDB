#pragma once
#include "membership.hpp"
#include "snapshot.hpp"
#include <algorithm>
#include <future>
#include <functional>
#include <map>
#include <sstream>
#include <vector>

// A single monitor thread owns this log and its state machine.
// Vector slot zero represents the snapshot boundary. Raft indexes stay absolute.
class ReplicatedLog {
public:
    using Index = std::uint64_t;
    using Reply = std::promise<std::string>;
    struct Entry { Index term; std::string command; };
    struct Progress { Index next = 1, match = 0, offset = 0; };
    std::map<std::string, Progress> peers;

private:
    Wal& disk;
    Store machine{nullptr}; // The replicated journal is the only persistence layer.
    Receipts receipts;
    std::vector<Entry> entries{{0, ""}};
    Snapshot base, incoming;
    Index committed = 0, applied = 0, installs = 0;
    Index receiving_term = 0, receiving_size = 0;
    static std::string entry_record(Index i, Index term, const std::string& command) {
        return "E " + std::to_string(i) + " " + std::to_string(term) + " " + command;
    }
    std::map<Index, Reply> pending;

    void apply_through(Index index) {
        committed = index;
        while (applied < committed) {
            const auto& command = entries.at(applied+1-base.index).command;
            const auto result = command == "NOOP" ? std::string{} : receipts.apply(machine,command);
            ++applied;
            auto waiter = pending.find(applied);
            if (waiter != pending.end()) {
                waiter->second.set_value(result);
                pending.erase(waiter);
            }
        }
    }

    // Writing E at an existing index atomically replaces the entire divergent
    // suffix on replay. Only compaction rewrites the journal.
    void replace(Index index, Index term, const std::string& command, bool replay) {
        if (index <= committed || index > last()+1 || term == 0 ||
            term < at(index-1) || command.empty() || command.size() > Wal::limit)
            throw std::runtime_error("Invalid Raft log replacement");
        if (!replay)
            disk.append(entry_record(index,term,command));
        entries.resize(index-base.index);
        entries.push_back({term, command});
    }

public:
    explicit ReplicatedLog(Wal& file) : disk(file) {}
    Index last() const { return base.index+entries.size()-1; }
    Index at(Index i) const { return entries.at(i-base.index).term; }
    Index commit_index() const { return committed; }
    std::string local(const std::string& command) { return machine.execute(command); }

    Index floor() const { return base.index; }
    Index floor_term() const { return base.term; }

    bool recover_snapshot(Index index, Index term, std::string bytes) {
        Snapshot image{index,term,std::move(bytes),0};
        if (!image.restore(machine,receipts)) return false;
        image.crc=Wal::checksum(image.bytes);
        base=std::move(image);
        entries={{base.term,""}};
        applied=committed=base.index;
        return true;
    }

    // This node's vote and term stay local, even for an image from another node.
    // State after the boundary survives only if the prefix actually matches.
    void publish(Snapshot image, Index term, const std::string& vote) {
        std::vector<Entry> kept{{image.term,""}};
        std::vector<std::string> tail;
        if (image.index<=last() && at(image.index)==image.term) {
            for (Index i=image.index+1;i<=last();++i) {
                const auto& e=entries.at(i-base.index);
                kept.push_back(e);
                tail.push_back(entry_record(i,e.term,e.command));
            }
        }
        const auto header=std::to_string(term)+" "+vote+" "+std::to_string(image.index)+
                          " "+std::to_string(image.term)+"\n";
        disk.compact(header+image.bytes,tail);
        entries.swap(kept);
        base=std::move(image);
        applied=committed=base.index;
        for (auto& pair:peers) pair.second.offset=0;
    }

    std::string compact(Index term, const std::string& vote) {
        if (!applied) return "ERR no committed entries";
        if (applied>base.index) {
            auto image=Snapshot::capture(applied,at(applied),machine,receipts);
            if (image.bytes.size()>Wal::max_image) return "ERR snapshot exceeds 32 MiB";
            publish(std::move(image),term,vote);
        }
        return "SNAPSHOT "+std::to_string(base.index)+" TERM "+std::to_string(base.term)+
               " BYTES "+std::to_string(base.bytes.size());
    }

    std::string chunk(const std::string& peer) const {
        const auto pos=peers.at(peer).offset;
        std::ostringstream out;
        out << ' ' << base.index << ' ' << base.term << ' ' << pos << ' '
            << base.bytes.size() << ' ' << base.crc << ' ' << base.bytes.substr(pos,Snapshot::chunk);
        return out.str();
    }

    // Each ACK requests the next byte. Offset zero restarts after a crash.
    // Never expose a partial transfer or replace newer committed state.
    Index install(Index index, Index included_term, Index pos, Index total, std::uint32_t crc,
                  const std::string& part, Index term, const std::string& vote) {
        if (index<=committed) return total;
        if (receiving_term!=term || incoming.index!=index || incoming.term!=included_term ||
            receiving_size!=total || incoming.crc!=crc) {
            if (pos!=0) return 0;
            receiving_term=term;
            receiving_size=total;
            incoming={index,included_term,"",crc};
        }
        if (pos!=incoming.bytes.size()) return incoming.bytes.size();
        incoming.bytes+=part;
        if (incoming.bytes.size()<total) return incoming.bytes.size();
        if (incoming.bytes.size()!=total || Wal::checksum(incoming.bytes)!=crc ||
            !incoming.restore(machine,receipts)) {
            incoming={};
            return 0;
        }
        publish(std::move(incoming),term,vote);
        incoming={};
        ++installs;
        return total;
    }

    bool advance_transfer(const std::string& peer, Index index, Index pos) {
        auto& p=peers.at(peer);
        if (!base.index || index!=base.index || p.next>base.index || pos>base.bytes.size())
            return false;
        if (pos==base.bytes.size()) {
            p.match=base.index;
            p.next=base.index+1;
            p.offset=0;
        } else {
            if (pos!=0 && pos!=p.offset+Snapshot::chunk) return false;
            p.offset=pos;
        }
        return true;
    }

    bool restore(const std::string& line, Index current_term) {
        std::istringstream input(line);
        char type;
        Index i, term;
        if (!(input >> type >> i)) return false;
        if (type == 'C' && i > committed && i <= last() && input.eof()) {
            apply_through(i);
            return true;
        }
        if (type != 'E' || !(input >> term) || term > current_term || input.get() != ' ')
            return false;
        std::string command;
        std::getline(input, command);
        replace(i, term, command, true);
        return true;
    }

    void commit(Index index) {
        if (index <= committed) return;
        if (index > last()) throw std::runtime_error("Commit beyond log");
        disk.append("C " + std::to_string(index));
        apply_through(index);
    }

    void step_down() {
        for (auto& item : pending)
            item.second.set_value("ERR leadership changed; outcome unknown");
        pending.clear();
        peers.clear();
    }

    void lead(const Membership& config, Index term) {
        // Committing a current-term no-op also commits the inherited prefix.
        for (const auto& peer : config.ports)
            if (peer.first != config.self) peers[peer.first] = {last()+1, 0};
        replace(last()+1, term, "NOOP", false);
    }

    bool propose(Index term, const std::string& command, Reply reply) {
        if (pending.size() >= 32) {
            reply.set_value("ERR too many uncommitted requests");
            return false;
        }
        replace(last()+1, term, command, false);
        pending.emplace(last(), std::move(reply));
        return true;
    }

    // AppendEntries sends one entry per packet, or just a prefix check when idle.
    std::string payload(const std::string& peer) const {
        const Index next = peers.at(peer).next;
        std::ostringstream out;
        out << ' ' << next-1 << ' ' << at(next-1) << ' ' << committed;
        if (next <= last()) out << ' ' << at(next) << ' ' << entries.at(next-base.index).command;
        else out << " 0";
        return out.str();
    }

    bool accept(Index prev, Index prev_term, Index leader_commit, Index entry_term,
                const std::string& command) {
        if (prev < base.index || prev > last() || at(prev) != prev_term) return false;
        const Index matched = prev + (entry_term != 0);
        if (entry_term) {
            if (matched > last() || at(matched) != entry_term) {
                if (matched <= committed) return false;
                replace(matched, entry_term, command, false);
            } else if (entries.at(matched-base.index).command != command) {
                return false; // Same term and index must identify the same command.
            }
        }
        // A follower may still have an unrelated suffix beyond this packet.
        commit(std::min(leader_commit, matched));
        return true;
    }

    bool backtrack(const std::string& peer, Index rejected_prev) {
        auto& p = peers.at(peer);
        if (rejected_prev != p.next-1 || rejected_prev <= p.match) return false;
        --p.next;
        return true;
    }

    void acknowledge(const std::string& peer, Index index, Index term, std::size_t quorum) {
        auto& p = peers.at(peer);
        if (index > last() || index > p.next || index <= p.match) return;
        p.match = index;
        p.next = index + 1;
        std::vector<Index> matches{last()}; // The leader already synced its own copy.
        for (const auto& item : peers) matches.push_back(item.second.match);
        std::sort(matches.begin(), matches.end(), std::greater<Index>());
        const Index majority_index = matches.at(quorum-1);
        if (majority_index > committed && at(majority_index) == term)
            commit(majority_index);
    }

    std::string status() const {
        std::ostringstream out;
        out << " LAST " << last() << " LASTTERM " << at(last())
            << " COMMIT " << committed << " APPLIED " << applied
            << " BASE " << base.index << " BASETERM " << base.term
            << " RETAINED " << entries.size()-1 << " INSTALLS " << installs;
        for (const auto& [peer,p] : peers)
            out << " MATCH_" << peer << ' ' << p.match << " NEXT_" << peer << ' ' << p.next;
        return out.str();
    }
};
