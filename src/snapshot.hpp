#pragma once
#include "retry.hpp"
#include <iomanip>
#include <sstream>

// Only the monitor touches this state. Decode into temporary maps before swapping.
struct Snapshot {
    using Index = std::uint64_t;
    Index index = 0, term = 0;
    std::string bytes;
    std::uint32_t crc = 0;
    static constexpr std::size_t chunk = 1024;

    static Snapshot capture(Index index, Index term, const Store& store, const Receipts& receipts) {
        std::ostringstream out;
        out << "STATE1 " << index << ' ' << term << '\n';
        for (const auto& [key,value] : store.rows)
            out << "K " << std::quoted(key) << ' ' << std::quoted(value) << '\n';
        for (const auto& [id,r] : receipts.completed)
            out << "R " << id << ' ' << std::quoted(r.command) << ' ' << std::quoted(r.reply) << '\n';
        out << "END\n";
        if (!out) throw std::runtime_error("Snapshot serialization failed");
        Snapshot image{index,term,out.str(),0};
        image.crc=Wal::checksum(image.bytes);
        return image;
    }

    bool restore(Store& store, Receipts& receipts) const {
        std::istringstream in(bytes);
        Index i,t;
        std::string tag;
        if (!(in>>tag>>i>>t) || tag!="STATE1" || i!=index || t!=term || !i || !t) return false;
        decltype(store.rows) rows;
        decltype(receipts.completed) results;
        while (in>>tag) {
            if (tag=="END") {
                if (in.get()!='\n' || in.peek()!=EOF) return false;
                store.rows.swap(rows);
                receipts.completed.swap(results);
                return true;
            }
            std::string key,value,reply;
            if (tag=="K") {
                if (!(in>>std::quoted(key)>>std::quoted(value)) || key.empty() || key.size()>128 ||
                    value.empty() || value.size()>Wal::limit || !rows.emplace(key,value).second)
                    return false;
            } else if (tag=="R") {
                if (!(in>>key>>std::quoted(value)>>std::quoted(reply)) ||
                    !Once{}.parse("ONCE "+key+" "+value) || reply.empty() ||
                    !results.emplace(key,Receipts::Result{value,reply}).second) return false;
            } else return false;
        }
        return false;
    }
};
