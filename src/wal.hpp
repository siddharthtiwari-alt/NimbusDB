#pragma once
#include "log_file.hpp"
#include <cstdint>
#include <iostream>
#include <optional>
#include <vector>

// Wire format: NDB1 | length | ~length | command | CRC32(command).
// All integers are unsigned 32-bit little-endian. No struct padding on disk.
class Wal {
    std::filesystem::path path;
    // The stable lock survives closing the old journal for Windows replacement.
    std::optional<LogFile> owner;
    std::optional<LogFile> file;
    const std::uint32_t record_limit;
    using Word = std::uint32_t;

    static std::string pack(Word n) {
        std::string bytes;
        for (int i = 0; i < 4; ++i) {
            bytes.push_back(static_cast<char>(n & 255));
            n >>= 8;
        }
        return bytes;
    }

    static Word unpack(const std::string& bytes, int offset) {
        Word n = 0;
        for (int i = 3; i >= 0; --i)
            n = (n << 8) | static_cast<unsigned char>(bytes[offset + i]);
        return n;
    }

    // Standard CRC-32 for accidental damage. It does not authenticate records.
    static Word crc(const std::string& text) {
        Word value = 0xffffffffu;
        for (unsigned char c : text) {
            value ^= c;
            for (int i = 0; i < 8; ++i)
                value = (value >> 1) ^ ((value & 1) ? 0xedb88320u : 0u);
        }
        return ~value;
    }

public:
    static constexpr Word limit = 4096;
    static constexpr Word max_image = 32*1024*1024;
    static Word checksum(const std::string& bytes) { return crc(bytes); }
    explicit Wal(const std::filesystem::path& target, Word capacity = limit, bool compactable=false)
        : path(target), record_limit(capacity) {
        if (compactable) owner.emplace(path.string()+".lock");
        file.emplace(path);
    }

    static std::string frame(const std::string& magic,const std::string& data) {
        const auto size = static_cast<Word>(data.size());
        return magic + pack(size) + pack(~size) + data + pack(crc(data));
    }

    void compact(const std::string& snapshot, const std::vector<std::string>& tail) {
        if (!owner || snapshot.size() > max_image+128) throw std::runtime_error("Invalid snapshot");
        const auto temp = path.string()+".stage";
        {
            LogFile replacement(temp);
            replacement.trim(0);
            replacement.write_all(frame("NDS1",snapshot));
            for (const auto& line : tail) replacement.write_all(frame("NDB1",line));
            replacement.sync();
        }
        file.reset();
        LogFile::publish(temp,path);
        file.emplace(path);
        file->seek_end();
    }

    void append(const std::string& line) {
        if (line.empty() || line.size() > record_limit) throw std::runtime_error("Invalid WAL length");
        file->write_all(frame("NDB1",line));
        file->sync(); // If this fails, abort the server before mutation or reply.
    }

    template<class Apply>
    void replay(Apply apply) {
        long long good = 0;
        std::size_t count = 0;
        auto repair_tail = [&] {
            file->trim(good);
            std::cerr << "Trimmed incomplete WAL tail at byte " << good << '\n';
        };
        for (;;) {
            const auto header = file->read_up_to(12);
            if (header.empty()) break;
            const auto corrupt = [&] {
                throw std::runtime_error("Corrupt WAL at byte " + std::to_string(good) +
                                         ". Preserve the file and restore a good backup.");
            };
            // "N" and "ND" alone cannot distinguish an image from an ordinary entry.
            if (owner && !good && header.size()<3) corrupt();
            if (header.substr(0,4) == "NDS1") {
                if (good || !owner || header.size()!=12) corrupt();
                const Word n=unpack(header,4);
                if (!n || n>max_image+128 || unpack(header,8)!=~n) corrupt();
                const auto body=file->read_up_to(n+4);
                if (body.size()!=n+4 || unpack(body,n)!=crc(body.substr(0,n)) ||
                    !apply("S "+body.substr(0,n))) corrupt();
                good=16+n;
                continue;
            }
            if (header.substr(0, 4) != std::string("NDB1").substr(0, header.size()))
                corrupt();
            if (header.size() < 8) { repair_tail(); break; }
            const Word size = unpack(header, 4);
            if (!size || size > record_limit || header.substr(8) != pack(~size).substr(0,header.size()-8))
                corrupt();
            if (header.size() < 12) { repair_tail(); break; }
            const auto body = file->read_up_to(size + 4);
            if (body.size() < size + 4) { repair_tail(); break; }
            const auto line = body.substr(0, size);
            if (unpack(body, size) != crc(line)) corrupt();
            for (unsigned char c : line) if (c < 32 || c == 127) corrupt();
            if (!apply(line)) corrupt();
            good += 16 + size;
            ++count;
        }
        // Persist repairs and any complete records left behind by a crashed writer.
        file->sync();
        std::cerr << "Recovered " << count << " WAL records (" << good << " bytes)\n";
    }
};
