#pragma once
#include <charconv>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>

struct Membership {
    std::string self;
    std::map<std::string, unsigned short> ports;
    std::filesystem::path wal_path;

    Membership(const std::string& id, const std::filesystem::path& config) : self(id) {
        std::ifstream input(config);
        if (!input) throw std::runtime_error("Cannot open cluster configuration");
        std::set<unsigned short> used;
        std::string line;
        int number = 0;
        while (std::getline(input, line)) {
            ++number;
            std::istringstream row(line.substr(0, line.find('#')));
            std::string name, text, extra;
            if (!(row >> name)) continue;
            row >> text;
            unsigned short port = 0;
            const auto end = text.data() + text.size();
            const auto parsed = std::from_chars(text.data(), end, port);
            const std::string allowed = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
            if (name.size() > 16 || name.find_first_not_of(allowed) != std::string::npos ||
                parsed.ec != std::errc{} || parsed.ptr != end || port == 0 || row >> extra ||
                ports.count(name) || !used.insert(port).second) {
                throw std::runtime_error("Invalid or duplicate member on line " + std::to_string(number));
            }
            ports.emplace(name, port);
        }
        if (input.bad() || ports.size() < 2 || ports.size() > 16)
            throw std::runtime_error("Expected 2 to 16 cluster members");
        if (!ports.count(self)) throw std::runtime_error("Node ID absent from configuration");
        wal_path = config.parent_path() / ("cluster-" + self + ".wal");
    }
};
