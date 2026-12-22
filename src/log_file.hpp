#pragma once
#include <cerrno>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>
#include <fcntl.h>
#include <sys/stat.h>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <io.h>
#include <share.h>
#else
#include <sys/file.h>
#include <unistd.h>
#endif

// Own one exclusive file descriptor. Recovery reads sequentially from offset 0.
// Only recovery can truncate. Normal operations append at the current EOF.
class LogFile {
    int fd = -1;
    [[noreturn]] static void fail(const char* what) {
        throw std::system_error(errno, std::generic_category(), what);
    }
public:
    explicit LogFile(const std::filesystem::path& path) {
#ifdef _WIN32
        fd = _wsopen(path.c_str(), _O_BINARY | _O_RDWR | _O_CREAT | _O_NOINHERIT,
                     _SH_DENYRW, _S_IREAD | _S_IWRITE);
        if (fd < 0) fail("WAL open or exclusive lock");
#else
        fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
        if (fd < 0) fail("WAL open");
        if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
            const int error = errno;
            ::close(fd);
            throw std::system_error(error, std::generic_category(), "WAL lock");
        }
#endif
    }
    LogFile(const LogFile&) = delete;
    LogFile& operator=(const LogFile&) = delete;
    ~LogFile() {
#ifdef _WIN32
        _close(fd);
#else
        ::close(fd);
#endif
    }

    void seek_end() {
#ifdef _WIN32
        if (_lseeki64(fd, 0, SEEK_END) < 0) fail("WAL seek end");
#else
        if (::lseek(fd, 0, SEEK_END) < 0) fail("WAL seek end");
#endif
    }

    static void publish(const std::filesystem::path& temp, const std::filesystem::path& main) {
#ifdef _WIN32
        if (!MoveFileExW(temp.c_str(),main.c_str(),MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
            throw std::system_error(GetLastError(),std::system_category(),"Snapshot rename");
#else
        std::filesystem::rename(temp,main);
        const auto dir = main.has_parent_path() ? main.parent_path() : std::filesystem::path(".");
        const int parent = ::open(dir.c_str(),O_RDONLY | O_DIRECTORY);
        if (parent < 0) fail("Snapshot directory open");
        const int result = ::fsync(parent);
        const int error = errno;
        ::close(parent);
        if (result != 0) throw std::system_error(error,std::generic_category(),"Snapshot directory sync");
#endif
    }

    std::string read_up_to(unsigned count) {
        std::string data(count, '\0');
        unsigned used = 0;
        while (used < count) {
#ifdef _WIN32
            const auto n = _read(fd, data.data() + used, count - used);
#else
            const auto n = ::read(fd, data.data() + used, count - used);
#endif
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) fail("WAL read");
            if (n == 0) break; // EOF, distinct from an I/O failure
            used += static_cast<unsigned>(n);
        }
        data.resize(used);
        return data;
    }

    void write_all(const std::string& data) {
        unsigned sent = 0;
        while (sent < data.size()) {
            const auto left = static_cast<unsigned>(data.size() - sent);
#ifdef _WIN32
            const auto n = _write(fd, data.data() + sent, left);
#else
            const auto n = ::write(fd, data.data() + sent, left);
#endif
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) fail("WAL write");
            if (!n) throw std::runtime_error("WAL write made no progress");
            sent += static_cast<unsigned>(n);
        }
    }

    void sync() {
#ifdef _WIN32
        if (_commit(fd) != 0) fail("WAL commit");
#else
        if (::fsync(fd) != 0) fail("WAL fsync");
#endif
    }

    void trim(long long offset) {
#ifdef _WIN32
        const auto error = _chsize_s(fd, offset);
        if (error) throw std::system_error(error, std::generic_category(), "WAL trim");
        if (_lseeki64(fd, offset, SEEK_SET) != offset) fail("WAL seek");
#else
        if (::ftruncate(fd, offset) != 0 || ::lseek(fd, offset, SEEK_SET) != offset)
            fail("WAL trim");
#endif
    }
};
