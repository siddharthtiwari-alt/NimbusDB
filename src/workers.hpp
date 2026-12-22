#pragma once
#include "tcp.hpp"
#include "store.hpp"
#include "cluster.hpp"
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

// The accept loop hands each connection to exactly one worker.
class Workers {
    static constexpr int count = 4;
    static constexpr std::size_t capacity = 16;
    Store& store;
    Cluster* cluster;
    std::mutex queue_mutex;
    std::condition_variable available, space;
    std::queue<tcp::Socket> waiting;
    bool stopping = false;
    // Protected by queue_mutex. Only count replicated client submissions.
    std::size_t active = 0, peak_queue = 0;
    std::uint64_t finished = 0;

    std::string worker_status() {
        std::lock_guard<std::mutex> guard(queue_mutex);
        return " BUSY " + std::to_string(active) + " WORKERS " + std::to_string(count)
             + " QUEUED " + std::to_string(waiting.size()) + " CAPACITY " + std::to_string(capacity)
             + " PEAK " + std::to_string(peak_queue) + " FINISHED " + std::to_string(finished);
    }
    std::vector<std::thread> threads;

    void handle(Handle id) {
        std::string request;
        try {
            tcp::timeout(id);
            request = tcp::read_line(id, Wal::limit);
        } catch (const std::runtime_error& error) {
            tcp::send_line(id, std::string("ERR ") + error.what());
            return;
        }

        if (request == "CLUSTER") {
            tcp::send_line(id, cluster ? cluster->status() : "STANDALONE");
            return;
        }

        if (request == "EVENTS") {
            tcp::send_line(id, cluster ? cluster->events() : "DISABLED");
            return;
        }
        if (request == "RAFT") {
            tcp::send_line(id, cluster ? cluster->raft_status() + worker_status() : "DISABLED");
            return;
        }
        if (cluster && cluster->replica_mode() && request != "PING") {
            {
                std::lock_guard<std::mutex> guard(queue_mutex);
                ++active;
            }
            const auto result = cluster->submit(request);
            {
                std::lock_guard<std::mutex> guard(queue_mutex);
                --active;
                ++finished;
            }
            if (!cluster->suppress_reply(request,result)) tcp::send_line(id,result);
            return;
        }
        if (cluster && cluster->election_mode() && request != "PING") {
            tcp::send_line(id, "ERR election lab only: use RAFT, EVENTS, CLUSTER or PING");
            return;
        }

        // A network error affects one client. A storage failure stops this node.
        std::string reply;
        try {
            reply = store.execute(request);
        } catch (const std::exception& error) {
            std::cerr << "Fatal store failure: " << error.what() << std::endl;
            std::_Exit(EXIT_FAILURE);
        }
        tcp::send_line(id, reply);
    }

    void run() {
        for (;;) {
            std::unique_lock<std::mutex> lock(queue_mutex);
            available.wait(lock, [this] { return stopping || !waiting.empty(); });
            if (stopping) return;
            tcp::Socket client = std::move(waiting.front());
            waiting.pop();
            lock.unlock();  // Never hold the queue lock during I/O or store access.
            space.notify_one();
            try {
                handle(client.id);
            } catch (const std::runtime_error&) {
                // Peer left before the response. Keep the worker alive.
            }
        }
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(queue_mutex);
            stopping = true;
        }
        available.notify_all();
        for (auto& thread : threads) thread.join();
    }

public:
    Workers(Store& shared, Cluster* group) : store(shared), cluster(group) {
        try {
            for (int i = 0; i < count; ++i) threads.emplace_back(&Workers::run, this);
        } catch (...) {
            stop(); // Join even if only some threads could be started.
            throw;
        }
    }
    ~Workers() { stop(); }

    void submit(tcp::Socket client) {
        std::unique_lock<std::mutex> lock(queue_mutex);
        // A full queue pauses the sole producer instead of growing without bound.
        space.wait(lock, [this] { return waiting.size() < capacity; });
        waiting.push(std::move(client));
        if (waiting.size() > peak_queue) peak_queue = waiting.size();
        lock.unlock();
        available.notify_one();
    }
};
