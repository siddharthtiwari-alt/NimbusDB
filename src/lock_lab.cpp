// Standalone teaching program. No database files or server locks are used.
#include <future>
#include <iostream>
#include <mutex>
#include <thread>

// Both participants arrive before either continues.
struct Rendezvous {
    std::promise<void> arrived[2];
    std::future<void> ready[2]{arrived[0].get_future(), arrived[1].get_future()};
    void meet(int id) {
        arrived[id].set_value();
        ready[1-id].wait();
    }
};

int main() {
    std::mutex locks[2];
    Rendezvous first_held, probes_done;
    bool blocked[2]{};

    auto probe = [&](int id) {
        std::unique_lock<std::mutex> first(locks[id]);
        first_held.meet(id);
        // A normal lock() here would wait forever. try_to_lock returns immediately.
        std::unique_lock<std::mutex> second(locks[1-id], std::try_to_lock);
        blocked[id] = !second.owns_lock();
        probes_done.meet(id); // Keep both first locks held until both probes finish.
    };
    std::thread a(probe, 0), b(probe, 1);
    a.join();
    b.join();
    if (!blocked[0] || !blocked[1]) return 1;
    std::cout << "A holds X and cannot acquire Y.\n"
              << "B holds Y and cannot acquire X.\n"
              << "Blocking both here would deadlock. The probes returned instead.\n";

    int completed = 0;
    auto safe = [&](int id) {
        std::scoped_lock both(locks[id], locks[1-id]);
        ++completed;
    };
    std::thread c(safe, 0), d(safe, 1);
    c.join();
    d.join();
    std::cout << "Using std::scoped_lock for the pair: " << completed << "/2 completed.\n";
    return completed == 2 ? 0 : 1;
}
