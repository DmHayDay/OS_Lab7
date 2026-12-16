#pragma once
#include <array>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

enum class State { QUEUED, PRINTING, DONE, CANCELLED };

struct Job {
    std::string id;
    std::string owner;            // client_id власника: A, B, C
    int pages = 0;
    char priority = 'L';          // 'H' або 'L'
    State state = State::QUEUED;
    int printer = 0;              // 0 - ще не призначено, 1 - P1, 2 - P2
};

// Єдиний власник стану завдань. Усі публічні функції захищені мютексом.
class JobTable {
public:
    static constexpr std::size_t MAX_JOBS = 20;

    // Повертають "OK" або код помилки з README
    std::string submit(const std::string& id, const std::string& owner,
                       int pages, char priority);
    std::string cancel(const std::string& id, const std::string& client);

    void start();                 // дозволити призначення завдань
    std::optional<Job> takeNext();          // вибрати завдання і принтер
    bool finish(const std::string& id);     // PRINTING -> DONE
    std::vector<Job> list() const;          // копія в порядку подання

private:
    mutable std::mutex m_;
    std::map<std::string, Job> jobs_;       // id -> завдання
    std::vector<std::string> order_;        // порядок подання, для LIST
    std::deque<std::string> high_, low_;    // черги зберігають лише id
    std::array<bool, 2> busy_{false, false};// чи зайняті P1 і P2
    bool started_ = false;
};
