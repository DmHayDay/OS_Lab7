#include "job_table.h"
#include <algorithm>

std::string JobTable::submit(const std::string& id, const std::string& owner,
                             int pages, char priority) {
    // Аргументи не спільні, тому перевіряємо їх ще без мютекса
    if (id.empty() || pages < 1 || pages > 100) return "BAD_REQUEST";
    if (priority != 'H' && priority != 'L') return "BAD_REQUEST";

    std::lock_guard<std::mutex> lock(m_);
    if (stopped_) return "HELPER_ERROR";
    if (jobs_.count(id)) return "DUPLICATE";
    if (jobs_.size() >= MAX_JOBS) return "BUSY";

    Job job;
    job.id = id;
    job.owner = owner;
    job.pages = pages;
    job.priority = priority;
    jobs_[id] = job;
    order_.push_back(id);
    (priority == 'H' ? high_ : low_).push_back(id);
    cv_.notify_one();             // диспетчере, є робота
    return "OK";
}

std::string JobTable::cancel(const std::string& id, const std::string& client) {
    std::lock_guard<std::mutex> lock(m_);
    auto it = jobs_.find(id);
    if (it == jobs_.end()) return "NOT_FOUND";

    Job& job = it->second;        // посилання: змінюємо саме запис у таблиці
    if (job.owner != client) return "CONFLICT";
    if (job.state != State::QUEUED) return "BAD_STATE";

    job.state = State::CANCELLED;
    auto& queue = (job.priority == 'H') ? high_ : low_;
    queue.erase(std::remove(queue.begin(), queue.end(), id), queue.end());
    return "OK";
}

void JobTable::start() {
    std::lock_guard<std::mutex> lock(m_);
    started_ = true;
    cv_.notify_one();
}

std::optional<Job> JobTable::takeNext() {
    std::lock_guard<std::mutex> lock(m_);
    return takeLocked();
}

std::optional<Job> JobTable::waitNext() {
    std::unique_lock<std::mutex> lock(m_);
    while (!stopped_) {
        if (auto job = takeLocked()) return job;
        cv_.wait(lock);           // відпускає m_ і спить, після пробудження бере знову
    }
    return std::nullopt;
}

std::optional<Job> JobTable::takeLocked() {
    // Один мютекс на всю дію: між вибором і PRINTING ніхто не втрутиться
    if (!started_ || stopped_) return std::nullopt;

    int printer = !busy_[0] ? 1 : !busy_[1] ? 2 : 0;
    if (printer == 0) return std::nullopt;             // обидва зайняті

    auto& queue = !high_.empty() ? high_ : low_;       // H перед L
    if (queue.empty()) return std::nullopt;

    Job& job = jobs_.at(queue.front());                // FIFO: беремо перше
    queue.pop_front();
    job.state = State::PRINTING;
    job.printer = printer;
    busy_[printer - 1] = true;
    return job;                                        // назовні йде копія
}

bool JobTable::finish(const std::string& id) {
    std::lock_guard<std::mutex> lock(m_);
    auto it = jobs_.find(id);
    if (it == jobs_.end() || it->second.state != State::PRINTING) return false;
    it->second.state = State::DONE;
    busy_[it->second.printer - 1] = false;             // принтер знову вільний
    cv_.notify_one();
    return true;
}

std::optional<Job> JobTable::find(const std::string& id) const {
    std::lock_guard<std::mutex> lock(m_);
    auto it = jobs_.find(id);
    if (it == jobs_.end()) return std::nullopt;
    return it->second;
}

void JobTable::stop() {
    std::lock_guard<std::mutex> lock(m_);
    stopped_ = true;
    cv_.notify_all();
}

std::vector<Job> JobTable::failPrinting() {
    std::lock_guard<std::mutex> lock(m_);
    stopped_ = true;
    std::vector<Job> failed;
    for (const auto& id : order_) {
        Job& job = jobs_.at(id);
        if (job.state != State::PRINTING) continue;
        job.state = State::HELPER_ERROR;
        failed.push_back(job);
    }
    cv_.notify_all();
    return failed;
}

std::vector<Job> JobTable::list() const {
    std::lock_guard<std::mutex> lock(m_);
    std::vector<Job> result;
    for (const auto& id : order_) result.push_back(jobs_.at(id));
    return result;
}
