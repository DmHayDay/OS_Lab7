#include "job_table.h"
#include <algorithm>

std::string JobTable::submit(const std::string& id, const std::string& owner,
                             int pages, char priority) {
    // Аргументи не спільні, тому перевіряємо їх ще без мютекса
    if (id.empty() || pages < 1 || pages > 100) return "BAD_REQUEST";
    if (priority != 'H' && priority != 'L') return "BAD_REQUEST";

    std::lock_guard<std::mutex> lock(m_);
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
}

std::optional<Job> JobTable::takeNext() {
    // Один мютекс на всю дію: між вибором і PRINTING ніхто не втрутиться
    std::lock_guard<std::mutex> lock(m_);
    if (!started_) return std::nullopt;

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
    return true;
}

std::vector<Job> JobTable::list() const {
    std::lock_guard<std::mutex> lock(m_);
    std::vector<Job> result;
    for (const auto& id : order_) result.push_back(jobs_.at(id));
    return result;
}
