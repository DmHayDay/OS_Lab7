// ТИМЧАСОВА ЗАГЛУШКА для перевірки printer_sim.cpp. НЕ КОМІТИТИ: її замінює printer.cpp
// Студента 3. Моделює два принтери: STARTED, затримка 200 мс на сторінку, DONE.
#include "printer.h"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace {

struct Slot {
    std::string name;
    std::mutex m;
    std::condition_variable cv;
    bool has = false;   // є завдання (лишається true до кінця друку)
    bool stop = false;
    std::string job;
    int pages = 0;
    std::thread th;
};

Slot g_slots[2];
EventFn g_cb;
bool g_running = false;

void worker(Slot* s) {
    std::unique_lock<std::mutex> lk(s->m);
    while (true) {
        s->cv.wait(lk, [s] { return s->has || s->stop; });
        if (!s->has) return;  // stop без завдання
        std::string job = s->job;
        int pages = s->pages;
        lk.unlock();
        g_cb("STARTED;" + s->name + ";" + job);
        std::this_thread::sleep_for(std::chrono::milliseconds(200 * pages));
        g_cb("DONE;" + s->name + ";" + job);
        lk.lock();
        s->has = false;
    }
}

}  // namespace

bool start_printers(EventFn on_event) {
    g_cb = std::move(on_event);
    g_slots[0].name = "P1";
    g_slots[1].name = "P2";
    for (auto& s : g_slots) s.th = std::thread(worker, &s);
    g_running = true;
    return true;
}

bool submit_job(const std::string& printer, const std::string& job_id, int pages) {
    if (!g_running) return false;
    for (auto& s : g_slots) {
        if (s.name != printer) continue;
        std::lock_guard<std::mutex> lk(s.m);
        if (s.has || s.stop) return false;
        s.job = job_id;
        s.pages = pages;
        s.has = true;
        s.cv.notify_one();
        return true;
    }
    return false;
}

void stop_printers() {
    if (!g_running) return;
    for (auto& s : g_slots) {
        {
            std::lock_guard<std::mutex> lk(s.m);
            s.stop = true;
        }
        s.cv.notify_one();
    }
    for (auto& s : g_slots) s.th.join();
    g_running = false;
}
