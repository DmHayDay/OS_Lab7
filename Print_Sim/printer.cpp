// printer.cpp: два віртуальні принтери P1 і P2 для printer_sim (Студент 3).
// Реалізує функції з printer.h. Протокол і формат print.csv - README, розд. 4 і 6.
//
// Потоки:
//   головний (printer_sim) : submit_job, stop_printers
//   P1, P2                 : worker(), друк і події STARTED / DONE
//
// Мютекси: кожен принтер має свій p.m (стан і завдання). print.csv - g_csv_mutex.
// Жоден мютекс не утримується під час виклику g_on_event, інакше можливе
// взаємоблокування з submit_job (див. вимоги в printer.h).

#include "printer.h"

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <mutex>
#include <thread>
#include <unistd.h>

namespace {

constexpr int kMsPerPage = 200;

struct Printer {
    std::string name;                 // "P1" або "P2"
    std::mutex m;                     // захищає поля нижче
    std::condition_variable cv;       // будить worker
    bool busy = false;                // є завдання, друк ще не завершено
    bool stop = false;                // просили завершитися
    std::string job;                  // ID поточного завдання
    int pages = 0;
    std::thread th;
};

Printer g_printers[2];
EventFn g_on_event;
bool g_running = false;               // змінюється лише головним потоком
std::ofstream g_csv;
std::mutex g_csv_mutex;
std::chrono::steady_clock::time_point g_epoch;

long long now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now() - g_epoch).count();
}

// Один рядок у print.csv: id,printer,pid,pages,start_ms,end_ms,state
void write_csv(const std::string& job, const std::string& printer, int pages,
               long long start_ms, long long end_ms) {
    std::lock_guard<std::mutex> lk(g_csv_mutex);
    g_csv << job << ',' << printer << ',' << getpid() << ',' << pages << ','
          << start_ms << ',' << end_ms << ",DONE\n";
    g_csv.flush();                    // запис має бути на диску до DONE
}

void worker(Printer* p) {
    std::unique_lock<std::mutex> lk(p->m);
    while (true) {
        p->cv.wait(lk, [p] { return p->busy || p->stop; });
        if (!p->busy) return;         // stop без завдання: виходимо

        const std::string job = p->job;
        const int pages = p->pages;
        lk.unlock();

        const long long start = now_ms();
        g_on_event("STARTED;" + p->name + ";" + job);
        std::this_thread::sleep_for(std::chrono::milliseconds(kMsPerPage * pages));
        const long long end = now_ms();
        write_csv(job, p->name, pages, start, end);

        // Принтер звільняємо ДО події DONE: сервер надсилає наступний PRINT лише після DONE.
        lk.lock();
        p->busy = false;
        lk.unlock();
        g_on_event("DONE;" + p->name + ";" + job);

        lk.lock();
    }
}

}  // namespace

bool start_printers(EventFn on_event) {
    if (g_running) return false;

    g_csv.open("print.csv", std::ios::trunc);
    if (!g_csv.is_open()) {
        std::fprintf(stderr, "[printer_sim] не вдалося створити print.csv\n");
        return false;
    }
    g_csv << "id,printer,pid,pages,start_ms,end_ms,state\n";
    g_csv.flush();

    g_on_event = std::move(on_event);
    g_epoch = std::chrono::steady_clock::now();
    g_printers[0].name = "P1";
    g_printers[1].name = "P2";
    for (auto& p : g_printers) p.th = std::thread(worker, &p);
    g_running = true;
    return true;
}

bool submit_job(const std::string& printer, const std::string& job_id, int pages) {
    if (!g_running) return false;
    for (auto& p : g_printers) {
        if (p.name != printer) continue;
        std::lock_guard<std::mutex> lk(p.m);
        if (p.busy || p.stop) return false;   // зайнятий або зупиняється
        p.job = job_id;
        p.pages = pages;
        p.busy = true;
        p.cv.notify_one();
        return true;
    }
    return false;                             // невідомий принтер
}

void stop_printers() {
    if (!g_running) return;
    for (auto& p : g_printers) {
        {
            std::lock_guard<std::mutex> lk(p.m);
            p.stop = true;
        }
        p.cv.notify_one();
    }
    // Поточний друк доходить до кінця: worker надішле DONE, потім вийде.
    for (auto& p : g_printers) p.th.join();
    g_csv.close();
    g_running = false;
}
