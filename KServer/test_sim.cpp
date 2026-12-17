// ТИМЧАСОВА заміна printer_sim, щоб перевіряти сервер, поки справжнього немає.
// Не пише print.csv. У готовому проєкті не використовується.
#include "common/line_io.h"
#include "protocol.h"
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <mutex>
#include <thread>
#include <unistd.h>
#include <vector>

static std::mutex outMutex;
static void reply(const std::string& line) {
    std::lock_guard<std::mutex> lock(outMutex);
    write_all(STDOUT_FILENO, line + '\n');
}

int main() {
    std::signal(SIGPIPE, SIG_IGN);
    reply("READY;" + std::to_string(getpid()));
    std::vector<std::thread> jobs;
    std::string buffer, line;
    while (read_line(STDIN_FILENO, buffer, line, 512)) {
        auto f = split(line);
        if (f[0] == "END") break;
        if (f[0] == "PROBE" && f.size() == 3) reply("ACK;" + f[1] + ";" + f[2]);
        if (f[0] == "PRINT" && f.size() == 4)
            jobs.emplace_back([f] {
                reply("STARTED;" + f[1] + ";" + f[2]);
                std::this_thread::sleep_for(std::chrono::milliseconds(200 * std::atoi(f[3].c_str())));
                reply("DONE;" + f[1] + ";" + f[2]);
            });
    }
    for (auto& t : jobs) t.join();
}
