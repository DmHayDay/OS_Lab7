#pragma once
// CPU і RAM процесу за PID, для досліду T7
#include <ctime>
#include <fstream>
#include <string>
#include <sys/types.h>

struct Usage {
    double cpuMs = 0;    // час CPU від старту процесу, user + kernel
    long rssKb = 0;      // резидентна пам'ять, VmRSS
};

inline bool readUsage(pid_t pid, Usage& out) {
    clockid_t clock;
    timespec ts{};
    if (clock_getcpuclockid(pid, &clock) != 0 || clock_gettime(clock, &ts) != 0) return false;
    out.cpuMs = ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;

    std::ifstream status("/proc/" + std::to_string(pid) + "/status");
    std::string key;
    while (status >> key) {
        if (key == "VmRSS:") return static_cast<bool>(status >> out.rssKb);
        std::getline(status, key);                // решта рядка не потрібна
    }
    return false;
}
