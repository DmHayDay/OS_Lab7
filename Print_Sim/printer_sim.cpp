// printer_sim: допоміжний процес PrintQueue.
// Запускається сервером: fork + pipe + dup2, тож команди приходять у stdin (fd 0),
// відповіді йдуть у stdout (fd 1), діагностика у stderr (fd 2). Формат: README, розд. 4.
//
// Потоки:
//   головний  : читає stdin, обробляє PRINT / PROBE / END (цей файл)
//   P1, P2    : друк (printer.cpp, Студент 3); повідомляють про події через колбек
//
// Вивід у stdout іде через один мютекс, бо його викликають і головний потік (READY, ACK),
// і потоки принтерів (STARTED, DONE).

#include "line_io.h"
#include "printer.h"

#include <atomic>
#include <csignal>
#include <iostream>
#include <mutex>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

constexpr std::size_t kMaxLine = 512;  // команди сервера короткі (PROBE з token до 64)

std::mutex g_out_mutex;
std::atomic<bool> g_out_broken{false};

void warn(const std::string& msg) {
    std::cerr << "[printer_sim " << getpid() << "] " << msg << '\n';
}

// Один рядок у stdout. write() не буферизується, тож окремий flush не потрібен.
bool send_line(const std::string& line) {
    std::lock_guard<std::mutex> lock(g_out_mutex);
    if (!write_all(STDOUT_FILENO, line + "\n")) {
        g_out_broken = true;  // сервер закрив канал (EPIPE) або помилка запису
        return false;
    }
    return true;
}

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> out;
    std::size_t start = 0;
    while (true) {
        std::size_t pos = s.find(sep, start);
        if (pos == std::string::npos) {
            out.push_back(s.substr(start));
            return out;
        }
        out.push_back(s.substr(start, pos - start));
        start = pos + 1;
    }
}

// 1..max_len символів із набору A-Z a-z 0-9 _
bool valid_name(const std::string& s, std::size_t max_len) {
    if (s.empty() || s.size() > max_len) return false;
    for (char c : s) {
        bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                  (c >= '0' && c <= '9') || c == '_';
        if (!ok) return false;
    }
    return true;
}

// Лише цифри, до 9 знаків (щоб не переповнити int).
bool parse_number(const std::string& s, int& value) {
    if (s.empty() || s.size() > 9) return false;
    int v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10 + (c - '0');
    }
    value = v;
    return true;
}

enum class Action { Continue, Stop };

Action handle_line(const std::string& line) {
    std::vector<std::string> f = split(line, ';');
    const std::string& cmd = f[0];

    if (cmd == "END") {
        return Action::Stop;
    }

    if (cmd == "PROBE") {  // PROBE;<seq>;<token>  ->  ACK;<seq>;<token>
        int seq = 0;
        if (f.size() != 3 || !parse_number(f[1], seq) || !valid_name(f[2], 64)) {
            warn("bad PROBE: " + line);
            return Action::Continue;
        }
        // Відповідаємо одразу: головний потік не зайнятий друком, його роблять P1 і P2.
        return send_line("ACK;" + f[1] + ";" + f[2]) ? Action::Continue : Action::Stop;
    }

    if (cmd == "PRINT") {  // PRINT;<printer>;<job>;<pages>
        int pages = 0;
        if (f.size() != 4 || (f[1] != "P1" && f[1] != "P2") || !valid_name(f[2], 16) ||
            !parse_number(f[3], pages) || pages < 1 || pages > 100) {
            warn("bad PRINT: " + line);
        } else if (!submit_job(f[1], f[2], pages)) {
            // У контракті немає повідомлення про відмову від помічника: лише діагностика.
            // Якщо потрібно, узгодити з Студентом 1 (наприклад, REJECT;P1;J2).
            warn("printer rejected job: " + line);
        }
        return Action::Continue;
    }

    warn("unknown command: " + line);
    return Action::Continue;
}

}  // namespace

int main() {
    // Запис у закритий канал дасть EPIPE (обробляється в send_line), а не вб'є процес.
    signal(SIGPIPE, SIG_IGN);

    if (!start_printers([](const std::string& line) { send_line(line); })) {
        warn("start_printers failed");
        return 1;
    }
    if (!send_line("READY;" + std::to_string(getpid()))) {
        stop_printers();
        return 1;
    }

    std::string buffer, line;  // buffer належить лише цьому потоку
    int exit_code = 0;
    while (!g_out_broken) {
        if (!read_line(STDIN_FILENO, buffer, line, kMaxLine)) {
            // read_line повертає false і для EOF, і для задовгого рядка: розрізняємо.
            if (buffer.find('\n') != std::string::npos || buffer.size() >= kMaxLine) {
                warn("line too long, stopping");
                exit_code = 2;
            } else {
                warn("EOF on stdin, stopping");
            }
            break;
        }
        if (handle_line(line) == Action::Stop) break;
    }

    // Завершує поточний друк (DONE ще буде надіслано, якщо канал живий) і join потоків.
    stop_printers();
    return exit_code;
}
