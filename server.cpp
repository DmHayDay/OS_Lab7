#include "common/line_io.h"
#include "helper.h"
#include "job_table.h"
#include "journal.h"
#include "protocol.h"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>

// Одне підключення. Сокет закривається сам, коли Client більше нікому не потрібен
struct Client {
    int fd;
    std::string id;               // порожній, поки не було HELLO
    std::mutex sendMutex;         // щоб два потоки не змішали свої рядки

    explicit Client(int f) : fd(f) {}
    ~Client() { close(fd); }

    bool send(const std::string& line) {
        std::lock_guard<std::mutex> lock(sendMutex);
        if (write_all(fd, line + '\n')) return true;
        shutdown(fd, SHUT_RDWR);  // клієнт зник або не читає: від'єднати
        return false;
    }
};

// Хто зараз підключений: A, B, C...
class Clients {
public:
    bool add(const std::string& id, const std::shared_ptr<Client>& client) {
        std::lock_guard<std::mutex> lock(m_);
        return byId_.emplace(id, client).second;   // false, якщо ID зайнятий
    }
    void remove(const std::string& id) {
        std::lock_guard<std::mutex> lock(m_);
        byId_.erase(id);
    }
    // Надіслати подію клієнту, якщо він підключений
    bool sendTo(const std::string& id, const std::string& line) {
        std::shared_ptr<Client> client;
        {
            std::lock_guard<std::mutex> lock(m_);
            auto it = byId_.find(id);
            if (it == byId_.end()) return false;
            client = it->second;
        }
        return client->send(line);                 // вже без мютекса списку
    }
private:
    std::mutex m_;
    std::map<std::string, std::shared_ptr<Client>> byId_;
};

static Clients clients;
static JobTable table;            // одна на всіх, має власний мютекс
static Helper helper;             // зв'язок із printer_sim
static Journal journal("journal_server.csv");
static std::mutex logMutex;

static void log(const std::string& text) {
    std::lock_guard<std::mutex> lock(logMutex);
    std::cout << "[server] " << text << std::endl;
}

static bool validId(const std::string& s, std::size_t maxLen = 16) {
    return !s.empty() && s.size() <= maxLen &&
           s.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                               "abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos;
}

static bool validRequestId(const std::string& s) {
    return !s.empty() && s.size() <= 9 && s[0] != '0' &&
           s.find_first_not_of("0123456789") == std::string::npos;
}

// "5" -> 5. Повертає 0, якщо це не число: submit відхилить його як BAD_REQUEST
static int parsePages(const std::string& s) {
    if (s.empty() || s.size() > 3 ||
        s.find_first_not_of("0123456789") != std::string::npos) return 0;
    return std::stoi(s);
}

static std::string stateName(State state) {
    switch (state) {
        case State::QUEUED:    return "QUEUED";
        case State::PRINTING:  return "PRINTING";
        case State::DONE:      return "DONE";
        case State::CANCELLED: return "CANCELLED";
        case State::HELPER_ERROR: return "HELPER_ERROR";
    }
    return "?";
}

// J1:A:5:L:PRINTING:P2,J2:B:2:H:QUEUED:-
static std::string formatList(const std::vector<Job>& jobs) {
    std::string out;
    for (const Job& job : jobs) {
        if (!out.empty()) out += ',';
        out += job.id + ':' + job.owner + ':' + std::to_string(job.pages) + ':' +
               job.priority + ':' + stateName(job.state) + ':' +
               (job.printer ? "P" + std::to_string(job.printer) : "-");
    }
    return out;
}

// Обробити один запит. false - сеанс завершено
static bool handleRequest(const std::shared_ptr<Client>& client, const std::string& line) {
    auto f = split(line);         // REQ ; request_id ; client_id ; OP ; аргументи
    std::string rid = (f.size() > 1 && validRequestId(f[1])) ? f[1] : "0";
    // Записати результат у журнал
    auto note = [&](const std::string& result) {
        auto field = [&](std::size_t i) { return i < f.size() ? f[i] : std::string(); };
        bool hasObject = field(3) == "SUBMIT" || field(3) == "CANCEL" || field(3) == "PROBE";
        journal.write(field(2), rid, field(3), hasObject ? field(4) : "", result);
    };
    auto ok  = [&](const std::string& data) {
        note("OK");
        return client->send("RES;" + rid + ";OK;" + data);
    };
    auto err = [&](const std::string& code) {
        note(code);
        return client->send("RES;" + rid + ";ERR;" + code);
    };

    if (f.size() < 4 || f[0] != "REQ" || rid == "0" || !validId(f[2]))
        return err("BAD_REQUEST");
    const std::string& who = f[2];
    const std::string& op = f[3];

    if (op == "HELLO") {
        if (f.size() != 4) return err("BAD_REQUEST");
        if (!client->id.empty()) return err("BAD_STATE");      // уже привітався
        if (!clients.add(who, client)) return err("DUPLICATE");
        client->id = who;
        log(who + " підключився");
        return ok("HELLO");
    }

    if (client->id.empty()) return err("BAD_STATE");           // спершу HELLO
    if (who != client->id) return err("BAD_REQUEST");          // чужий ID

    if (op == "QUIT") {
        if (f.size() != 4) return err("BAD_REQUEST");
        clients.remove(client->id);      // звільняємо ID ще до відповіді
        log(client->id + " вийшов через QUIT");
        client->id.clear();
        ok("BYE");
        return false;
    }

    if (op == "SUBMIT") {                // f[4] - id, f[5] - сторінки, f[6] - H/L
        if (f.size() != 7 || !validId(f[4]) || f[6].size() != 1) return err("BAD_REQUEST");
        std::string result = table.submit(f[4], client->id, parsePages(f[5]), f[6][0]);
        log(client->id + " SUBMIT " + f[4] + " -> " + result);
        return result == "OK" ? ok("QUEUED") : err(result);
    }

    if (op == "CANCEL") {                // f[4] - id завдання
        if (f.size() != 5 || !validId(f[4])) return err("BAD_REQUEST");
        std::string result = table.cancel(f[4], client->id);
        log(client->id + " CANCEL " + f[4] + " -> " + result);
        return result == "OK" ? ok("CANCELLED") : err(result);
    }

    if (op == "START") {
        if (f.size() != 4) return err("BAD_REQUEST");
        if (!helper.alive()) return err("HELPER_ERROR");
        table.start();
        log(client->id + " START");
        return ok("STARTED");
    }

    if (op == "LIST") {
        if (f.size() != 4) return err("BAD_REQUEST");
        return ok(formatList(table.list()));   // list() вже відпустила мютекс
    }

    if (op == "PROBE") {                 // f[4] - token, має повернутися таким самим
        if (f.size() != 5 || !validId(f[4], 64)) return err("BAD_REQUEST");
        return helper.probe(f[4]) ? ok(f[4]) : err("HELPER_ERROR");
    }

    return err("UNKNOWN_OP");
}

// Виконується в окремому потоці для кожного клієнта
static void serveClient(std::shared_ptr<Client> client) {
    std::string buffer, line;            // buffer - залишок між викликами
    bool active = true;
    while (active && read_line(client->fd, buffer, line, MAX_REQUEST)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();   // CRLF -> LF
        active = handleRequest(client, line);
    }
    // read_line повертає false і при розриві, і при задовгому рядку.
    // Повний буфер означає саме задовгий рядок
    if (active && buffer.size() >= MAX_REQUEST)
        client->send("RES;0;ERR;BAD_REQUEST");

    if (!client->id.empty()) {           // зник без QUIT
        clients.remove(client->id);
        log(client->id + " від'єднався без QUIT");
        journal.write(client->id, "DISCONNECT", "", "", "OK");
    }
}

// Повідомити власника завдання про подію і записати її в журнал
static void announce(const std::string& event, const Job& job) {
    std::string printer = "P" + std::to_string(job.printer);
    log(job.id + " " + event + " " + printer);
    journal.write(job.owner, event, printer, job.id, "OK");
    clients.sendTo(job.owner, event == "HELPER_ERROR"
                                  ? "EVT;HELPER_ERROR;" + job.id
                                  : "EVT;" + event + ";" + job.id + ";" + printer);
}

// Окремий потік: бере завдання з таблиці й віддає вільному принтеру
static void dispatch() {
    while (auto job = table.waitNext()) {          // чекає без мютекса
        log("призначено " + job->id + " на P" + std::to_string(job->printer));
        journal.write(job->owner, "ASSIGN", "P" + std::to_string(job->printer), job->id, "OK");
        helper.print(job->printer, job->id, job->pages);
        // Якщо запис не вдався, помічник упав: потік читання побачить EOF
    }
}

static void setupHelperEvents() {
    helper.onStarted = [](const std::string& id) {
        auto job = table.find(id);
        if (job && job->state == State::PRINTING) announce("PRINTING", *job);
    };
    helper.onDone = [](const std::string& id) {
        auto job = table.find(id);
        if (table.finish(id)) announce("DONE", *job);
    };
    helper.onDown = [] {
        log("ПОМІЧНИК НЕДОСТУПНИЙ: SUBMIT, START і PROBE повертатимуть HELPER_ERROR");
        journal.write("", "HELPER_DOWN", "", "", "HELPER_ERROR");
        for (const Job& job : table.failPrinting()) announce("HELPER_ERROR", job);
    };
}

static int openListener(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { perror("socket"); return -1; }

    int yes = 1;                         // щоб порт не був зайнятий після перезапуску
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);   // лише 127.0.0.1

    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("bind"); close(fd); return -1;
    }
    if (listen(fd, 16) < 0) {
        perror("listen"); close(fd); return -1;
    }
    return fd;
}

int main(int argc, char** argv) {
    int port = 50707;
    std::string simPath = "./printer_sim";
    for (int i = 1; i < argc; i += 2) {
        std::string key = argv[i];
        if (i + 1 < argc && key == "--port") port = std::atoi(argv[i + 1]);
        else if (i + 1 < argc && key == "--sim") simPath = argv[i + 1];
        else port = 0;
    }
    if (port < 1 || port > 65535) {
        std::cerr << "Використання: ./server [--port 50707] [--sim ./printer_sim]\n";
        return 1;
    }

    // Запис у закритий сокет має повернути помилку, а не вбити сервер
    std::signal(SIGPIPE, SIG_IGN);

    // Ctrl+C отримає лише окремий потік через sigwait, решта потоків його не бачить
    sigset_t stopSignals;
    sigemptyset(&stopSignals);
    sigaddset(&stopSignals, SIGINT);
    sigaddset(&stopSignals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stopSignals, nullptr);

    int listener = openListener(port);
    if (listener < 0) return 1;
    setupHelperEvents();
    if (!helper.start(simPath)) return 1;          // fork робимо до створення потоків
    log("PID " + std::to_string(getpid()) + ", помічник PID " + std::to_string(helper.pid()) +
        ", чекаю на 127.0.0.1:" + std::to_string(port));

    std::thread dispatcher(dispatch);

    static std::atomic<bool> stopping{false};
    std::thread([stopSignals, listener] {
        int sig = 0;
        sigwait(&stopSignals, &sig);
        stopping = true;
        shutdown(listener, SHUT_RDWR);             // розбудити accept
    }).detach();

    while (!stopping) {
        int fd = accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd < 0) {
            if (stopping) break;
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            break;
        }
        timeval limit{2, 0};                       // клієнт не читає 2 с - від'єднуємо
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit));
        // detach: потік живе сам, доки клієнт підключений
        std::thread(serveClient, std::make_shared<Client>(fd)).detach();
    }

    log("завершую роботу, чекаю, поки допишеться поточний друк");
    close(listener);
    table.stop();                                  // диспетчер більше нічого не видасть
    dispatcher.join();
    helper.stop();
    log("готово");
    // Потоки клієнтів ще стоять у read, тому виходимо одразу, без деструкторів
    _exit(stopping ? 0 : 1);
}
