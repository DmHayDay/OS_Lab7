#include "common/line_io.h"
#include "protocol.h"

#include <arpa/inet.h>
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
        return write_all(fd, line + '\n');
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
private:
    std::mutex m_;
    std::map<std::string, std::shared_ptr<Client>> byId_;
};

static Clients clients;
static std::mutex logMutex;

static void log(const std::string& text) {
    std::lock_guard<std::mutex> lock(logMutex);
    std::cout << "[server] " << text << std::endl;
}

static bool validId(const std::string& s) {
    return !s.empty() && s.size() <= 16 &&
           s.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                               "abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos;
}

static bool validRequestId(const std::string& s) {
    return !s.empty() && s.size() <= 9 && s[0] != '0' &&
           s.find_first_not_of("0123456789") == std::string::npos;
}

// Обробити один запит. false - сеанс завершено
static bool handleRequest(const std::shared_ptr<Client>& client, const std::string& line) {
    auto f = split(line);         // REQ ; request_id ; client_id ; OP ; аргументи
    std::string rid = (f.size() > 1 && validRequestId(f[1])) ? f[1] : "0";
    auto ok  = [&](const std::string& data) { return client->send("RES;" + rid + ";OK;" + data); };
    auto err = [&](const std::string& code) { return client->send("RES;" + rid + ";ERR;" + code); };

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

    // Тут будуть SUBMIT, CANCEL, START, LIST і PROBE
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
    }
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
    if (argc == 3 && std::string(argv[1]) == "--port") port = std::atoi(argv[2]);
    else if (argc != 1) port = 0;
    if (port < 1 || port > 65535) {
        std::cerr << "Використання: ./server --port 50707\n";
        return 1;
    }

    // Запис у закритий сокет має повернути помилку, а не вбити сервер
    std::signal(SIGPIPE, SIG_IGN);

    int listener = openListener(port);
    if (listener < 0) return 1;
    log("PID " + std::to_string(getpid()) + ", чекаю на 127.0.0.1:" + std::to_string(port));

    while (true) {
        int fd = accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            break;
        }
        // detach: потік живе сам, доки клієнт підключений
        std::thread(serveClient, std::make_shared<Client>(fd)).detach();
    }
    close(listener);
    return 1;
}
