// client/client.cpp: клієнт PrintQueue, лабораторна №7, варіант 3.
//
// Збірка:
//   g++ -std=c++17 -Wall -Wextra -pthread -Icommon \
//       client/client.cpp common/line_io.cpp -o client_app
//
// Використовує common/line_io.h:
//   bool write_all(int fd, const std::string& data);
//   bool read_line(int fd, std::string& buffer, std::string& line, std::size_t max_len);
//   // line без LF; buffer: залишок між викликами (належить лише потоку читання)

#include "line_io.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

constexpr size_t kMaxReqLen = 512;    // разом із LF
constexpr size_t kMaxResLen = 4096;   // разом із LF
constexpr auto kReplyTimeout = std::chrono::seconds(10);
constexpr int kMaxClients = 10;

using Clock = std::chrono::steady_clock;

// ---------- Вивід у консоль (спільний м'ютекс для потоків) ----------

std::mutex g_console_mtx;

void out(const std::string& s, bool err = false) {
    std::lock_guard<std::mutex> lk(g_console_mtx);
    std::ostream& os = err ? std::cerr : std::cout;
    os << s;
    os.flush();
}

// ---------- Допоміжні функції розбору ----------

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> parts;
    std::string cur;
    for (char c : s) {
        if (c == sep) {
            parts.push_back(cur);
            cur.clear();
        } else {
            cur += c;
        }
    }
    parts.push_back(cur);
    return parts;  // порожні поля зберігаються
}

std::string join(const std::vector<std::string>& v, size_t from, const std::string& sep) {
    std::string r;
    for (size_t i = from; i < v.size(); ++i) {
        if (i > from) r += sep;
        r += v[i];
    }
    return r;
}

std::string upper(std::string s) {
    for (char& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return s;
}

// Ціле число з усім рядком; без пробілів, знаків "+" і сміття після числа.
bool parse_int(const std::string& s, long long& value) {
    if (s.empty()) return false;
    if (!(s[0] == '-' || (s[0] >= '0' && s[0] <= '9'))) return false;
    try {
        size_t pos = 0;
        value = std::stoll(s, &pos);
        return pos == s.size();
    } catch (const std::invalid_argument&) {
        return false;
    } catch (const std::out_of_range&) {
        return false;
    }
}

// Лише A-Z a-z 0-9 _, довжина 1..max_len.
bool valid_name(const std::string& s, size_t max_len) {
    if (s.empty() || s.size() > max_len) return false;
    for (char c : s) {
        const bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                        (c >= '0' && c <= '9') || c == '_';
        if (!ok) return false;
    }
    return true;
}

// A, B, C, L1…L10 (без ведучих нулів).
bool valid_client_id(const std::string& s) {
    if (s == "A" || s == "B" || s == "C") return true;
    if (s.size() < 2 || s.size() > 3 || s[0] != 'L' || s[1] == '0') return false;
    long long n = 0;
    return parse_int(s.substr(1), n) && n >= 1 && n <= kMaxClients;
}

// Екранування для CSV: поля з комою, лапками або переносами беремо в лапки.
std::string csv(const std::string& s) {
    if (s.find_first_of(",\"\r\n") == std::string::npos) return s;
    std::string r = "\"";
    for (char c : s) {
        if (c == '\r' || c == '\n') r += ' ';
        else if (c == '"') r += "\"\"";
        else r += c;
    }
    r += '"';
    return r;
}

// ---------- Журнал ----------

class Journal {
public:
    explicit Journal(const std::string& path) : out_(path, std::ios::trunc) {
        if (out_.is_open()) {
            out_ << "time,pid,role,client_id,request_or_event,operation,object_id,result\n";
            out_.flush();
        }
    }

    bool ok() const { return out_.is_open(); }

    void log(const std::string& client_id, const std::string& kind, const std::string& op,
             const std::string& object_id, const std::string& result) {
        if (!out_.is_open()) return;
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch()).count();
        std::lock_guard<std::mutex> lk(mtx_);  // пишуть і main, і потік читання
        out_ << ms << ',' << getpid() << ",client," << csv(client_id) << ',' << csv(kind)
             << ',' << csv(op) << ',' << csv(object_id) << ',' << csv(result) << '\n';
        out_.flush();
    }

private:
    std::mutex mtx_;
    std::ofstream out_;
};

// ---------- Статус запиту ----------

enum class Status { Ok, Timeout, Lost, TooLong };

const char* status_name(Status s) {
    switch (s) {
        case Status::Ok:      return "OK";
        case Status::Timeout: return "TIMEOUT: результат невідомий, запит не повторюється";
        case Status::Lost:    return "LOST: з'єднання втрачено, результат невідомий";
        case Status::TooLong: return "TOO_LONG: запит довший за 512 байтів, не надіслано";
    }
    return "?";
}

// ---------- Connection ----------
// Сокет читає лише reader_ (потік читання). Пише лише потік, що викликає request().
// Спільний стан між ними захищено mtx_. mtx_ не утримується під час send/recv.

class Connection {
public:
    Connection(std::string id, Journal* journal) : id_(std::move(id)), journal_(journal) {}
    ~Connection() { finish(); }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    bool open(int port, std::string& err) {
        sock_ = socket(AF_INET, SOCK_STREAM, 0);
        if (sock_ < 0) {
            err = std::string("socket: ") + std::strerror(errno);
            return false;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
            err = "inet_pton";
            close(sock_);
            sock_ = -1;
            return false;
        }
        if (connect(sock_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            err = std::string("connect: ") + std::strerror(errno);
            close(sock_);
            sock_ = -1;
            return false;
        }
        return true;
    }

    void start() { reader_ = std::thread(&Connection::reader_loop, this); }

    // Звичайний запит: REQ;n;id;op[;args]\n
    Status request(const std::string& op, const std::string& args, std::string& res) {
        const long long n = next_req_++;
        std::string line = "REQ;" + std::to_string(n) + ";" + id_ + ";" + op;
        if (!args.empty()) line += ";" + args;
        line += "\n";
        if (op == "QUIT") {
            // Запам'ятовуємо, що завершення ініціювали ми: подальший EOF не є втратою зв'язку.
            std::lock_guard<std::mutex> lk(mtx_);
            quit_requested_ = true;
        }
        const Status st = exchange(line, n, res);
        jlog("REQ;" + std::to_string(n), op, args, st == Status::Ok ? res : status_name(st));
        return st;
    }

    // Службова команда RAW (для T4): рядок надсилається як є, відповідь очікується будь-яка.
    Status send_raw(const std::string& text, std::string& res) {
        const Status st = exchange(text + "\n", -1, res);
        jlog("RAW", "RAW", text, st == Status::Ok ? res : status_name(st));
        return st;
    }

    bool closed() {
        std::lock_guard<std::mutex> lk(mtx_);
        return closed_;
    }

    // Безпечне завершення: shutdown -> join -> close. Можна викликати повторно.
    void finish() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            stopping_ = true;
        }
        if (sock_ >= 0) shutdown(sock_, SHUT_RDWR);  // розблокує read_line у reader_
        if (reader_.joinable()) reader_.join();
        if (sock_ >= 0) {
            close(sock_);
            sock_ = -1;
        }
    }

private:
    // Повідомляє про втрату зв'язку не більше одного разу і лише якщо це не штатне завершення.
    void announce_lost() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (lost_announced_ || stopping_ || quit_requested_) return;
            lost_announced_ = true;
        }
        out("[" + id_ + "] Connection lost\n", true);
        jlog("LOST", "", "", "з'єднання втрачено");
    }

    // expect_id: request_id, на який чекаємо; -1 = будь-який RES.
    Status exchange(const std::string& line, long long expect_id, std::string& res) {
        res.clear();
        if (line.size() > kMaxReqLen) return Status::TooLong;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (closed_) return Status::Lost;
            // Виставляємо очікування ДО відправки, інакше швидка відповідь загубиться.
            reply_.clear();
            has_reply_ = false;
            expect_id_ = expect_id;
            waiting_ = true;
        }
        if (!write_all(sock_, line)) {
            {
                std::lock_guard<std::mutex> lk(mtx_);
                waiting_ = false;
                closed_ = true;
            }
            cv_.notify_all();
            announce_lost();
            return Status::Lost;
        }
        std::unique_lock<std::mutex> lk(mtx_);
        cv_.wait_for(lk, kReplyTimeout, [this] { return has_reply_ || closed_; });
        waiting_ = false;
        expect_id_ = 0;
        if (has_reply_) {
            res = reply_;
            return Status::Ok;
        }
        return closed_ ? Status::Lost : Status::Timeout;
    }

    void reader_loop() {
        std::string buffer, line;
        while (read_line(sock_, buffer, line, kMaxResLen)) {
            handle_line(line);
        }
        {
            std::lock_guard<std::mutex> lk(mtx_);
            closed_ = true;
        }
        cv_.notify_all();
        announce_lost();
    }

    void handle_line(const std::string& line) {
        const auto f = split(line, ';');

        if (f[0] == "EVT" && f.size() >= 2) {
            out("[EVT] " + join(f, 1, " ") + "\n");
            jlog("EVT;" + f[1], "", join(f, 2, ";"), line);
            return;
        }

        if (f[0] == "RES" && f.size() >= 3) {
            long long id = 0;
            if (parse_int(f[1], id)) {
                bool matched = false;
                {
                    std::lock_guard<std::mutex> lk(mtx_);
                    if (waiting_ && !has_reply_ && (expect_id_ == -1 || id == expect_id_)) {
                        reply_ = line;
                        has_reply_ = true;
                        matched = true;
                    }
                }
                if (matched) {
                    cv_.notify_all();
                    return;
                }
                // Запізнілий RES (після тайм-ауту) або RES;0 без відповідного запиту: відкидаємо.
                if (id == 0) out("[server] " + line + "\n", true);
                jlog("UNMATCHED", "", "", line);
                return;
            }
        }

        jlog("BAD_FRAME", "", "", line);  // не падаємо на сміття від сервера
    }

    void jlog(const std::string& kind, const std::string& op, const std::string& obj,
              const std::string& result) {
        if (journal_) journal_->log(id_, kind, op, obj, result);
    }

    std::string id_;
    Journal* journal_;             // може бути nullptr (режим T7)
    int sock_ = -1;
    long long next_req_ = 1;       // лише потік, що викликає request()
    std::thread reader_;

    std::mutex mtx_;
    std::condition_variable cv_;
    bool waiting_ = false;
    long long expect_id_ = 0;      // -1 = будь-який RES
    bool has_reply_ = false;
    std::string reply_;
    bool closed_ = false;
    bool stopping_ = false;        // викликано finish()
    bool quit_requested_ = false;  // клієнт сам надіслав QUIT
    bool lost_announced_ = false;  // "Connection lost" уже виведено
};

// ---------- Команди зі stdin ----------

struct Command {
    std::string op;        // SUBMIT, CANCEL, START, LIST, PROBE, QUIT
    std::string args;      // поля через ';' (уже валідовані)
    bool raw = false;
    std::string raw_text;
    bool help = false;
};

// false + пустий err: порожній рядок, мовчки ігноруємо.
bool parse_command(const std::string& input, Command& cmd, std::string& err) {
    std::istringstream iss(input);
    std::string word;
    if (!(iss >> word)) return false;
    const std::string name = upper(word);

    if (name == "RAW") {
        std::string text = input.substr(input.find(word) + word.size());
        text.erase(0, text.find_first_not_of(' '));
        if (text.empty()) {
            err = "Очікується: RAW <текст>";
            return false;
        }
        if (text.find('\r') != std::string::npos) {
            err = "RAW: рядок не може містити CR";
            return false;
        }
        cmd.raw = true;
        cmd.raw_text = text;
        return true;
    }

    std::vector<std::string> args;
    for (std::string a; iss >> a;) args.push_back(a);

    if (name == "HELP") {
        cmd.help = true;
        return true;
    }
    if (name == "START" || name == "LIST" || name == "QUIT") {
        if (!args.empty()) {
            err = name + " не приймає аргументів";
            return false;
        }
        cmd.op = name;
        return true;
    }
    if (name == "CANCEL") {
        if (args.size() != 1 || !valid_name(args[0], 16)) {
            err = "Очікується: CANCEL <id> (A-Z a-z 0-9 _, до 16 символів)";
            return false;
        }
        cmd.op = name;
        cmd.args = args[0];
        return true;
    }
    if (name == "PROBE") {
        if (args.size() != 1 || !valid_name(args[0], 64)) {
            err = "Очікується: PROBE <token> (A-Z a-z 0-9 _, до 64 символів)";
            return false;
        }
        cmd.op = name;
        cmd.args = args[0];
        return true;
    }
    if (name == "SUBMIT") {
        long long pages = 0;
        const std::string prio = args.size() == 3 ? upper(args[2]) : std::string();
        if (args.size() != 3 || !valid_name(args[0], 16) || !parse_int(args[1], pages) ||
            pages < 1 || pages > 100 || (prio != "H" && prio != "L")) {
            err = "Очікується: SUBMIT <id> <pages 1..100> <H|L>";
            return false;
        }
        cmd.op = name;
        cmd.args = args[0] + ";" + std::to_string(pages) + ";" + prio;
        return true;
    }

    err = "Невідома команда: " + word + ". Введіть HELP";
    return false;
}

void print_help() {
    out(
        "Команди:\n"
        "  SUBMIT <id> <pages 1..100> <H|L>\n"
        "  CANCEL <id>\n"
        "  START\n"
        "  LIST\n"
        "  PROBE <token>\n"
        "  RAW <текст>     службова: надіслати рядок як є (тест T4)\n"
        "  QUIT            (EOF на вводі теж означає QUIT)\n"
        "  HELP\n");
}

// Заголовки англійською: setw рахує байти, а кирилиця в UTF-8 займає по 2 байти на літеру.
void print_list(const std::string& data) {
    if (data.empty()) {
        out("Список порожній\n");
        return;
    }
    std::ostringstream os;
    os << std::left << std::setw(8) << "ID" << std::setw(10) << "Owner"
       << std::setw(8) << "Pages" << std::setw(6) << "Prio"
       << std::setw(12) << "State" << "Printer\n";
    for (const auto& item : split(data, ',')) {
        const auto p = split(item, ':');
        if (p.size() != 6) {
            os << "?? " << item << "\n";
            continue;
        }
        os << std::setw(8) << p[0] << std::setw(10) << p[1] << std::setw(8) << p[2]
           << std::setw(6) << p[3] << std::setw(12) << p[4] << p[5] << "\n";
    }
    out(os.str());
}

// Друк відповіді. true, якщо RES;...;OK.
bool show(const std::string& res, const std::string& op) {
    const auto f = split(res, ';');
    if (f.size() < 3 || f[0] != "RES") {
        out("Некоректна відповідь: " + res + "\n", true);
        return false;
    }
    if (f[2] == "OK") {
        if (op == "LIST") {
            print_list(f.size() > 3 ? f[3] : std::string());
        } else {
            out("[" + op + "] OK" + (f.size() > 3 ? ": " + join(f, 3, ";") : std::string()) + "\n");
        }
        return true;
    }
    if (f[2] == "ERR") {
        out("[" + op + "] ERR " + (f.size() > 3 ? f[3] : std::string("(без коду)")) + "\n", true);
        return false;
    }
    out("Некоректний статус: " + res + "\n", true);
    return false;
}

void report(Status st, const std::string& op) {
    switch (st) {
        case Status::Ok:
            break;
        case Status::Timeout:
            out("[" + op + "] Тайм-аут 10 с: результат невідомий, запит не повторюється\n", true);
            break;
        case Status::Lost:
            if (op == "QUIT") out("[QUIT] З'єднання закрито до отримання відповіді\n", true);
            break;  // інакше "Connection lost" уже виведено в announce_lost()
        case Status::TooLong:
            out("[" + op + "] Запит довший за 512 байтів, не надіслано\n", true);
            break;
    }
}

// ---------- Аргументи ----------

struct Options {
    int port = 0;
    std::string id;
    int bench = 0;     // >0: режим T7, кількість PROBE на клієнта
    int clients = 0;   // у режимі T7: N = 1..10
};

std::string usage(const std::string& prog) {
    return "Usage:\n"
           "  " + prog + " --port 50707 --id A\n"
           "  " + prog + " --port 50707 --bench 50 --clients N   (N = 1..10)\n";
}

bool parse_args(int argc, char* argv[], Options& opt, std::string& err) {
    bool have_port = false;
    bool have_id = false;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (i + 1 >= argc) {
            err = "Пропущено значення для " + a;
            return false;
        }
        const std::string v = argv[++i];
        long long num = 0;
        if (a == "--port") {
            if (!parse_int(v, num) || num < 1 || num > 65535) {
                err = "--port: допустимо 1..65535";
                return false;
            }
            opt.port = static_cast<int>(num);
            have_port = true;
        } else if (a == "--id") {
            if (!valid_client_id(v)) {
                err = "--id: допустимо A, B, C, L1…L10";
                return false;
            }
            opt.id = v;
            have_id = true;
        } else if (a == "--bench") {
            if (!parse_int(v, num) || num < 1 || num > 1000) {
                err = "--bench: допустимо 1..1000";
                return false;
            }
            opt.bench = static_cast<int>(num);
        } else if (a == "--clients") {
            if (!parse_int(v, num) || num < 1 || num > kMaxClients) {
                err = "--clients: допустимо 1..10";
                return false;
            }
            opt.clients = static_cast<int>(num);
        } else {
            err = "Невідомий параметр: " + a;
            return false;
        }
    }
    if (!have_port) {
        err = "Потрібен --port";
        return false;
    }
    if (opt.bench > 0) {
        if (opt.clients == 0) {
            err = "У режимі --bench потрібен --clients N";
            return false;
        }
        return true;
    }
    if (opt.clients > 0) {
        err = "--clients працює лише разом із --bench";
        return false;
    }
    if (!have_id) {
        err = "Потрібен --id";
        return false;
    }
    return true;
}

// ---------- Інтерактивний режим ----------

int run_interactive(const Options& opt) {
    auto journal = std::make_unique<Journal>("journal_client_" + opt.id + ".csv");
    if (!journal->ok()) out("Попередження: журнал недоступний, працюю без нього\n", true);

    Connection conn(opt.id, journal.get());
    std::string err;
    if (!conn.open(opt.port, err)) {
        out("Не вдалося підключитися: " + err + "\n", true);
        return 1;
    }
    out("Клієнт " + opt.id + " підключено, PID " + std::to_string(getpid()) + "\n");
    conn.start();

    std::string res;
    Status st = conn.request("HELLO", "", res);
    if (st != Status::Ok) {
        report(st, "HELLO");
        conn.finish();
        return 1;
    }
    if (!show(res, "HELLO")) {
        conn.finish();
        return 1;
    }
    out("Введіть HELP для списку команд.\n");

    int exit_code = 0;
    while (true) {
        if (conn.closed()) {
            exit_code = 1;
            break;
        }
        out("> ");
        std::string line;
        const bool eof = !std::getline(std::cin, line);
        if (eof) line = "QUIT";  // EOF на stdin = QUIT

        Command cmd;
        std::string perr;
        if (!parse_command(line, cmd, perr)) {
            if (!perr.empty()) out(perr + "\n", true);
            continue;
        }
        if (cmd.help) {
            print_help();
            continue;
        }

        const std::string name = cmd.raw ? "RAW" : cmd.op;
        res.clear();
        st = cmd.raw ? conn.send_raw(cmd.raw_text, res) : conn.request(cmd.op, cmd.args, res);

        bool ok = false;
        if (st == Status::Ok) ok = show(res, name);
        else report(st, name);

        if (st == Status::Lost) {
            exit_code = 1;
            break;
        }
        if (!cmd.raw && cmd.op == "QUIT") {
            if (!ok) exit_code = 1;
            break;
        }
    }

    conn.finish();  // shutdown -> join -> close
    return exit_code;
}

// ---------- Режим навантаження T7 ----------

// Одноразовий бар'єр на N+1 учасників (N клієнтів + main).
class Barrier {
public:
    explicit Barrier(int parties) : waiting_(parties) {}

    void arrive_and_wait() {
        std::unique_lock<std::mutex> lk(mtx_);
        if (--waiting_ == 0) {
            cv_.notify_all();
        } else {
            cv_.wait(lk, [this] { return waiting_ == 0; });
        }
    }

private:
    std::mutex mtx_;
    std::condition_variable cv_;
    int waiting_;
};

struct WorkerStats {
    int S = 0;
    int E = 0;
    std::vector<double> rtt_ms;
    Clock::time_point end{};
};

bool res_ok(const std::string& res) {
    const auto f = split(res, ';');
    return f.size() >= 3 && f[0] == "RES" && f[2] == "OK";
}

void bench_worker(std::string id, int port, int probes, Barrier& barrier, WorkerStats& stats) {
    Connection conn(id, nullptr);  // без журналу: запис спотворює час
    std::string err, res;
    bool ready = conn.open(port, err);
    if (ready) {
        conn.start();
        ready = conn.request("HELLO", "", res) == Status::Ok && res_ok(res);
    }
    if (!ready) out("[" + id + "] не підключено або HELLO відхилено\n", true);

    barrier.arrive_and_wait();  // HELLO не входить у вимірювання

    if (ready) {
        for (int i = 1; i <= probes; ++i) {
            const std::string token = "p" + id + "_" + std::to_string(i);
            const auto t1 = Clock::now();
            const Status st = conn.request("PROBE", token, res);
            const auto t2 = Clock::now();
            if (st == Status::Ok && res_ok(res)) {
                ++stats.S;
                stats.rtt_ms.push_back(std::chrono::duration<double, std::milli>(t2 - t1).count());
            } else {
                ++stats.E;
            }
        }
    } else {
        stats.E = probes;
    }
    stats.end = Clock::now();
    if (ready) conn.request("QUIT", "", res);  // після stats.end, тож у вимірювання не входить
    conn.finish();
}

int run_bench(const Options& opt) {
    const int n = opt.clients;
    out("Режим T7: PID " + std::to_string(getpid()) + ", клієнтів " + std::to_string(n) +
        ", PROBE на клієнта " + std::to_string(opt.bench) + "\n");

    Barrier barrier(n + 1);
    std::vector<WorkerStats> stats(n);
    std::vector<std::thread> threads;
    threads.reserve(n);
    for (int i = 0; i < n; ++i) {
        threads.emplace_back(bench_worker, "L" + std::to_string(i + 1), opt.port, opt.bench,
                             std::ref(barrier), std::ref(stats[i]));
    }

    barrier.arrive_and_wait();  // усі підключені
    const auto t0 = Clock::now();
    for (auto& t : threads) t.join();

    int S = 0;
    int E = 0;
    double sum_ms = 0.0;
    size_t cnt = 0;
    auto last = t0;
    for (const auto& s : stats) {
        S += s.S;
        E += s.E;
        for (double v : s.rtt_ms) sum_ms += v;
        cnt += s.rtt_ms.size();
        if (s.end > last) last = s.end;
    }

    const double T = std::chrono::duration<double>(last - t0).count();
    const double mean = cnt ? sum_ms / static_cast<double>(cnt) : 0.0;
    const double rate = T > 0.0 ? S / T : 0.0;
    const long long expected = static_cast<long long>(n) * opt.bench;

    std::ostringstream os;
    os << std::fixed << std::setprecision(3)
       << "N=" << n << "  S/E=" << S << "/" << E << "  S+E=" << (S + E)
       << " (очікується " << expected << ")\n"
       << "T=" << T << " с  RTT сер.=" << mean << " мс  S/T=" << rate << " зап./с\n"
       << "CPU і RAM сервера вимірює Студент 1 (за PID сервера) до і після серії.\n";
    out(os.str());
    return 0;
}

}  // namespace

int main(int argc, char* argv[]) {
    Options opt;
    std::string err;
    if (!parse_args(argc, argv, opt, err)) {
        out("Помилка: " + err + "\n" + usage(argv[0]), true);
        return 1;
    }
    std::signal(SIGPIPE, SIG_IGN);  // запис у закритий сокет дає EPIPE, а не вбиває процес

    return opt.bench > 0 ? run_bench(opt) : run_interactive(opt);
}
