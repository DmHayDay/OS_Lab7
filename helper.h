#pragma once
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <sys/types.h>
#include <thread>

// Зв'язок сервера з printer_sim: запуск процесу, два канали, потік читання
class Helper {
public:
    // Викликаються з потоку читання. Задати до start()
    std::function<void(const std::string& jobId)> onStarted, onDone;
    std::function<void()> onDown;                 // помічник несподівано зник

    bool start(const std::string& path);          // запустити й дочекатися READY
    void stop();                                  // END, дочекатися завершення

    bool print(int printer, const std::string& jobId, int pages);
    bool probe(const std::string& token);         // true, якщо повернувся той самий token
    bool alive();
    pid_t pid() const { return pid_; }

private:
    void readLoop();                              // єдиний читач каналу відповідей
    void handleLine(const std::string& line);
    bool sendCommand(const std::string& line);
    void reap();                                  // waitpid

    pid_t pid_ = -1;
    int commandFd_ = -1;                          // пишемо команди
    int replyFd_ = -1;                            // читаємо відповіді
    std::mutex writeMutex_;                       // захищає commandFd_
    std::thread reader_;

    std::mutex m_;                                // захищає все нижче
    std::condition_variable cv_;
    bool ready_ = false, down_ = false, stopping_ = false;
    int nextSeq_ = 1;
    std::map<int, std::string> acks_;             // seq -> token, що повернувся
    std::map<int, bool> waiting_;                 // які PROBE ще чекають
};
