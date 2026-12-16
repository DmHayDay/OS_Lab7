#include "helper.h"
#include "common/line_io.h"
#include "protocol.h"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>

using namespace std::chrono_literals;

bool Helper::start(const std::string& path) {
    if (access(path.c_str(), X_OK) != 0) {
        perror(path.c_str());
        return false;
    }
    int command[2], reply[2];                     // [0] - читання, [1] - запис
    if (pipe2(command, O_CLOEXEC) < 0) { perror("pipe2"); return false; }
    if (pipe2(reply, O_CLOEXEC) < 0) {
        perror("pipe2");
        close(command[0]); close(command[1]);
        return false;
    }

    pid_ = fork();
    if (pid_ < 0) {
        perror("fork");
        close(command[0]); close(command[1]); close(reply[0]); close(reply[1]);
        return false;
    }
    if (pid_ == 0) {                              // ---- дочірній процес ----
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, nullptr);
        signal(SIGINT, SIG_IGN);                  // Ctrl+C обробляє сервер, він надішле END
        if (dup2(command[0], STDIN_FILENO) < 0 ||
            dup2(reply[1], STDOUT_FILENO) < 0) _exit(126);
        // решта кінців каналів закриється сама завдяки O_CLOEXEC
        execl(path.c_str(), path.c_str(), static_cast<char*>(nullptr));
        _exit(127);                               // сюди потрапляємо лише при помилці exec
    }
    // ---- сервер: лишаємо по одному кінцю, інакше не побачимо EOF ----
    close(command[0]);
    close(reply[1]);
    commandFd_ = command[1];
    replyFd_ = reply[0];
    reader_ = std::thread(&Helper::readLoop, this);

    bool ok;
    {
        std::unique_lock<std::mutex> lock(m_);
        cv_.wait_for(lock, 5s, [this] { return ready_ || down_; });
        ok = ready_ && !down_;
        if (!ok) stopping_ = true;                // це помилка запуску, а не падіння
    }
    if (!ok) {
        std::cerr << "Помічник не надіслав READY\n";
        kill(pid_, SIGKILL);
        reader_.join();
    }
    return ok;
}

void Helper::stop() {
    {
        std::lock_guard<std::mutex> lock(m_);
        stopping_ = true;
    }
    sendCommand("END");
    {
        std::lock_guard<std::mutex> lock(writeMutex_);
        if (commandFd_ >= 0) close(commandFd_);   // помічник побачить ще й EOF
        commandFd_ = -1;
    }
    if (reader_.joinable()) reader_.join();       // допише поточний друк і вийде
}

bool Helper::print(int printer, const std::string& jobId, int pages) {
    return sendCommand("PRINT;P" + std::to_string(printer) + ";" + jobId + ";" +
                       std::to_string(pages));
}

bool Helper::probe(const std::string& token) {
    int seq;
    {
        std::lock_guard<std::mutex> lock(m_);
        if (down_ || stopping_) return false;
        seq = nextSeq_++;
        waiting_[seq] = true;
    }
    bool sent = sendCommand("PROBE;" + std::to_string(seq) + ";" + token);

    std::unique_lock<std::mutex> lock(m_);
    // wait_for відпускає мютекс на час очікування
    if (sent) cv_.wait_for(lock, 5s, [&] { return down_ || acks_.count(seq) > 0; });
    auto it = acks_.find(seq);
    bool ok = it != acks_.end() && it->second == token;
    acks_.erase(seq);
    waiting_.erase(seq);                          // запізнілий ACK буде проігноровано
    return ok;
}

bool Helper::alive() {
    std::lock_guard<std::mutex> lock(m_);
    return ready_ && !down_ && !stopping_;
}

bool Helper::sendCommand(const std::string& line) {
    std::lock_guard<std::mutex> lock(writeMutex_);
    return commandFd_ >= 0 && write_all(commandFd_, line + '\n');
}

void Helper::readLoop() {
    std::string buffer, line;
    while (read_line(replyFd_, buffer, line, 4096)) handleLine(line);

    // Канал закрився: або ми самі зупиняємо помічника, або він упав
    bool unexpected;
    {
        std::lock_guard<std::mutex> lock(m_);
        down_ = true;
        unexpected = !stopping_;
    }
    cv_.notify_all();                             // розбудити всі PROBE, що чекають
    if (unexpected && onDown) onDown();
    close(replyFd_);
    reap();
}

void Helper::handleLine(const std::string& line) {
    auto f = split(line);
    if (f[0] == "READY") {
        std::lock_guard<std::mutex> lock(m_);
        ready_ = true;
        cv_.notify_all();
    } else if (f[0] == "STARTED" && f.size() == 3) {
        if (onStarted) onStarted(f[2]);
    } else if (f[0] == "DONE" && f.size() == 3) {
        if (onDone) onDone(f[2]);
    } else if (f[0] == "ACK" && f.size() == 3) {
        std::lock_guard<std::mutex> lock(m_);
        int seq = std::atoi(f[1].c_str());
        if (waiting_.count(seq)) {
            acks_[seq] = f[2];
            cv_.notify_all();
        }
    } else {
        std::cerr << "[server] незрозуміла відповідь помічника: " << line << "\n";
    }
}

void Helper::reap() {
    int status = 0;
    pid_t done = 0;
    bool stopping;
    {
        std::lock_guard<std::mutex> lock(m_);
        stopping = stopping_;
    }
    // Якщо канал закрито, а процес за секунду не вийшов, завершуємо його самі
    for (int i = 0; i < 20 && done == 0; ++i) {
        done = waitpid(pid_, &status, WNOHANG);
        if (done == 0) std::this_thread::sleep_for(50ms);
    }
    if (done == 0) {
        kill(pid_, SIGKILL);
        done = waitpid(pid_, &status, 0);
    }
    if (done == pid_ && WIFEXITED(status))
        std::cout << "[server] помічник завершився, код " << WEXITSTATUS(status) << std::endl;
    else if (done == pid_ && WIFSIGNALED(status))
        std::cout << "[server] помічник завершено сигналом " << WTERMSIG(status)
                  << (stopping ? "" : " (несподівано)") << std::endl;
}
