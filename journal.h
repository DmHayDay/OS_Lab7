#pragma once
// Журнал сервера у форматі з README, розділ 6
#include <chrono>
#include <fstream>
#include <mutex>
#include <string>
#include <unistd.h>

class Journal {
public:
    explicit Journal(const std::string& path) : file_(path, std::ios::trunc) {
        file_ << "time,pid,role,client_id,request_or_event,operation,object_id,result\n";
    }
    void write(const std::string& client, const std::string& requestOrEvent,
               const std::string& operation, const std::string& object,
               const std::string& result) {
        using namespace std::chrono;
        auto ms = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        std::lock_guard<std::mutex> lock(m_);
        file_ << ms << ',' << getpid() << ",server," << clean(client) << ','
              << clean(requestOrEvent) << ',' << clean(operation) << ','
              << clean(object) << ',' << clean(result) << '\n';
        file_.flush();                            // щоб запис не загубився при збої
    }
private:
    // Клієнт може надіслати що завгодно, а кома чи лапки зламали б CSV
    static std::string clean(std::string s) {
        if (s.size() > 64) s.resize(64);
        for (char& c : s)
            if (c == ',' || c == '"' || static_cast<unsigned char>(c) < 32) c = '_';
        return s.empty() ? "-" : s;
    }
    std::mutex m_;
    std::ofstream file_;
};
