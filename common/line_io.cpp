#include "line_io.h"
#include <cerrno>
#include <unistd.h>

bool write_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = write(fd, data.data() + sent, data.size() - sent);
        if (n < 0 && errno == EINTR) continue;  // перервав сигнал, повторюємо
        if (n <= 0) return false;               // помилка
        sent += static_cast<std::size_t>(n);    // могло записатися не все
    }
    return true;
}

bool read_line(int fd, std::string& buffer, std::string& line, std::size_t max_len) {
    while (true) {
        std::size_t pos = buffer.find('\n');
        if (pos != std::string::npos) {          // є повний рядок
            if (pos + 1 > max_len) return false;
            line = buffer.substr(0, pos);
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();                 // прибираємо CR, якщо рядок закінчувався на CRLF
            }
            buffer.erase(0, pos + 1);            // залишок чекає наступного виклику
            return true;
        }
        if (buffer.size() >= max_len) return false;  // задовгий рядок

        char chunk[512];
        ssize_t n = read(fd, chunk, sizeof(chunk));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;                // 0 = EOF, <0 = помилка
        buffer.append(chunk, static_cast<std::size_t>(n));
    }
}
