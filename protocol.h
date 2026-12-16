#pragma once
// Формат повідомлень. Читання і запис рядків - у common/line_io.h
#include <string>
#include <vector>

constexpr std::size_t MAX_REQUEST = 512;   // включно з LF

// "REQ;1;A;HELLO" -> {"REQ", "1", "A", "HELLO"}
inline std::vector<std::string> split(const std::string& line, char sep = ';') {
    std::vector<std::string> fields;
    std::size_t begin = 0;
    while (true) {
        std::size_t end = line.find(sep, begin);
        fields.push_back(line.substr(begin, end - begin));
        if (end == std::string::npos) return fields;
        begin = end + 1;
    }
}
