#pragma once
#include <cstddef>
#include <string>

// Надсилає весь рядок. false, якщо помилка.
bool write_all(int fd, const std::string& data);

// Читає один рядок без '\n'. buffer зберігає залишок між викликами.
// false, якщо кінець потоку, помилка або рядок задовгий.
bool read_line(int fd, std::string& buffer, std::string& line, std::size_t max_len);
