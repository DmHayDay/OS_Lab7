// ./usage PID - показати CPU і RAM процесу
#include "resource_usage.h"
#include <cstdlib>
#include <iostream>

int main(int argc, char** argv) {
    Usage u;
    if (argc != 2 || !readUsage(std::atoi(argv[1]), u)) {
        std::cerr << "Використання: ./usage PID\n";
        return 1;
    }
    std::cout << "CPU " << u.cpuMs << " мс, RAM " << u.rssKb << " КБ\n";
}
