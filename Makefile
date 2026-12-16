CXXFLAGS = -std=c++17 -Wall -Wextra -O2 -g -pthread
COMMON   = common/line_io.cpp
HEADERS  = $(wildcard *.h common/*.h)
SERVER   = server.cpp job_table.cpp helper.cpp $(COMMON)

all: server test_sim usage

server: $(SERVER) $(HEADERS)
	g++ $(CXXFLAGS) $(SERVER) -o $@

test_sim: test_sim.cpp $(COMMON) $(HEADERS)
	g++ $(CXXFLAGS) test_sim.cpp $(COMMON) -o $@

usage: usage.cpp resource_usage.h
	g++ $(CXXFLAGS) usage.cpp -o $@

# Запуск із тимчасовим симулятором
run: server test_sim
	./server --port 50707 --sim ./test_sim

test: test_job_table
	./test_job_table

test_job_table: test_job_table.cpp job_table.cpp job_table.h
	g++ $(CXXFLAGS) -fsanitize=thread test_job_table.cpp job_table.cpp -o $@

clean:
	rm -f server test_sim usage test_job_table

.PHONY: all run test clean
