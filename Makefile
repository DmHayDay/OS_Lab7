CXXFLAGS = -std=c++17 -Wall -Wextra -g -pthread

all: server

server: server.cpp protocol.h common/line_io.cpp common/line_io.h
	g++ $(CXXFLAGS) server.cpp common/line_io.cpp -o $@

test: test_job_table
	./test_job_table

test_job_table: test_job_table.cpp job_table.cpp job_table.h
	g++ $(CXXFLAGS) -fsanitize=thread test_job_table.cpp job_table.cpp -o $@

clean:
	rm -f server test_job_table

.PHONY: all test clean
