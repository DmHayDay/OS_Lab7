CXXFLAGS = -std=c++17 -Wall -Wextra -g -pthread

test: test_job_table
	./test_job_table

test_job_table: test_job_table.cpp job_table.cpp job_table.h
	g++ $(CXXFLAGS) -fsanitize=thread test_job_table.cpp job_table.cpp -o $@

clean:
	rm -f test_job_table

.PHONY: test clean
