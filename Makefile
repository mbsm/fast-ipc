CXX = g++
CXXFLAGS = -std=c++17 -O3 -Wall -Wextra -pthread -march=native
LDFLAGS = -pthread -lrt

TARGET = benchmark
SRC = benchmark.cpp

all: $(TARGET)

$(TARGET): $(SRC) fast_ipc.hpp
	$(CXX) $(CXXFLAGS) $(SRC) -o $(TARGET) $(LDFLAGS)

clean:
	rm -f $(TARGET)
	rm -f /dev/shm/bench_topic
run-pub:
	./$(TARGET) pub bench_topic 10

run-sub:
	./$(TARGET) sub bench_topic 10

.PHONY: all clean run-pub run-sub