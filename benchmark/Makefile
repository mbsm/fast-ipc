CXX      = g++
CXXFLAGS = -std=c++17 -O3 -Wall -Wextra -pthread -march=native
LDFLAGS  = -pthread -lrt

UMSG_INC = -I$(HOME)/projects/umsg/src

TARGET = benchmark
SRC    = benchmark.cpp

all: $(TARGET)

$(TARGET): $(SRC) BenchmarkMessage.hpp ../fast_ipc.hpp ../fast_ipc_shm_transport.hpp ../fast_ipc_shm_futex_transport.hpp
	$(CXX) $(CXXFLAGS) $(UMSG_INC) $(SRC) -o $(TARGET) $(LDFLAGS)

clean:
	rm -f $(TARGET)
	rm -f /dev/shm/fast_ipc.*
	rm -f /dev/shm/fast_ipc_futex.*
	rm -f /tmp/fast_ipc.*.lock
	rm -f /tmp/fast_ipc_futex.*.lock

run-pub:
	./$(TARGET) pub bench 10

run-sub:
	./$(TARGET) sub bench 10

.PHONY: all clean run-pub run-sub
