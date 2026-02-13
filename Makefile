# FastIPC — top-level Makefile (delegates to benchmark/)

.PHONY: all clean benchmark run-pub run-sub

all: benchmark

benchmark:
	$(MAKE) -C benchmark

clean:
	$(MAKE) -C benchmark clean

run-pub:
	$(MAKE) -C benchmark run-pub

run-sub:
	$(MAKE) -C benchmark run-sub
