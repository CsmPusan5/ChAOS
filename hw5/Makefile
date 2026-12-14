CC      = gcc
CFLAGS  = -std=c11 -Wall -Wextra -O2 -D_GNU_SOURCE -pthread
LDFLAGS = -pthread -lrt

SRC_DIR   = src
BUILD_DIR = build

TARGET  = $(BUILD_DIR)/sim
SRCS    = $(wildcard $(SRC_DIR)/*.c)
OBJS    = $(patsubst $(SRC_DIR)/%.c,$(BUILD_DIR)/%.o,$(SRCS))
DEPS    = $(SRC_DIR)/sim.h

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $(OBJS) $(LDFLAGS)

$(BUILD_DIR)/%.o: $(SRC_DIR)/%.c $(DEPS) | $(BUILD_DIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

run: all
	./$(TARGET)

gen: all
	./$(TARGET) -s edf -t 80

fail: all
	./$(TARGET) -f 0.05 -t 100

test: all
	./tests/smoke.sh

test-failures: all
	./tests/failures.sh

test-monitors: all
	./tests/monitors.sh

local: all
	./scripts/run_local.sh

clean:
	rm -rf $(BUILD_DIR) log.log log_server.log log_monitor.log log_node_*.log log_task_*.log

rebuild: clean all

.PHONY: all run gen fail test test-failures test-monitors local clean rebuild
