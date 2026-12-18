# Builds the three programs in the root of the repository: server, worker, client.
# Needs only build-essential (gcc, make) on Ubuntu 22.04 or 24.04.

CC     = gcc
CFLAGS = -Wall -Wextra -O2 -g

all: server worker client

server: src/server.c src/common.h src/journal.h
	$(CC) $(CFLAGS) -pthread -o server src/server.c

worker: src/worker.c src/common.h
	$(CC) $(CFLAGS) -o worker src/worker.c

client: src/client.c src/common.h
	$(CC) $(CFLAGS) -o client src/client.c

clean:
	rm -f server worker client

.PHONY: all clean
