CC = gcc
CFLAGS = -Wall -Wextra -g

all: Server Client

Server: Server.c
	$(CC) $(CFLAGS) -o Server Server.c

Client: Client.c
	$(CC) $(CFLAGS) -o Client Client.c

clean:
	rm -f Server Client

.PHONY: all clean
