/**********************************************
*  Filename: bankclient.c
*  Description: Lab 15 - TCP bank client.
*               Asks for an account number and 4-digit PIN, then sends
*               deposit / withdraw / balance commands to the bank
*               server and prints each reply.  Commands can also be
*               piped in from a file, which is how stress_test.sh runs
*               many clients at the same time.
*  Author: Logan Amar
*  Course: CPE-2600 Section 111
*  Assignment: Lab 15 Final Project - Producer/Consumer Bank
*  Date: 12/8/2026
*  Note: make
*        ./bankserver             (terminal 1)
*        ./bankclient [server_ip] (terminal 2, default 127.0.0.1)
***********************************************/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// define some constants
#define SERVER_IP "127.0.0.1"
#define SERVER_PORT 1234
#define BUFLEN 256              // every message is exactly BUFLEN bytes

static int client_init(const char *server_ip);
static int talk(int sock, const char *request, char *reply);
static int read_line(const char *prompt, char *line, int size);

int main(int argc, char *argv[]){
  const char *server_ip = (argc > 1) ? argv[1] : SERVER_IP;
  int sock = client_init(server_ip);
  if (sock < 0){
    return 1;
  }

  char line[BUFLEN - 32];   // leaves room for "LOGIN <account>" in the request
  char request[BUFLEN];
  char reply[BUFLEN];

  // log in: account number, then PIN until the server says OK or BYE
  int account = 0;
  while (account <= 0){
    if (!read_line("Enter account number: ", line, sizeof(line))){
      close(sock);
      return 1;
    }

    account = atoi(line);

    if (account <= 0){
      printf("Invalid account number. Enter a positive whole number.\n");
    }
  }

  while (1){
    if (!read_line("Enter 4-digit PIN: ", line, sizeof(line))){
      close(sock);
      return 1;
    }

    snprintf(request, sizeof(request), "LOGIN %d %s", account, line);

    if (talk(sock, request, reply) < 0){
      close(sock);
      return 1;
    }

    printf("%s\n", strchr(reply, ' ') + 1); // print the text after OK/NO/BYE
    if (strncmp(reply, "OK", 2) == 0){
      break;
    }

    if (strncmp(reply, "BYE", 3) == 0){
      close(sock);
      return 1;
    }

  }

  // banking commands until exit
  printf("Commands: deposit <amount>, withdraw <amount>, balance, exit\n");

  while (1){
    if (!read_line("Enter command: ", line, sizeof(line))){
      strcpy(line, "exit"); // Ctrl-D or end of piped input logs out
    }

    if (line[0] == '\0'){
      continue;
    }

    if (talk(sock, line, reply) < 0){
      break;
    }

    printf("%s\n", strchr(reply, ' ') + 1);
    if (strncmp(reply, "BYE", 3) == 0){
      break;
    }
  }

  close(sock);
  return 0;
}

/* Connect to the server.  Returns the socket or -1. */
static int client_init(const char *server_ip){
  int sock = socket(AF_INET, SOCK_STREAM, 0);

  if (sock < 0){
    perror("client socket error");
    return -1;
  }

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(SERVER_PORT);

  if (inet_pton(AF_INET, server_ip, &addr.sin_addr) != 1){
    fprintf(stderr, "Invalid server IP address: %s\n", server_ip);
    close(sock);
    return -1;
  }

  if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0){
    perror("could not connect to the bank server");
    close(sock);
    return -1;
  }

  return sock;
}

/* Send a request and receive the reply (both exactly BUFLEN bytes,
 * looping because TCP may deliver them in pieces).
 * Returns 0 on success, -1 if the connection is lost. */
static int talk(int sock, const char *request, char *reply){
  char buf[BUFLEN];
  memset(buf, 0, sizeof(buf));
  strncpy(buf, request, BUFLEN - 1);

  size_t done = 0;
  while (done < BUFLEN){
    ssize_t n = write(sock, buf + done, BUFLEN - done);

    if (n <= 0){
      printf("Lost connection to the bank server.\n");
      return -1;
    }

    done += (size_t)n;
  }

  done = 0;
  while (done < BUFLEN){
    ssize_t n = read(sock, reply + done, BUFLEN - done);

    if (n <= 0){
      printf("Lost connection to the bank server.\n");
      return -1;
    }
    
    done += (size_t)n;
  }
  reply[BUFLEN - 1] = '\0';
  return 0;
}

/* Print a prompt and read one line without the newline.
 * Returns 1, or 0 at end of input. */
static int read_line(const char *prompt, char *line, int size){
  printf("%s", prompt);
  fflush(stdout);

  if (fgets(line, size, stdin) == NULL){
    printf("\n");
    return 0;
  }
  
  line[strcspn(line, "\r\n")] = '\0';
  return 1;
}