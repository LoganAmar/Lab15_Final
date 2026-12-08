/**********************************************
*  Filename: Client.c
*  Description: Lab 14 - TCP banking client.
*               Prompts the user for an account number and a
*               banking action, sends it to the server over a
*               TCP socket, and prints the server's response.
*  Author: Logan Amar
*  Course: CPE-2600 Section 151
*  Assignment: Lab 14 Networking Banking Application
*  Date: 12/1/2026
*  Note: make
*        ./Server                 (terminal 1)
*        ./Client [server_ip]     (terminal 2, default 127.0.0.1)
***********************************************/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <limits.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// define some constants
#define SERVER_IP "127.0.0.1"   // loopback; pass another IP on the command line for a hotspot
#define SERVER_PORT 4321
#define BUFLEN 256              // every message is exactly BUFLEN bytes

static int client_init(const char *server_ip);
static int send_msg(int sock, const char *msg);
static int recv_msg(int sock, char *buf);
static int read_account(int *acct);

int main(int argc, char *argv[]){
  const char *server_ip = (argc > 1) ? argv[1] : SERVER_IP;
  int sock = client_init(server_ip);
  if (sock < 0){
    return 1;
  }

  int acct;
  if (!read_account(&acct)){
    close(sock);
    return 0;
  }

  char line[BUFLEN - 16];   // leaves room for the account number in request
  char request[BUFLEN];
  char reply[BUFLEN];
  char word[16];

  while (1){
    printf("Enter command (withdraw <amount>, deposit <amount>, balance, exit): ");
    fflush(stdout);

    if (fgets(line, sizeof(line), stdin) == NULL){
      printf("\nEnd of input, disconnecting (server keeps running)\n");
      break; // Ctrl-D just closes this client; only "exit" stops the server
    }

    line[strcspn(line, "\r\n")] = '\0'; // remove the \n

    if (sscanf(line, "%15s", word) != 1){
      continue; // blank line, ask again
    }

    snprintf(request, sizeof(request), "%d %s", acct, line);
    if (send_msg(sock, request) < 0 || recv_msg(sock, reply) <= 0){
      printf("Lost connection to the server\n");
      break;
    }
    printf("Server response: %s\n", reply);

    if (strcmp(word, "exit") == 0){
      break;
    }
  }

  close(sock);
  return 0;
}

/* Create the socket and connect to the server. Returns socket or -1. */
static int client_init(const char *server_ip){
  int sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (sock < 0){
    perror("socket call failed");
    return -1;
  }

  struct sockaddr_in server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(SERVER_PORT);

  if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1){
    printf("Invalid server IP address: %s\n", server_ip);
    close(sock);
    return -1;
  }

  if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0){
    perror("connect failed (is the Server running?)");
    close(sock);
    return -1;
  }

  return sock;
}

/* Prompt until a positive whole account number is entered. 0 on EOF. */
static int read_account(int *acct){
  char line[BUFLEN];
  while (1){
    printf("Enter account number: ");
    fflush(stdout);
    if (fgets(line, sizeof(line), stdin) == NULL){
      return 0;
    }

    char *end;
    long value = strtol(line, &end, 10);

    while (isspace((unsigned char)*end)){
      end++;
    }

    if (end != line && *end == '\0' && value > 0 && value <= INT_MAX){
      *acct = (int)value;
      return 1;
    }

    printf("Invalid account number. Enter a positive whole number.\n");
  }
}

/* Send one fixed-size message. TCP may send it in pieces, so loop. */
static int send_msg(int sock, const char *msg){
  char buf[BUFLEN];
  memset(buf, 0, sizeof(buf));
  strncpy(buf, msg, BUFLEN - 1);

  size_t sent = 0;
  while (sent < BUFLEN){
    ssize_t n = write(sock, buf + sent, BUFLEN - sent);
    if (n <= 0){
      return -1;
    }
    sent += (size_t)n;
  }
  return 0;
}

/* Receive one fixed-size message. Returns 1 ok, 0 closed, -1 error. */
static int recv_msg(int sock, char *buf)
{
  size_t got = 0;
  while (got < BUFLEN){
    ssize_t n = read(sock, buf + got, BUFLEN - got);
    if (n == 0){
      return 0;
    }

    if (n < 0){
      return -1;
    }
    got += (size_t)n;
  }

  buf[BUFLEN - 1] = '\0';
  return 1;
}