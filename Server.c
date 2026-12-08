/**********************************************
*  Filename: Server.c
*  Description: Lab 14 - TCP banking server.
*               Accepts a client connection, performs deposit,
*               withdraw and balance requests, keeps a running
*               balance for each account, and writes every
*               transaction to transactions.log.
*  Author: Logan Amar
*  Course: CPE-2600 Section 151
*  Assignment: Lab 14 Networking Banking Application
*  Date: 12/1/2026
*  Note: make
*        ./Server                 (terminal 1)
*        ./Client [server_ip]     (terminal 2)
***********************************************/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// define some constants
#define SERVER_PORT 8080
#define BUFLEN 256                 // every message is exactly BUFLEN bytes
#define MAX_ACCOUNTS 100
#define START_BALANCE 100000L      // new accounts open with $1000.00 (stored in cents)
#define MAX_AMOUNT 100000000L      // largest single transaction: $1,000,000.00
#define LOG_FILE "transactions.log"

typedef struct
{
  int number;
  long cents;   // balance in cents so money math is exact
} Account;

static Account accounts[MAX_ACCOUNTS];
static int num_accounts = 0;

static int server_init(void);
static int send_msg(int sock, const char *msg);
static int recv_msg(int sock, char *buf);
static Account *find_account(int number);
static int parse_amount(const char *text, long *cents);
static void fmt_money(long cents, char *out, size_t size);
static void log_transaction(const char *entry);
static int handle_request(const char *request, char *reply, size_t size);

int main(void)
{
  int listen_sock = server_init();
  if (listen_sock < 0)
  {
    return 1;
  }

  int running = 1;
  while (running) // accept one client at a time
  {
    struct sockaddr_in client_addr;
    socklen_t len = sizeof(client_addr);
    int csock = accept(listen_sock, (struct sockaddr *)&client_addr, &len);
    if (csock < 0)
    {
      perror("server accept error");
      continue;
    }
    printf("Accepted connection from %s port %d\n",
           inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));

    char request[BUFLEN];
    char reply[BUFLEN];
    while (recv_msg(csock, request) > 0) // processing loop for this client
    {
      printf("Received: %s\n", request);
      int quit = handle_request(request, reply, sizeof(reply));
      send_msg(csock, reply);
      printf("Sent: %s\n", reply);
      if (quit)
      {
        running = 0;
        break;
      }
    }

    close(csock);
    if (running)
    {
      printf("Client disconnected, waiting for a new connection ...\n");
    }
  }

  close(listen_sock);
  printf("Client sent exit, server shutting down\n");
  return 0;
}

/* Create the listening TCP socket. Returns the socket or -1 on error. */
static int server_init(void)
{
  int sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (sock < 0)
  {
    perror("socket call failed");
    return -1;
  }

  // lets the server restart right away without "address already in use"
  int yes = 1;
  setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

  struct sockaddr_in server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY); // any interface: loopback or hotspot
  server_addr.sin_port = htons(SERVER_PORT);

  if (bind(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0)
  {
    perror("bind failed");
    close(sock);
    return -1;
  }
  if (listen(sock, 5) < 0) // queue length of 5
  {
    perror("listen failed");
    close(sock);
    return -1;
  }
  printf("Server listening on port %d\n", SERVER_PORT);
  return sock;
}

/* Send one fixed-size message. TCP may send it in pieces, so loop. */
static int send_msg(int sock, const char *msg)
{
  char buf[BUFLEN];
  memset(buf, 0, sizeof(buf));
  strncpy(buf, msg, BUFLEN - 1);

  size_t sent = 0;
  while (sent < BUFLEN)
  {
    ssize_t n = write(sock, buf + sent, BUFLEN - sent);
    if (n <= 0)
    {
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
  while (got < BUFLEN)
  {
    ssize_t n = read(sock, buf + got, BUFLEN - got);
    if (n == 0)
    {
      return 0;
    }
    if (n < 0)
    {
      return -1;
    }
    got += (size_t)n;
  }
  buf[BUFLEN - 1] = '\0';
  return 1;
}

/* Find an account, opening it with the starting balance if it is new. */
static Account *find_account(int number)
{
  for (int i = 0; i < num_accounts; i++)
  {
    if (accounts[i].number == number)
    {
      return &accounts[i];
    }
  }
  if (num_accounts == MAX_ACCOUNTS)
  {
    return NULL;
  }
  accounts[num_accounts].number = number;
  accounts[num_accounts].cents = START_BALANCE;
  return &accounts[num_accounts++];
}

/* Turn text like "100" or "1.10" into cents. Returns 1 if valid. */
static int parse_amount(const char *text, long *cents)
{
  char *end;
  double value = strtod(text, &end);
  if (end == text || *end != '\0')
  {
    return 0;
  }
  if (!(value > 0.0) || value > MAX_AMOUNT / 100.0)
  {
    return 0;
  }
  *cents = (long)(value * 100.0 + 0.5);
  return *cents > 0;
}

static void fmt_money(long cents, char *out, size_t size)
{
  snprintf(out, size, "$%ld.%02ld", cents / 100, cents % 100);
}

/* Append one entry to the log with a date timestamp line above it. */
static void log_transaction(const char *entry)
{
  FILE *fp = fopen(LOG_FILE, "a");
  if (fp == NULL)
  {
    perror("could not open " LOG_FILE);
    return;
  }
  time_t now = time(NULL);
  fprintf(fp, "%s", ctime(&now)); // ctime() already ends with '\n'
  fprintf(fp, " - %s\n", entry);
  fclose(fp); // close every time so nothing is lost if the server is killed
}

/*
 * Request format from the client: "<account> <command> [amount]"
 *   e.g. "123 withdraw 100", "123 deposit 1.10", "123 balance", "123 exit"
 * Fills in reply. Returns 1 when the client asked to exit, else 0.
 */
static int handle_request(const char *request, char *reply, size_t size)
{
  int acct_num;
  char cmd[16] = "";
  char amount_text[32] = "";
  char extra[8] = "";
  int fields = sscanf(request, "%d %15s %31s %7s", &acct_num, cmd, amount_text, extra);

  if (fields >= 2 && strcmp(cmd, "exit") == 0)
  {
    snprintf(reply, size, "Goodbye");
    return 1;
  }
  if (fields < 2 || acct_num <= 0 || fields == 4)
  {
    snprintf(reply, size, "Invalid request. Use withdraw <amount>, deposit <amount>, balance, or exit.");
    return 0;
  }

  Account *acct = find_account(acct_num);
  if (acct == NULL)
  {
    snprintf(reply, size, "Bank is full, cannot open account %d.", acct_num);
    return 0;
  }

  char entry[BUFLEN];
  char amt[32];
  char bal[32];

  if (strcmp(cmd, "balance") == 0 && fields == 2)
  {
    fmt_money(acct->cents, bal, sizeof(bal));
    snprintf(reply, size, "Current balance: %s", bal);
    snprintf(entry, sizeof(entry), "Account: %d - Balance inquiry. Current balance: %s",
             acct->number, bal);
    log_transaction(entry);
    return 0;
  }

  int is_deposit = strcmp(cmd, "deposit") == 0;
  int is_withdraw = strcmp(cmd, "withdraw") == 0;
  if (!is_deposit && !is_withdraw)
  {
    snprintf(reply, size, "Unknown command '%s'. Use withdraw <amount>, deposit <amount>, balance, or exit.", cmd);
    return 0;
  }

  long cents;
  if (fields != 3 || !parse_amount(amount_text, &cents))
  {
    snprintf(reply, size, "Invalid amount (must be less than $1,000,000.00). Enter a positive dollar amount, e.g. %s 100 or %s 12.50.",
             cmd, cmd);
    return 0;
  }
  fmt_money(cents, amt, sizeof(amt));

  if (is_deposit)
  {
    acct->cents += cents;
    fmt_money(acct->cents, bal, sizeof(bal)); // deposit with any amount equal to or less than MAX_AMOUNT (1,000,000.00)
    snprintf(reply, size, "Deposit of %s successful. New balance: %s", amt, bal);
    snprintf(entry, sizeof(entry), "Account: %d - Deposit of %s successful. New balance: %s",
             acct->number, amt, bal);
  }
  else if (cents <= acct->cents) // withdraw with sufficient funds
  {
    acct->cents -= cents;
    fmt_money(acct->cents, bal, sizeof(bal));
    snprintf(reply, size, "Withdrawal of %s successful. New balance: %s", amt, bal);
    snprintf(entry, sizeof(entry), "Account: %d - Withdrawal of %s successful. New balance: %s",
             acct->number, amt, bal);
  }
  else // withdraw with insufficient funds
  {
    fmt_money(acct->cents, bal, sizeof(bal));
    snprintf(reply, size, "Withdrawal of %s denied, insufficient funds. Balance: %s", amt, bal);
    snprintf(entry, sizeof(entry), "Account: %d - Withdrawal of %s denied (insufficient funds). Balance: %s",
             acct->number, amt, bal);
  }
  log_transaction(entry);
  return 0;
}