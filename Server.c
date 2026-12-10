/**********************************************
*  Filename: bankserver.c
*  Description: Lab 15 - Producer/consumer bank server.
*               PRODUCERS: one thread per connected client.  It checks
*                 the account number and PIN, then puts each command
*                 into a bounded buffer as a request.
*               CONSUMERS: teller threads take requests out of the
*                 buffer and update the accounts.
*               The buffer uses two semaphores (free slots / filled
*               slots) and a mutex.  Each account has its own mutex so
*               no deposit or withdrawal is ever lost.
*  Author: Logan Amar
*  Course: CPE-2600 Section 111
*  Assignment: Lab 15 Final Project - Producer/Consumer Bank
*  Date: 12/8/2026
*  Note: make
*        ./bankserver [-p port] [-t tellers] [-d delay_ms] [-u]
***********************************************/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

// define some constants
#define SERVER_PORT 8080
#define BUFLEN 256               // every message is exactly BUFLEN bytes
#define MAX_ACCOUNTS 100
#define START_BALANCE 100000L    // new accounts open with $1000.00 (stored in cents)
#define MAX_AMOUNT 100000000L    // largest single transaction: $1,000,000.00
#define BUFFER_SIZE 8            // slots in the bounded buffer
#define MAX_TELLERS 10
#define MAX_PIN_TRIES 3
#define MAX_CLIENTS 50
#define LOG_FILE "transactions.log"

typedef struct
{
  int number;
  char pin[5];                   // 4 digits + '\0'
  long cents;                    // balance in cents so money math is exact
  pthread_mutex_t lock;          // one lock per account
} Account;

typedef enum { DEPOSIT, WITHDRAW, BALANCE } TxType;

typedef struct
{
  TxType type;
  Account *acct;
  long cents;
  char reply[BUFLEN];            // filled in by the teller
  sem_t done;                    // teller posts this when finished
} Request;

// accounts
static Account accounts[MAX_ACCOUNTS];
static int num_accounts = 0;
static pthread_mutex_t accounts_lock = PTHREAD_MUTEX_INITIALIZER;

// bounded buffer (circular array)
static Request *buffer[BUFFER_SIZE];
static int in_pos = 0;           // next slot to fill
static int out_pos = 0;          // next slot to empty
static sem_t empty_slots;        // counts free slots
static sem_t full_slots;         // counts filled slots
static pthread_mutex_t buffer_lock = PTHREAD_MUTEX_INITIALIZER;

// connected clients, so shutdown can hang up on them and wait
static int client_socks[MAX_CLIENTS];
static int num_clients = 0;
static pthread_mutex_t clients_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t clients_gone = PTHREAD_COND_INITIALIZER;

// log file and settings
static FILE *log_fp;
static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;
static int delay_ms = 0;         // -d: how long each transaction takes
static int use_locks = 1;        // -u turns account locks off (demo only)
static volatile sig_atomic_t stop = 0;

static void on_signal(int sig);
static int server_init(int port);
static int send_msg(int sock, const char *msg);
static int recv_msg(int sock, char *buf);
static void buffer_put(Request *r);
static Request *buffer_get(void);
static void *teller(void *arg);
static void process(Request *r, int id);
static void *client_thread(void *arg);
static Account *login(int sock);
static int parse_amount(const char *text, long *cents);
static void fmt_money(long cents, char *out, size_t size);
static void log_msg(const char *msg);
static int add_client(int sock);
static void remove_client(int sock);

int main(int argc, char *argv[])
{
  int port = SERVER_PORT;
  int num_tellers = 3;

  int opt;
  while ((opt = getopt(argc, argv, "p:t:d:u")) != -1)
  {
    switch (opt)
    {
      case 'p':
        port = atoi(optarg);
        break;
      case 't':
        num_tellers = atoi(optarg);
        break;
      case 'd':
        delay_ms = atoi(optarg);
        break;
      case 'u':
        use_locks = 0;
        break;
      default:
        fprintf(stderr, "Usage: %s [-p port] [-t tellers 1-%d] [-d delay_ms] [-u]\n",
                argv[0], MAX_TELLERS);
        return 1;
    }
  }
  if (port < 1 || port > 65535 || num_tellers < 1 || num_tellers > MAX_TELLERS ||
      delay_ms < 0 || delay_ms > 5000)
  {
    fprintf(stderr, "Port 1-65535, tellers 1-%d, delay 0-5000 ms\n", MAX_TELLERS);
    return 1;
  }

  // Ctrl-C stops the server; without SA_RESTART accept() returns right away
  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = on_signal;
  sigaction(SIGINT, &sa, NULL);
  signal(SIGPIPE, SIG_IGN); // a client hanging up must not kill the server

  log_fp = fopen(LOG_FILE, "a");
  if (log_fp == NULL)
  {
    perror("could not open " LOG_FILE);
    return 1;
  }
  sem_init(&empty_slots, 0, BUFFER_SIZE); // every slot starts free
  sem_init(&full_slots, 0, 0);            // no requests yet

  int listen_sock = server_init(port);
  if (listen_sock < 0)
  {
    fclose(log_fp);
    return 1;
  }

  // block Ctrl-C in the threads we create so only main receives it
  sigset_t block, old;
  sigemptyset(&block);
  sigaddset(&block, SIGINT);
  pthread_sigmask(SIG_BLOCK, &block, &old);

  pthread_t tellers[MAX_TELLERS];
  int ids[MAX_TELLERS];
  for (int i = 0; i < num_tellers; i++) // start the consumers
  {
    ids[i] = i + 1;
    pthread_create(&tellers[i], NULL, teller, &ids[i]);
  }
  pthread_sigmask(SIG_SETMASK, &old, NULL);

  printf("Bank server on port %d with %d tellers, buffer of %d%s\n", port, num_tellers,
         BUFFER_SIZE, use_locks ? "" : "  ** ACCOUNT LOCKS OFF (-u demo) **");
  printf("Press Ctrl-C to stop.\n");

  while (!stop) // each client gets its own producer thread
  {
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);
    int csock = accept(listen_sock, (struct sockaddr *)&addr, &len);
    if (csock < 0)
    {
      continue; // Ctrl-C (EINTR): loop test sees stop
    }
    if (add_client(csock) < 0)
    {
      send_msg(csock, "BYE The bank is busy, try again later.");
      close(csock);
      continue;
    }
    printf("Client connected from %s\n", inet_ntoa(addr.sin_addr));

    int *arg = malloc(sizeof(int)); // the thread frees it
    pthread_t tid;
    *arg = csock;
    pthread_sigmask(SIG_BLOCK, &block, &old);
    if (pthread_create(&tid, NULL, client_thread, arg) == 0)
    {
      pthread_detach(tid); // nobody joins client threads
    }
    else
    {
      remove_client(csock);
      close(csock);
      free(arg);
    }
    pthread_sigmask(SIG_SETMASK, &old, NULL);
  }

  // shut down: hang up on every client and wait for their threads,
  // then one NULL request tells each teller to stop
  printf("\nShutting down...\n");
  close(listen_sock);
  pthread_mutex_lock(&clients_lock);
  for (int i = 0; i < num_clients; i++)
  {
    shutdown(client_socks[i], SHUT_RDWR); // wakes the thread out of read()
  }
  while (num_clients > 0)
  {
    pthread_cond_wait(&clients_gone, &clients_lock);
  }
  pthread_mutex_unlock(&clients_lock);
  for (int i = 0; i < num_tellers; i++)
  {
    buffer_put(NULL);
  }
  for (int i = 0; i < num_tellers; i++)
  {
    pthread_join(tellers[i], NULL);
  }
  for (int i = 0; i < num_accounts; i++)
  {
    pthread_mutex_destroy(&accounts[i].lock);
  }
  sem_destroy(&empty_slots);
  sem_destroy(&full_slots);
  fclose(log_fp);
  return 0;
}

static void on_signal(int sig)
{
  (void)sig;
  stop = 1;
}

/* Create the listening TCP socket on all interfaces. */
static int server_init(int port)
{
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0)
  {
    perror("socket");
    return -1;
  }
  int yes = 1; // allow a quick restart without "address already in use"
  setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(port);

  if (bind(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(sock, 10) < 0)
  {
    perror("server bind/listen");
    close(sock);
    return -1;
  }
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
    if (n <= 0)
    {
      return (int)n;
    }
    got += (size_t)n;
  }
  buf[BUFLEN - 1] = '\0';
  return 1;
}

/* PRODUCER side: wait for a free slot, add the request, signal a teller. */
static void buffer_put(Request *r)
{
  sem_wait(&empty_slots);
  pthread_mutex_lock(&buffer_lock);
  buffer[in_pos] = r;
  in_pos = (in_pos + 1) % BUFFER_SIZE;
  pthread_mutex_unlock(&buffer_lock);
  sem_post(&full_slots);
}

/* CONSUMER side: wait for a request, remove it, free up the slot. */
static Request *buffer_get(void)
{
  sem_wait(&full_slots);
  pthread_mutex_lock(&buffer_lock);
  Request *r = buffer[out_pos];
  out_pos = (out_pos + 1) % BUFFER_SIZE;
  pthread_mutex_unlock(&buffer_lock);
  sem_post(&empty_slots);
  return r;
}

/* Teller (consumer) thread: process requests until it gets NULL. */
static void *teller(void *arg)
{
  int id = *(int *)arg;
  Request *r;
  while ((r = buffer_get()) != NULL)
  {
    process(r, id);
    sem_post(&r->done); // wake the client thread waiting for this answer
  }
  return NULL;
}

/* Apply one request: read the balance, work, write the new balance.
 * The account lock makes this all-or-nothing; with -u two tellers can
 * read the same old balance and one of the updates is lost. */
static void process(Request *r, int id)
{
  Account *a = r->acct;
  char amt[32];
  char bal[32];
  char entry[BUFLEN + 64];
  fmt_money(r->cents, amt, sizeof(amt));

  if (use_locks)
  {
    pthread_mutex_lock(&a->lock);
  }
  long balance = a->cents;               // read
  usleep((useconds_t)delay_ms * 1000);   // teller "works"

  if (r->type == DEPOSIT)
  {
    a->cents = balance + r->cents;       // write
    fmt_money(a->cents, bal, sizeof(bal));
    snprintf(r->reply, BUFLEN, "OK Deposit of %s successful. New balance: %s", amt, bal);
  }
  else if (r->type == WITHDRAW && r->cents <= balance)
  {
    a->cents = balance - r->cents;
    fmt_money(a->cents, bal, sizeof(bal));
    snprintf(r->reply, BUFLEN, "OK Withdrawal of %s successful. New balance: %s", amt, bal);
  }
  else if (r->type == WITHDRAW)
  {
    fmt_money(balance, bal, sizeof(bal));
    snprintf(r->reply, BUFLEN, "NO Withdrawal of %s denied, insufficient funds. Balance: %s", amt, bal);
  }
  else
  {
    fmt_money(balance, bal, sizeof(bal));
    snprintf(r->reply, BUFLEN, "OK Account %d balance: %s", a->number, bal);
  }
  if (use_locks)
  {
    pthread_mutex_unlock(&a->lock);
  }

  snprintf(entry, sizeof(entry), "Teller %d - Account %d - %s", id, a->number, r->reply + 3);
  log_msg(entry);
}

/* Client (producer) thread: log in, then turn each command into a
 * request, put it in the buffer, and wait for a teller to finish it. */
static void *client_thread(void *arg)
{
  int sock = *(int *)arg;
  free(arg);

  Account *acct = login(sock);
  char msg[BUFLEN];
  while (acct != NULL && recv_msg(sock, msg) == 1)
  {
    char cmd[16] = "";
    char amount[32] = "";
    int fields = sscanf(msg, "%15s %31s", cmd, amount);

    if (strcmp(cmd, "exit") == 0)
    {
      send_msg(sock, "BYE Goodbye.");
      break;
    }

    Request *r = calloc(1, sizeof(Request));
    r->acct = acct;
    if (strcmp(cmd, "balance") == 0)
    {
      r->type = BALANCE;
    }
    else if ((strcmp(cmd, "deposit") == 0 || strcmp(cmd, "withdraw") == 0) &&
             fields == 2 && parse_amount(amount, &r->cents))
    {
      r->type = (cmd[0] == 'd') ? DEPOSIT : WITHDRAW;
    }
    else
    {
      send_msg(sock, "NO Use deposit <amount>, withdraw <amount>, balance, or exit.");
      free(r);
      continue;
    }

    sem_init(&r->done, 0, 0);
    buffer_put(r);           // waits here if the buffer is full
    sem_wait(&r->done);      // waits here until a teller is done
    send_msg(sock, r->reply);
    sem_destroy(&r->done);
    free(r);
  }

  printf("Client disconnected\n");
  remove_client(sock);
  close(sock);
  return NULL;
}

/* Ask for account number and PIN (up to MAX_PIN_TRIES times).
 * A new account number is opened with the PIN it was given.
 * Returns the account, or NULL if the client failed or left. */
static Account *login(int sock)
{
  char msg[BUFLEN];
  char reply[BUFLEN];
  char bal[32];

  for (int tries = 1; tries <= MAX_PIN_TRIES; tries++)
  {
    int number;
    char pin[8];
    if (recv_msg(sock, msg) != 1)
    {
      return NULL;
    }
    if (sscanf(msg, "LOGIN %d %7s", &number, pin) != 2 || number <= 0 || strlen(pin) != 4 ||
        !isdigit((unsigned char)pin[0]) || !isdigit((unsigned char)pin[1]) ||
        !isdigit((unsigned char)pin[2]) || !isdigit((unsigned char)pin[3]))
    {
      send_msg(sock, "NO Enter a positive account number and a 4-digit PIN.");
      tries--; // a typo is not a wrong PIN
      continue;
    }

    // find the account, or open it if it is new
    pthread_mutex_lock(&accounts_lock);
    Account *a = NULL;
    for (int i = 0; i < num_accounts; i++)
    {
      if (accounts[i].number == number)
      {
        a = &accounts[i];
      }
    }
    int is_new = 0;
    if (a == NULL && num_accounts < MAX_ACCOUNTS)
    {
      a = &accounts[num_accounts++];
      a->number = number;
      strcpy(a->pin, pin);
      a->cents = START_BALANCE;
      pthread_mutex_init(&a->lock, NULL);
      is_new = 1;
    }
    pthread_mutex_unlock(&accounts_lock);

    if (a == NULL)
    {
      send_msg(sock, "BYE The bank is full, no new accounts.");
      return NULL;
    }
    if (is_new || strcmp(a->pin, pin) == 0)
    {
      pthread_mutex_lock(&a->lock);
      fmt_money(a->cents, bal, sizeof(bal));
      pthread_mutex_unlock(&a->lock);
      snprintf(reply, sizeof(reply), "OK %s account %d. Balance: %s",
               is_new ? "Opened new" : "Welcome to", number, bal);
      send_msg(sock, reply);
      snprintf(reply, sizeof(reply), "Account %d - %s", number, is_new ? "opened" : "logged in");
      log_msg(reply);
      return a;
    }

    snprintf(reply, sizeof(reply), "Account %d - wrong PIN", number);
    log_msg(reply);
    if (tries < MAX_PIN_TRIES)
    {
      snprintf(reply, sizeof(reply), "NO Incorrect PIN. %d attempt(s) left.", MAX_PIN_TRIES - tries);
      send_msg(sock, reply);
    }
  }
  send_msg(sock, "BYE Incorrect PIN. Too many attempts, disconnecting.");
  return NULL;
}

/* Remember a client socket.  Returns 0, or -1 if too many clients. */
static int add_client(int sock)
{
  int rc = -1;
  pthread_mutex_lock(&clients_lock);
  if (num_clients < MAX_CLIENTS)
  {
    client_socks[num_clients++] = sock;
    rc = 0;
  }
  pthread_mutex_unlock(&clients_lock);
  return rc;
}

/* Forget a client socket (move the last one into its place). */
static void remove_client(int sock)
{
  pthread_mutex_lock(&clients_lock);
  for (int i = 0; i < num_clients; i++)
  {
    if (client_socks[i] == sock)
    {
      client_socks[i] = client_socks[--num_clients];
      break;
    }
  }
  pthread_cond_signal(&clients_gone);
  pthread_mutex_unlock(&clients_lock);
}

/* Parse a positive dollar amount like "100" or "12.50" into cents. */
static int parse_amount(const char *text, long *cents)
{
  double dollars;
  char extra;
  if (sscanf(text, "%lf%c", &dollars, &extra) != 1 || dollars <= 0)
  {
    return 0;
  }
  *cents = (long)(dollars * 100 + 0.5); // round to the nearest cent
  return *cents > 0 && *cents <= MAX_AMOUNT;
}

/* Format cents as "$1234.56". */
static void fmt_money(long cents, char *out, size_t size)
{
  snprintf(out, size, "$%ld.%02ld", cents / 100, cents % 100);
}

/* Write one time-stamped line to the log (one thread at a time). */
static void log_msg(const char *msg)
{
  char stamp[32];
  time_t now = time(NULL);
  struct tm tm_now;
  localtime_r(&now, &tm_now); // thread-safe version of localtime
  strftime(stamp, sizeof(stamp), "%Y-%m-%d %H:%M:%S", &tm_now);

  pthread_mutex_lock(&log_lock);
  fprintf(log_fp, "%s  %s\n", stamp, msg);
  fflush(log_fp);
  pthread_mutex_unlock(&log_lock);
}
