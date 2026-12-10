# Lab 15 – Networking Banking Application Extention

CPE-2600 Systems Programming, Section 111 – Logan Amar

A client-server banking program in C using **TCP sockets**. The client asks for an
account number and a banking action, then sends it to the server. The server
carries out the transaction, keeps a running balance for each account, writes the
transaction to a log file, and replies with the result.

## Build

```bash
make          # builds ./Server and ./Client
make clean    # removes the executables
```

## Run

Open two Ubuntu terminals in this folder.

```bash
# Terminal 1
./Server

# Terminal 2
./Client                 # connects to 127.0.0.1 (loopback)
./Client 192.168.x.x     # or connect to a server on another machine (hotspot)
```

Find the server machine's IP with `hostname -I`. The server listens on **port 8080**
on every network interface, so the same build works for loopback and over a hotspot.

## Client commands

| Command            | What it does                                                  |
|--------------------|---------------------------------------------------------------|
| `deposit <amount>` | Adds money to the account                                      |
| `withdraw <amount>`| Removes money **only if there are sufficient funds**           |
| `balance`          | Shows the current balance                                      |
| `exit`             | Ends the client **and** shuts down the server                  |

Amounts can include cents (`deposit 12.50`). Pressing Ctrl-D closes only the client.
The server keeps running and its balances stay in place for the next client.

### Example session

```
$ ./Client
Enter account number: 123
Enter command (withdraw <amount>, deposit <amount>, balance, exit): withdraw 100
Server response: Withdrawal of $100.00 successful. New balance: $900.00
Enter command (withdraw <amount>, deposit <amount>, balance, exit): deposit 200
Server response: Deposit of $200.00 successful. New balance: $1100.00
Enter command (withdraw <amount>, deposit <amount>, balance, exit): withdraw 5000
Server response: Withdrawal of $5000.00 denied, insufficient funds. Balance: $1100.00
Enter command (withdraw <amount>, deposit <amount>, balance, exit): balance
Server response: Current balance: $1100.00
Enter command (withdraw <amount>, deposit <amount>, balance, exit): exit
Server response: Goodbye
```

## How it works

- **Accounts:** an account is opened automatically the first time its number is used,
  with a starting balance of **$1000.00**. The server keeps up to 100 accounts.
  Balances are stored in cents (`long`), so money math is exact.
  They last as long as the server is running.
- **Protocol:** every message is a fixed 256-byte buffer. The client sends
  `"<account> <command> [amount]"` (for example `123 withdraw 100`). The server
  replies with a text message. `send_msg()` and `recv_msg()` loop until the full
  256 bytes are moved, because TCP can split a message into pieces.
- **Transaction log:** the server appends every deposit, withdrawal (accepted or
  denied) and balance inquiry to `transactions.log`. Each entry has the date
  timestamp, account number, action, amount and ending balance:

  ```
  Tue Dec  1 08:14:46 2026
   - Account: 123 - Withdrawal of $100.00 successful. New balance: $900.00
  ```

- **Input checking:** invalid account numbers, unknown commands, and missing,
  negative or non-numeric amounts are rejected with a message. They don't change
  any balance.

## Files

| File        | Purpose                         |
|-------------|---------------------------------|
| `Server.c`  | TCP banking server              |
| `Client.c`  | TCP banking client              |
| `Makefile`  | Builds both programs            |
| `.gitignore`| Ignores executables, logs, PDFs |
