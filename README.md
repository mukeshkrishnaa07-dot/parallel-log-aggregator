# 🚀 Parallel Log Aggregator with Custom Socket Slicing

A real-time, multi-threaded log aggregation engine built in **Python** that streams, filters, and merges logs from multiple remote producers over TCP connections.

This project demonstrates:

- Multi-threaded network programming
- Thread-safe message queuing
- TCP socket programming
- Custom byte stream buffering and socket slicing
- Real-time log aggregation and filtering

---

# 📖 Table of Contents

- [Overview](#overview)
- [The Problem](#the-problem)
- [How It Works](#how-it-works)
- [Features](#features)
- [Project Structure](#project-structure)
- [Requirements](#requirements)
- [How to Run](#how-to-run)
- [Command-Line Options](#command-line-options)
- [Sample Output](#sample-output)
- [Design Notes](#design-notes)
- [Future Improvements](#future-improvements)

---

# 📌 Overview

TCP does **not preserve message boundaries**. Unlike UDP, TCP delivers a continuous stream of bytes.

This means:

- A single log message may arrive in multiple socket reads.
- Multiple log messages may arrive together in a single read.

Without proper buffering, log messages become corrupted or incomplete.

This project solves that problem by implementing **custom socket slicing**, rebuilding complete log lines before processing them.

---

# ⚠️ The Problem

TCP is a **stream-oriented protocol**, not a message-oriented protocol.

For example:

Instead of receiving:

```text
INFO User logged in
ERROR Database failed
```

The receiver might actually read:

```text
INFO User lo
```

followed later by

```text
gged in
ERROR Databa
```

or even

```text
INFO User logged in
ERROR Database failed
```

in one read.

Without a buffering mechanism, applications would print:

```text
INFO User lo
gged in
ERROR Databa
```

which corrupts the logs.

To solve this, each connection maintains its own byte buffer that reconstructs complete log messages before displaying them.

---

# ⚙️ How It Works

The application consists of two main components running in parallel.

## 1. Producers

Each producer:

- Connects to the aggregator over TCP.
- Continuously sends formatted log entries.
- Can optionally fragment outgoing messages to simulate real TCP packet fragmentation.

---

## 2. Aggregator

The aggregator:

- Listens for incoming TCP connections.
- Creates one worker thread for every connected producer.
- Maintains a dedicated byte buffer for every connection.
- Continuously reads socket data.
- Slices complete log lines using the newline (`\n`) delimiter.
- Parses completed messages.
- Pushes parsed logs into a shared thread-safe queue.

---

## 3. Consumer Thread

A dedicated consumer thread:

- Pops log messages from the shared queue.
- Displays them in real time.
- Preserves proper message reconstruction.
- Supports optional log-level filtering.

---

# ✨ Features

- ✅ Multi-threaded TCP server
- ✅ Multiple simultaneous producers
- ✅ Thread-safe queue communication
- ✅ Custom socket slicing
- ✅ Handles fragmented TCP packets
- ✅ Handles multiple messages per socket read
- ✅ Real-time log aggregation
- ✅ Log-level filtering
- ✅ Configurable listening port
- ✅ Built entirely with the Python Standard Library

---

# 📁 Project Structure

```text
parallel-log-aggregator/
│
├── aggregator.py      # Main log aggregation server
├── producer.py        # Log producer/client
└── README.md
```

---

# 📦 Requirements

No external packages are required.

This project uses only the Python Standard Library.

| Library | Purpose |
|---------|---------|
| `socket` | TCP networking |
| `threading` | Parallel worker threads |
| `queue` | Thread-safe message passing |
| `argparse` | Command-line arguments |
| `re` | Log parsing using regular expressions |

---

# ▶️ How to Run

Open **three separate terminals**.

---

## Step 1 — Start the Aggregator

```bash
python3 aggregator.py
```

Expected output:

```text
[Aggregator] Listening on 127.0.0.1:9999...
```

---

## Step 2 — Start Producer 1

```bash
python3 producer.py --name server-1
```

---

## Step 3 — Start Producer 2 (Fragmentation Enabled)

```bash
python3 producer.py --name server-2 --fragment
```

This intentionally fragments outgoing TCP packets to verify that the aggregator correctly reconstructs complete log messages.

---

# 🛠 Command-Line Options

## Filter Logs by Level

Display only specific log levels.

Example:

```bash
python3 aggregator.py --level ERROR
```

Supported values:

- INFO
- WARNING
- ERROR

---

## Change the Listening Port

Default port:

```text
9999
```

Example:

Aggregator:

```bash
python3 aggregator.py --port 8080
```

Producer:

```bash
python3 producer.py --name server-1 --port 8080
```

---

# 📷 Sample Output

```text
[Aggregator] Listening on 127.0.0.1:9999...

[Aggregator] Accepted connection from ('127.0.0.1', 54321)

[Aggregator] Accepted connection from ('127.0.0.1', 54322)

2026-07-10 13:27:23 | INFO    | server-2 | User logged in
2026-07-10 13:27:24 | WARNING | server-1 | Disk space running low
2026-07-10 13:27:25 | WARNING | server-2 | Configuration loaded successfully
2026-07-10 13:27:26 | ERROR   | server-2 | Cache miss
2026-07-10 13:27:27 | WARNING | server-2 | Timeout waiting for response
2026-07-10 13:27:28 | WARNING | server-2 | Cache miss
2026-07-10 13:27:29 | INFO    | server-1 | Configuration loaded successfully
2026-07-10 13:27:29 | INFO    | server-2 | Cache miss
2026-07-10 13:27:31 | WARNING | server-2 | Cache miss
2026-07-10 13:27:32 | WARNING | server-2 | Disk space running low
2026-07-10 13:27:33 | ERROR   | server-1 | Database connection established
```

---

# 🧠 Design Notes

## Newline-Delimited Framing

This implementation uses newline characters (`\n`) to identify the end of each log message.

Advantages:

- Simple
- Easy to implement
- Common for text-based protocols

Limitation:

- Log messages cannot contain literal newline characters.

---

## Why Socket Slicing?

Because TCP delivers a continuous stream of bytes, message boundaries are lost.

The socket slicing logic:

1. Reads raw bytes.
2. Stores them in a per-connection buffer.
3. Searches for newline characters.
4. Extracts complete log messages.
5. Leaves incomplete data in the buffer until more bytes arrive.

This guarantees that only complete log entries are processed.

---

# 🚀 Future Improvements

Possible enhancements include:

- Length-prefixed message framing
- TLS/SSL encrypted connections
- Persistent log storage
- Colored terminal output
- JSON-formatted log messages
- Web dashboard for live log monitoring
- Log search and filtering interface
- Support for asynchronous networking using `asyncio`
- Docker deployment
- Authentication for producers
- Log file rotation
- Metrics and monitoring integration

---

# 📚 Learning Outcomes

This project demonstrates practical understanding of:

- TCP socket programming
- Network protocols
- Thread synchronization
- Producer–Consumer architecture
- Queue-based communication
- Byte stream parsing
- Buffer management
- Custom protocol implementation
- Concurrent programming in Python

---

## 👨‍💻 Author

**Mukesh Krishna**

A Python networking project demonstrating parallel log aggregation, multi-threaded socket programming, and custom TCP stream reconstruction using socket slicing.
