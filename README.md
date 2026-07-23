# parallel-log-aggregator

Parallel Log Aggregator with Custom Socket Slicing
A real-time, parallel log aggregation engine implemented in Python that streams, filters, and merges logs from multiple remote producers over TCP connections. The project demonstrates multi-threaded network programming, thread-safe queuing, and custom byte stream handling using socket slicing logic.

The Problem
TCP is a stream-oriented protocol (a byte stream) rather than a message-oriented protocol. This means it does not preserve message boundaries: a single log line might be split across multiple socket reads, or multiple log lines might arrive grouped together in a single read. Without a custom buffering and slicing mechanism, receiving systems risk displaying truncated logs or corrupted records. This engine implements dedicated, per-connection byte buffering to rebuild and parse complete lines reliably before display.

How It Works
The system architecture consists of two main components running in a multi-threaded pattern:

Producers connect to the aggregator over TCP and stream formatted log entries.
The Aggregator listens for incoming TCP connections and spawns one worker thread per active connection.
Each worker thread manages a dedicated byte buffer, continuously reading chunks from its socket and slicing out complete log lines based on the newline (\n) delimiter.
Once a complete log line is sliced and decoded, it is parsed and pushed into a shared, thread-safe queue.
A single Consumer Thread continuously pops logs from the queue and prints them to the terminal in a unified, real-time interleaved order.

Requirements
This project is built using only the Python standard library, meaning no external dependencies are required. The core libraries used are:

socket for TCP networking.
threading for parallel connection handling and log processing.
queue for thread-safe message passing.
argparse for flexible command-line arguments.
re for parsing log formats.
How to Run
Follow these steps in order using separate terminals:

1. Start the Aggregator
First, spin up the aggregator to listen for incoming connections:

python3 aggregator.py
2. Start Producer 1 (Standard)
In a new terminal window, start the first producer:

python3 producer.py --name server-1
3. Start Producer 2 (Fragmentation Testing Enabled)
In another terminal window, start a second producer with fragmenting enabled to test the aggregator's socket slicing logic:

python3 producer.py --name server-2 --fragment
Optional Arguments
Filter Log Level: You can filter logs by level on the aggregator side using the --level flag (options: INFO, WARNING, ERROR):
python3 aggregator.py --level ERROR
Change Default Port: By default, the system listens and communicates on port 9999. You can change the port on both the aggregator and the producers using the --port flag:
python3 aggregator.py --port 8080
python3 producer.py --name server-1 --port 8080
Sample Output
When running the aggregator with multiple interleaved producers, the output in the aggregator console will look similar to this:

[Aggregator] Listening on 127.0.0.1:9999...
[Aggregator] Accepted connection from ('127.0.0.1', 54321)
[Aggregator] Accepted connection from ('127.0.0.1', 54322)
2026-07-10 13:27:23 | INFO    | server-2   | User logged in
2026-07-10 13:27:24 | WARNING | server-1   | Disk space running low
2026-07-10 13:27:25 | WARNING | server-2   | Configuration loaded successfully
2026-07-10 13:27:26 | ERROR   | server-2   | Cache miss
2026-07-10 13:27:27 | WARNING | server-2   | Timeout waiting for response
2026-07-10 13:27:28 | WARNING | server-2   | Cache miss
2026-07-10 13:27:29 | INFO    | server-1   | Configuration loaded successfully
2026-07-10 13:27:29 | INFO    | server-2   | Cache miss
2026-07-10 13:27:31 | WARNING | server-2   | Cache miss
2026-07-10 13:27:32 | WARNING | server-2   | Disk space running low
2026-07-10 13:27:33 | ERROR   | server-1   | Database connection established
Design Notes / Limitations
Newline-Delimited Framing: This project uses newline characters (\n) as delimiters to frame and slice messages. While simple and standard for line-based protocols, it assumes that log messages themselves will not contain literal newline characters.
Production Systems: In a production-grade system, it is recommended to use length-prefixed framing (e.g., sending a 2-byte or 4-byte big-endian integer representing the length of the payload immediately before the message bytes). Length prefixing avoids scanning the entire buffer for delimiter characters and safely handles messages containing raw binary data or arbitrary newlines.
