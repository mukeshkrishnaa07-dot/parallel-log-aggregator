import socket
import argparse
import threading
import queue
import re

def handle_client(conn, addr, log_queue):
    """
    Worker thread function to handle an individual client connection.
    Implements per-connection custom socket slicing logic.
    """
    buffer = b"" # Strictly per-connection byte buffer
    
    try:
        while True:
            chunk = conn.recv(1024)
            if not chunk:
                print(f"[Aggregator] Client {addr} disconnected gracefully.")
                break
                
            # --- CUSTOM SOCKET SLICING LOGIC ---
            # TCP is a byte stream, not a message stream. A single `recv` might 
            # give us half a log line, exactly one log line, or 3.5 log lines.
            # We MUST append the new bytes to our connection's existing buffer.
            buffer += chunk
            
            # Now we process the buffer. A complete message is defined by the 
            # presence of a newline character `\n`. If there are multiple `\n`s,
            # we have multiple complete lines to process. If there are no `\n`s,
            # we simply wait for the next `recv` to give us more data.
            while b"\n" in buffer:
                # `split(b"\n", 1)` splits the buffer at the FIRST newline it finds.
                # `line_end` gets the complete message (without the newline).
                # `buffer` gets reassigned to whatever bytes were left OVER after the newline,
                # which might be the start of the *next* log line (or empty).
                line_end, buffer = buffer.split(b"\n", 1)
                
                # Decode the complete line
                complete_line = line_end.decode("utf-8")
                
                # Parse the structured line: [YYYY-MM-DD HH:MM:SS] LEVEL: [ProducerName] message
                # Using a simple regex for parsing
                match = re.match(r"\[(.*?)\] (.*?): \[(.*?)\] (.*)", complete_line)
                if match:
                    timestamp, level, producer, message = match.groups()
                    parsed_entry = {
                        "timestamp": timestamp,
                        "level": level,
                        "producer": producer,
                        "message": message,
                        "raw": complete_line
                    }
                    # Push to thread-safe queue
                    log_queue.put(parsed_entry)
                else:
                    # Fallback if format is not as expected
                    log_queue.put({
                        "timestamp": "UNKNOWN",
                        "level": "UNKNOWN",
                        "producer": f"{addr}",
                        "message": complete_line,
                        "raw": complete_line
                    })
                
    except ConnectionResetError:
        print(f"[Aggregator] Client {addr} connection reset.")
    except Exception as e:
        print(f"[Aggregator] Error handling client {addr}: {e}")
    finally:
        conn.close()

def display_logs(log_queue, filter_level):
    """
    Main loop function that consumes logs from the queue and displays them.
    """
    while True:
        entry = log_queue.get()
        if entry is None:
            break # Poison pill to shut down
            
        # Apply filtering if a specific level was requested
        if filter_level and entry["level"] != filter_level:
            continue
            
        print(f"{entry['timestamp']} | {entry['level']:7} | {entry['producer']:10} | {entry['message']}")

def main():
    parser = argparse.ArgumentParser(description="Log Aggregator (Stage 3)")
    parser.add_argument("--host", default="127.0.0.1", help="Host to listen on")
    parser.add_argument("--port", type=int, default=9999, help="Port to listen on")
    parser.add_argument("--level", choices=["INFO", "WARNING", "ERROR"], help="Filter logs by level")
    args = parser.parse_args()

    # Thread-safe queue for sharing data between threads
    log_queue = queue.Queue()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    server_socket.bind((args.host, args.port))
    server_socket.listen(5)
    print(f"[Aggregator] Listening on {args.host}:{args.port}...")
    if args.level:
        print(f"[Aggregator] Filtering logs by level: {args.level}")

    # Start the consumer thread
    consumer_thread = threading.Thread(target=display_logs, args=(log_queue, args.level), daemon=True)
    consumer_thread.start()

    try:
        while True:
            # Accept multiple connections in a loop
            conn, addr = server_socket.accept()
            print(f"[Aggregator] Accepted connection from {addr}")
            
            # Spawn a new thread for each client
            client_thread = threading.Thread(target=handle_client, args=(conn, addr, log_queue), daemon=True)
            client_thread.start()
            
    except KeyboardInterrupt:
        print("\n[Aggregator] Shutting down.")
    finally:
        server_socket.close()

if __name__ == "__main__":
    main()