import socket
import time
import random
import argparse
from datetime import datetime

# Log levels and dummy messages
LEVELS = ["INFO", "WARNING", "ERROR"]
MESSAGES = [
    "User logged in",
    "Database connection established",
    "Disk space running low",
    "Failed to authenticate user",
    "Configuration loaded successfully",
    "Timeout waiting for response",
    "Cache miss",
]

def generate_log_line(producer_name):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    level = random.choice(LEVELS)
    message = random.choice(MESSAGES)
    # Log format: [YYYY-MM-DD HH:MM:SS] LEVEL: message
    # We append the producer name for clarity in testing, though the aggregator
    # will also know the connection source later.
    return f"[{timestamp}] {level}: [{producer_name}] {message}\n"

def main():
    parser = argparse.ArgumentParser(description="Log Producer")
    parser.add_argument("--name", required=True, help="Name of this producer (e.g., server-1)")
    parser.add_argument("--host", default="127.0.0.1", help="Aggregator host")
    parser.add_argument("--port", type=int, default=9999, help="Aggregator port")
    parser.add_argument("--fragment", action="store_true", help="Deliberately split messages to test socket slicing")
    args = parser.parse_args()

    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.connect((args.host, args.port))
        print(f"[{args.name}] Connected to aggregator at {args.host}:{args.port}")

        while True:
            log_line = generate_log_line(args.name)
            log_bytes = log_line.encode("utf-8")
            
            if args.fragment and random.random() < 0.5:
                # Deliberately fragment the message
                split_point = len(log_bytes) // 2
                chunk1 = log_bytes[:split_point]
                chunk2 = log_bytes[split_point:]
                
                s.sendall(chunk1)
                print(f"[{args.name}] Sent (Fragment 1): {repr(chunk1)}")
                time.sleep(0.1) # Small delay to ensure it arrives in separate reads
                s.sendall(chunk2)
                print(f"[{args.name}] Sent (Fragment 2): {repr(chunk2)}")
            else:
                s.sendall(log_bytes)
                print(f"[{args.name}] Sent: {log_line.strip()}")

            # Random delay between 0.5 and 2.0 seconds
            time.sleep(random.uniform(0.5, 2.0))

    except ConnectionRefusedError:
        print(f"[{args.name}] Could not connect to {args.host}:{args.port}. Is the aggregator running?")
    except KeyboardInterrupt:
        print(f"\n[{args.name}] Shutting down.")
    finally:
        s.close()

if __name__ == "__main__":
    main()