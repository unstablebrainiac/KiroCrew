"""A TCP relay in front of this machine's SMB server, whose behaviour a file controls.

Usage: python relay.py <listen port> <mode file>

The mode file holds one word, read before every chunk is passed on:
  forward       pass every chunk on at once (a healthy share)
  blackhole     hold every chunk and pass nothing on, on old and new connections
                alike (a share that stopped answering; the TCP connection stays up)
  delay:<secs>  wait <secs> before passing each chunk on (a slow but working share)
"""

import socket
import sys
import threading
import time

LISTEN_PORT = int(sys.argv[1])
MODE_FILE = sys.argv[2]
TARGET = ("127.0.0.1", 445)


def mode() -> str:
    try:
        with open(MODE_FILE, encoding="ascii") as handle:
            return handle.read().strip() or "forward"
    except OSError:
        return "forward"


def log(message: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} relay: {message}", flush=True)


def pump(src: socket.socket, dst: socket.socket, name: str) -> None:
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            current = mode()
            while current == "blackhole":
                time.sleep(0.1)
                current = mode()
            if current.startswith("delay:"):
                time.sleep(float(current[len("delay:") :]))
            dst.sendall(data)
    except OSError as exc:
        log(f"{name} ended: {exc}")
    finally:
        for sock in (src, dst):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def serve() -> None:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", LISTEN_PORT))
    listener.listen(16)
    log(f"listening on 127.0.0.1:{LISTEN_PORT}, relaying to {TARGET}")
    while True:
        client, peer = listener.accept()
        upstream = socket.create_connection(TARGET)
        log(f"connection from {peer}")
        threading.Thread(target=pump, args=(client, upstream, "up"), daemon=True).start()
        threading.Thread(target=pump, args=(upstream, client, "down"), daemon=True).start()


if __name__ == "__main__":
    serve()
