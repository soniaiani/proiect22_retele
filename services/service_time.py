"""
Serviciu time: asculta pe portul 7001.
La fiecare conexiune noua, trimite ora curenta o data pe secunda, la nesfarsit.
"""

import socket
import threading
import time
from datetime import datetime

LISTEN_PORT = 7001


def handle_client(client_sock: socket.socket, addr) -> None:
    print(f"[time] Client conectat: {addr}")
    try:
        while True:
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S\n")
            client_sock.sendall(timestamp.encode("utf-8"))
            time.sleep(1)
    except OSError:
        pass
    finally:
        client_sock.close()
        print(f"[time] Client deconectat: {addr}")


def main() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", LISTEN_PORT))
    server.listen(20)
    print(f"[time] Serviciu pornit pe portul {LISTEN_PORT}")

    while True:
        try:
            conn, addr = server.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
        except Exception as e:
            print(f"[time] Eroare accept: {e}")


if __name__ == "__main__":
    main()
