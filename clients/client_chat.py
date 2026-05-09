"""
Client chat: se conecteaza la tunelul local pe portul 9002.
Permite trimiterea de mesaje la tastatura si afisarea mesajelor primite
de la alti clienti (prin tunel -> serviciu chat -> broadcast).
"""

import socket
import threading
import sys

TUNNEL_HOST = "localhost"
TUNNEL_PORT  = 9002


def receive_loop(sock: socket.socket, stop: threading.Event) -> None:
    """Thread secundar: afiseaza mesajele primite de la server."""
    buf = b""
    try:
        while not stop.is_set():
            data = sock.recv(4096)
            if not data:
                print("\n[chat-client] Conexiune inchisa de server")
                break
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                # \r la inceput pentru a suprascrie promptul curent din terminal
                print(f"\r>>> {line.decode('utf-8', errors='replace')}\n", end="", flush=True)
    except OSError:
        pass
    finally:
        stop.set()


def main() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((TUNNEL_HOST, TUNNEL_PORT))
    except ConnectionRefusedError:
        print(f"[chat-client] Eroare: tunelul local nu ruleaza pe {TUNNEL_HOST}:{TUNNEL_PORT}")
        sys.exit(1)

    print(f"[chat-client] Conectat la {TUNNEL_HOST}:{TUNNEL_PORT}")
    print("[chat-client] Scrie un mesaj si apasa Enter. Ctrl+C pentru iesire.\n")

    stop = threading.Event()
    recv_thread = threading.Thread(target=receive_loop, args=(sock, stop), daemon=True)
    recv_thread.start()

    try:
        while not stop.is_set():
            try:
                msg = input()
            except EOFError:
                break
            if not msg.strip():
                continue
            try:
                sock.sendall((msg + "\n").encode("utf-8"))
            except OSError:
                break
    except KeyboardInterrupt:
        print("\n[chat-client] Deconectat")
    finally:
        stop.set()
        sock.close()


if __name__ == "__main__":
    main()
