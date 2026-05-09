"""
Serviciu chat: asculta pe portul 7002.
Inregistreaza clientii conectati si face broadcast la orice mesaj primit,
catre toti ceilalti clienti (exceptand expeditorul).
"""

import socket
import threading

LISTEN_PORT = 7002

# Lista globala de clienti: protejata cu lock pentru acces concurent sigur
_clients: list[tuple[socket.socket, tuple]] = []
_lock = threading.Lock()


def broadcast(message: bytes, sender_sock: socket.socket) -> None:
    """Trimite mesajul tuturor clientilor, exceptand expeditorul."""
    with _lock:
        dead: list[tuple[socket.socket, tuple]] = []
        for sock, addr in _clients:
            if sock is sender_sock:
                continue
            try:
                sock.sendall(message)
            except OSError:
                # Client deconectat; il marcam pentru eliminare
                dead.append((sock, addr))
        for entry in dead:
            _clients.remove(entry)
            print(f"[chat] Client eliminat (eroare trimitere): {entry[1]}")


def handle_client(client_sock: socket.socket, addr) -> None:
    print(f"[chat] Client conectat: {addr}")
    with _lock:
        _clients.append((client_sock, addr))

    try:
        while True:
            data = client_sock.recv(4096)
            if not data:
                break
            print(f"[chat] Mesaj de la {addr}: {data.decode('utf-8', errors='replace').strip()}")
            broadcast(data, client_sock)
    except OSError:
        pass
    finally:
        with _lock:
            _clients[:] = [(s, a) for s, a in _clients if s is not client_sock]
        client_sock.close()
        print(f"[chat] Client deconectat: {addr}")


def main() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", LISTEN_PORT))
    server.listen(50)
    print(f"[chat] Serviciu pornit pe portul {LISTEN_PORT}")

    while True:
        try:
            conn, addr = server.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
        except Exception as e:
            print(f"[chat] Eroare accept: {e}")


if __name__ == "__main__":
    main()
