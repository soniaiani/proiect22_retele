"""
Tunel remote: asculta pe portul 8000, dezambalaza pachetele incapsulate
primite de la tunelul local, stabileste conexiuni catre servicii si
realizeaza proxy bidirecional (tunel<->serviciu).

Protocol asteptat de la tunelul local:
  [ dest_port(2B) | payload_len(2B) | payload(payload_len B) ]
Raspunsul catre tunelul local este raw (fara header).
"""

import socket
import struct
import threading
import json
import os
from typing import Optional

LISTEN_PORT: int = int(os.environ.get("TUNNEL_PORT", "8000"))
HEADER_SIZE  = 4        # 2B dest_port + 2B payload_len
MAX_PAYLOAD  = 65535

# Rutare servicii: int(port) -> (host, port)
# Configurabil prin variabila de mediu SERVICE_ROUTES (JSON string).
# Exemplu Docker: '{"7001": "service_time:7001", "7002": "service_chat:7002"}'
# Fara configuratie: se foloseste localhost:<dest_port> ca fallback.
_SERVICE_ROUTES: dict[int, tuple[str, int]] = {}
_routes_raw: str = os.environ.get("SERVICE_ROUTES", "{}")
try:
    for _k, _v in json.loads(_routes_raw).items():
        _host, _, _p = str(_v).rpartition(":")
        _SERVICE_ROUTES[int(_k)] = (_host or "localhost", int(_p) if _p else int(_k))
except (json.JSONDecodeError, ValueError):
    pass  # Fara rute explicite, se va folosi fallback-ul


def resolve_service(dest_port: int) -> tuple[str, int]:
    """Returneaza (host, port) pentru un port destinatie."""
    return _SERVICE_ROUTES.get(dest_port, ("localhost", dest_port))


def recv_exact(sock: socket.socket, n: int) -> Optional[bytes]:
    """Citeste exact n bytes. Returneaza None daca conexiunea s-a inchis."""
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf


def forward_tunnel_to_service(
    tunnel_sock: socket.socket,
    service_sock: socket.socket,
    stop: threading.Event,
) -> None:
    """
    Citeste pachete incapsulate (cu header) de la tunelul local si
    trimite doar payload-ul catre serviciu.
    """
    try:
        while not stop.is_set():
            header = recv_exact(tunnel_sock, HEADER_SIZE)
            if not header:
                break

            _dest, payload_len = struct.unpack(">HH", header)

            if payload_len > MAX_PAYLOAD:
                print(f"[remote] Payload prea mare: {payload_len} B - conexiune inchisa")
                break

            if payload_len == 0:
                # Pachet keepalive / initializare - ignoram, nu trimitem nimic la serviciu
                continue

            payload = recv_exact(tunnel_sock, payload_len)
            if not payload:
                break
            service_sock.sendall(payload)

    except (OSError, struct.error):
        pass
    finally:
        stop.set()
        try:
            service_sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def forward_service_to_tunnel(
    service_sock: socket.socket,
    tunnel_sock: socket.socket,
    stop: threading.Event,
) -> None:
    """Citeste date raw de la serviciu si le trimite la tunelul local (fara header)."""
    try:
        while not stop.is_set():
            data = service_sock.recv(4096)
            if not data:
                break
            tunnel_sock.sendall(data)
    except OSError:
        pass
    finally:
        stop.set()
        try:
            tunnel_sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def handle_tunnel_connection(tunnel_sock: socket.socket, addr) -> None:
    """
    Gestioneaza o sesiune de la tunelul local:
      1. Citeste primul pachet pentru a determina portul destinatie.
      2. Valideaza portul si conecteaza la serviciul corespunzator.
      3. Trimite payload-ul initial (daca exista).
      4. Porneste proxy bidirecional in doua thread-uri.
    """
    service_sock: Optional[socket.socket] = None
    try:
        # Primul header determina portul destinatie
        header = recv_exact(tunnel_sock, HEADER_SIZE)
        if not header:
            print(f"[remote] {addr}: conexiune inchisa inainte de primul header")
            return

        try:
            dest_port, payload_len = struct.unpack(">HH", header)
        except struct.error as e:
            print(f"[remote] {addr}: header corupt - {e}")
            return

        if dest_port == 0 or dest_port > 65535:
            print(f"[remote] {addr}: port destinatie invalid: {dest_port}")
            return

        svc_host, svc_port = resolve_service(dest_port)
        print(f"[remote] {addr}: dest_port={dest_port} -> {svc_host}:{svc_port}")

        service_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            service_sock.connect((svc_host, svc_port))
        except ConnectionRefusedError:
            print(f"[remote] Serviciu indisponibil la {svc_host}:{svc_port}")
            return
        except OSError as e:
            print(f"[remote] Eroare conectare serviciu {svc_host}:{svc_port}: {e}")
            return

        # Payload initial (din primul pachet, de obicei gol pentru servicii push)
        if payload_len > 0:
            if payload_len > MAX_PAYLOAD:
                print(f"[remote] {addr}: payload initial prea mare: {payload_len}")
                return
            initial_payload = recv_exact(tunnel_sock, payload_len)
            if initial_payload:
                service_sock.sendall(initial_payload)

        # Proxy bidirecional
        stop = threading.Event()
        threads = [
            threading.Thread(
                target=forward_tunnel_to_service,
                args=(tunnel_sock, service_sock, stop),
                daemon=True,
            ),
            threading.Thread(
                target=forward_service_to_tunnel,
                args=(service_sock, tunnel_sock, stop),
                daemon=True,
            ),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    except Exception as e:
        print(f"[remote] {addr}: eroare neasteptata: {e}")
    finally:
        if service_sock:
            service_sock.close()
        tunnel_sock.close()
        print(f"[remote] {addr}: sesiune inchisa")


def main() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", LISTEN_PORT))
    server.listen(100)
    print(f"[remote] Tunel remote asculta pe portul {LISTEN_PORT}")
    if _SERVICE_ROUTES:
        print(f"[remote] Rute configurate: {_SERVICE_ROUTES}")
    else:
        print(f"[remote] Fara rute explicite; fallback: localhost:<dest_port>")

    while True:
        try:
            conn, addr = server.accept()
            print(f"[remote] Tunel local conectat: {addr}")
            threading.Thread(
                target=handle_tunnel_connection,
                args=(conn, addr),
                daemon=True,
            ).start()
        except Exception as e:
            print(f"[remote] Eroare accept: {e}")


if __name__ == "__main__":
    main()
