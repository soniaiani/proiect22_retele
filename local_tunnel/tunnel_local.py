"""
Tunel local: citeste config.json, asculta pe porturile locale si incapsuleaza
traficul cu headerul binar [dest_port(2B)|payload_len(2B)|payload(NB)],
trimizand totul la tunelul remote pe portul 8000. Proxy bidirecional cu threading.
"""

import socket
import struct
import threading
import json
import os
import sys
from typing import Optional

# Adresa tunelului remote (suprascribila prin variabila de mediu)
REMOTE_HOST: str = os.environ.get("REMOTE_TUNNEL_HOST", "localhost")
REMOTE_PORT: int = int(os.environ.get("REMOTE_TUNNEL_PORT", "8000"))

HEADER_SIZE = 4        # 2 bytes dest_port + 2 bytes payload_len
MAX_PAYLOAD  = 65535   # limita maxima per pachet


def pack_packet(dest_port: int, payload: bytes) -> bytes:
    """Construieste pachetul tunelat: header binar + payload."""
    return struct.pack(">HH", dest_port, len(payload)) + payload


def forward_client_to_tunnel(
    client_sock: socket.socket,
    tunnel_sock: socket.socket,
    dest_port: int,
    stop: threading.Event,
) -> None:
    """Citeste de la client, impacheteaza cu header si trimite la tunelul remote."""
    try:
        while not stop.is_set():
            data = client_sock.recv(4096)
            if not data:
                break
            if len(data) > MAX_PAYLOAD:
                # Fragmentare implicita: trimitem cat incape, restul va fi trimis
                # in iteratia urmatoare (socket-ul TCP fragmenteaza oricum)
                print(f"[local] Avertisment: chunk de {len(data)} B > MAX_PAYLOAD, trunchiat")
                data = data[:MAX_PAYLOAD]
            tunnel_sock.sendall(pack_packet(dest_port, data))
    except OSError:
        pass
    finally:
        stop.set()
        try:
            tunnel_sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def forward_tunnel_to_client(
    tunnel_sock: socket.socket,
    client_sock: socket.socket,
    stop: threading.Event,
) -> None:
    """Primeste raspunsuri raw de la tunelul remote si le retrimite clientului."""
    try:
        while not stop.is_set():
            data = tunnel_sock.recv(4096)
            if not data:
                break
            client_sock.sendall(data)
    except OSError:
        pass
    finally:
        stop.set()
        try:
            client_sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def handle_client(client_sock: socket.socket, dest_port: int, local_port: int) -> None:
    """
    Deschide o conexiune catre tunelul remote, trimite un pachet de initializare
    (cu payload gol - util pentru servicii de tip push, ex. time service),
    apoi realizeaza proxy bidirecional intre client si tunel.
    """
    tunnel_sock: Optional[socket.socket] = None
    try:
        tunnel_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tunnel_sock.connect((REMOTE_HOST, REMOTE_PORT))
        print(f"[local:{local_port}] Tunel deschis -> {REMOTE_HOST}:{REMOTE_PORT} (dest:{dest_port})")

        # Pachet initial cu payload gol: semnalizeaza tunelului remote portul destinatie
        # Necesar pentru servicii care incep sa trimita date imediat (ex. time service)
        tunnel_sock.sendall(pack_packet(dest_port, b""))

        stop = threading.Event()
        threads = [
            threading.Thread(
                target=forward_client_to_tunnel,
                args=(client_sock, tunnel_sock, dest_port, stop),
                daemon=True,
            ),
            threading.Thread(
                target=forward_tunnel_to_client,
                args=(tunnel_sock, client_sock, stop),
                daemon=True,
            ),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    except ConnectionRefusedError:
        print(f"[local:{local_port}] Tunelul remote nu raspunde la {REMOTE_HOST}:{REMOTE_PORT}")
    except Exception as e:
        print(f"[local:{local_port}] Eroare client: {e}")
    finally:
        if tunnel_sock:
            tunnel_sock.close()
        client_sock.close()
        print(f"[local:{local_port}] Sesiune inchisa")


def listen_on_port(local_port: int, dest_port: int) -> None:
    """Asculta pe portul local si creeaza un thread pentru fiecare client conectat."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server.bind(("0.0.0.0", local_port))
    except OSError as e:
        print(f"[local] Nu pot lega portul {local_port}: {e}")
        return

    server.listen(50)
    print(f"[local] Port {local_port} -> dest {dest_port} | In asteptare...")

    while True:
        try:
            conn, addr = server.accept()
            print(f"[local:{local_port}] Client conectat: {addr}")
            threading.Thread(
                target=handle_client,
                args=(conn, dest_port, local_port),
                daemon=True,
            ).start()
        except Exception as e:
            print(f"[local:{local_port}] Eroare accept: {e}")


def main() -> None:
    config_path = os.path.join(os.path.dirname(__file__), "config.json")
    try:
        with open(config_path) as f:
            config: dict = json.load(f)
    except FileNotFoundError:
        print(f"[local] config.json nu a fost gasit la: {config_path}")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"[local] config.json invalid: {e}")
        sys.exit(1)

    if not config:
        print("[local] config.json este gol")
        sys.exit(1)

    threads = []
    for local_port_str, dest_port_val in config.items():
        try:
            lp, dp = int(local_port_str), int(dest_port_val)
        except (ValueError, TypeError):
            print(f"[local] Intrare invalida in config: {local_port_str!r} -> {dest_port_val!r}")
            continue
        t = threading.Thread(target=listen_on_port, args=(lp, dp), daemon=True)
        t.start()
        threads.append(t)

    print(f"[local] Tunel local pornit. Remote: {REMOTE_HOST}:{REMOTE_PORT}")
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\n[local] Oprire.")


if __name__ == "__main__":
    main()
