"""
Client time: se conecteaza la tunelul local pe portul 9001 si
afiseaza ora primita de la serviciul time (prin tunel).
"""

import socket
import sys

TUNNEL_HOST = "localhost"
TUNNEL_PORT  = 9001


def main() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((TUNNEL_HOST, TUNNEL_PORT))
    except ConnectionRefusedError:
        print(f"[time-client] Eroare: tunelul local nu ruleaza pe {TUNNEL_HOST}:{TUNNEL_PORT}")
        sys.exit(1)

    print(f"[time-client] Conectat la {TUNNEL_HOST}:{TUNNEL_PORT}")
    print("[time-client] Ora curenta (Ctrl+C pentru iesire):\n")

    buf = b""
    try:
        while True:
            data = sock.recv(4096)
            if not data:
                print("[time-client] Conexiune inchisa de server")
                break
            buf += data
            # Afisam linie cu linie pentru a evita linii partiale
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                print(line.decode("utf-8", errors="replace"))
    except KeyboardInterrupt:
        print("\n[time-client] Deconectat")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
