"""
Relay Server — run this on your VPS (public server).
Bridges connections between remote-server and remote-client.

Install: nothing, only stdlib

Usage:
  python relay.py
"""

import socket
import threading
import os

PORT = int(os.environ.get("PORT", 5900))  # Railway задаёт PORT автоматически

sessions      = {}   # code -> {"server": conn, "event": Event, "client": conn}
sessions_lock = threading.Lock()


def pipe(src, dst, label=""):
    """Forward all bytes from src to dst until disconnected."""
    try:
        while True:
            data = src.recv(8192)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        for c in (src, dst):
            try: c.close()
            except Exception: pass


def recv_line(conn):
    """Read one newline-terminated line from socket."""
    buf = b''
    while True:
        c = conn.recv(1)
        if not c:
            raise ConnectionError("disconnected")
        if c == b'\n':
            return buf.decode().strip()
        buf += c


def handle(conn, addr):
    try:
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # low-latency forwarding
        except Exception:
            pass
        line  = recv_line(conn)          # e.g. "SERVER 482913" or "CLIENT 482913"
        parts = line.split()
        if len(parts) != 2:
            conn.close()
            return

        role, code = parts[0].upper(), parts[1]

        if role == "SERVER":
            event = threading.Event()
            with sessions_lock:
                sessions[code] = {"server": conn, "event": event, "client": None}

            print(f"[S] Code {code} registered from {addr[0]}")
            conn.sendall(b"WAITING\n")

            # Wait up to 10 minutes for a client to connect
            event.wait(timeout=600)

            with sessions_lock:
                session = sessions.pop(code, None)

            if not session or not session["client"]:
                print(f"[-] Code {code}: timeout, no client connected")
                conn.close()
                return

            client_conn = session["client"]
            conn.sendall(b"CONNECTED\n")
            print(f"[OK] Code {code}: bridged {addr[0]} ↔ {client_conn.getpeername()[0]}")

            # Pipe in both directions simultaneously
            threading.Thread(target=pipe, args=(conn, client_conn), daemon=True).start()
            pipe(client_conn, conn)

        elif role == "CLIENT":
            with sessions_lock:
                session = sessions.get(code)

            if not session:
                conn.sendall(b"NOT_FOUND\n")
                conn.close()
                print(f"[-] Code {code} not found (from {addr[0]})")
                return

            conn.sendall(b"OK\n")

            with sessions_lock:
                if sessions.get(code):
                    sessions[code]["client"] = conn
                    sessions[code]["event"].set()

            print(f"[C] Code {code}: client joined from {addr[0]}")
            # Piping is handled by the server thread above

        else:
            conn.close()

    except Exception as e:
        print(f"[!] {addr[0]}: {e}")
        try: conn.close()
        except Exception: pass


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", PORT))
    srv.listen(20)

    print("=== Relay Server ===")
    print(f"  Port: {PORT}")
    print("  Waiting for connections...")
    print("====================")

    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    main()
