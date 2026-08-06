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


def enable_keepalive(conn):
    """OS-level keepalive so silently dead links are detected in ~1 min."""
    try:
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "TCP_KEEPIDLE"):
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30)
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
    except Exception:
        pass


def handle(conn, addr):
    try:
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # low-latency forwarding
        except Exception:
            pass
        enable_keepalive(conn)
        line  = recv_line(conn)          # e.g. "SERVER 482913" or "CLIENT 482913"
        parts = line.split()
        if len(parts) != 2:
            conn.close()
            return

        role, code = parts[0].upper(), parts[1]

        if role == "SERVER":
            event = threading.Event()
            entry = {"server": conn, "event": event, "client": None}
            with sessions_lock:
                sessions[code] = entry

            print(f"[S] Code {code} registered from {addr[0]}")
            conn.sendall(b"WAITING\n")

            # Ping the host while waiting so proxies/NAT don't drop the idle
            # link. The code stays registered for as long as the host is alive.
            try:
                while not event.wait(timeout=20):
                    conn.sendall(b"PING\n")
            except Exception:
                # Host link died. Pop only OUR entry — the host may have already
                # re-registered the same code over a fresh connection.
                with sessions_lock:
                    if sessions.get(code) is entry:
                        sessions.pop(code, None)
                print(f"[-] Code {code}: host link died while waiting")
                conn.close()
                return

            with sessions_lock:
                if sessions.get(code) is entry:
                    sessions.pop(code, None)

            client_conn = entry["client"]
            if not client_conn:
                conn.close()
                return

            conn.sendall(b"CONNECTED\n")
            print(f"[OK] Code {code}: bridged {addr[0]} ↔ {client_conn.getpeername()[0]}")

            # Pipe in both directions simultaneously
            threading.Thread(target=pipe, args=(conn, client_conn), daemon=True).start()
            pipe(client_conn, conn)

        elif role == "CLIENT":
            # Claim the session atomically so a second client can't hijack it
            # and a timed-out entry can't be claimed mid-removal.
            with sessions_lock:
                session = sessions.get(code)
                if session and session["client"] is None:
                    session["client"] = conn
                    session["event"].set()
                else:
                    session = None

            if not session:
                conn.sendall(b"NOT_FOUND\n")
                conn.close()
                print(f"[-] Code {code} not found (from {addr[0]})")
                return

            conn.sendall(b"OK\n")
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
