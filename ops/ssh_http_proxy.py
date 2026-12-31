"""Minimal stdlib HTTP-CONNECT tunnel for OpenSSH ProxyCommand on Windows/POSIX.

Usage in SSH config / GIT_SSH_COMMAND:
  ProxyCommand="D:/Services/anime-index-bot/.venv/Scripts/python.exe D:/Services/anime-index-bot/ops/ssh_http_proxy.py 127.0.0.1 10808 %h %p"
"""

from __future__ import annotations

import os
import socket
import sys
import threading

if sys.platform == "win32":
    import msvcrt

    msvcrt.setmode(0, os.O_BINARY)
    msvcrt.setmode(1, os.O_BINARY)


def main() -> int:
    if len(sys.argv) != 5:
        sys.stderr.write("Usage: ssh_http_proxy.py <proxy_host> <proxy_port> <target_host> <target_port>\n")
        return 2
    proxy_host, proxy_port_s, target_host, target_port_s = sys.argv[1:5]
    sock = socket.create_connection((proxy_host, int(proxy_port_s)), timeout=20.0)
    sock.settimeout(None)

    req = (
        f"CONNECT {target_host}:{target_port_s} HTTP/1.1\r\n"
        f"Host: {target_host}:{target_port_s}\r\n"
        f"Proxy-Connection: Keep-Alive\r\n\r\n"
    ).encode("ascii")
    sock.sendall(req)

    # Read HTTP response header line by line until \r\n\r\n
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            sys.stderr.write("Proxy closed connection during CONNECT handshake\n")
            return 1
        buf += chunk
        if len(buf) > 16384:
            sys.stderr.write("Proxy CONNECT response header too large\n")
            return 1

    header, leftover = buf.split(b"\r\n\r\n", 1)
    status_line = header.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
    if " 200 " not in status_line:
        sys.stderr.write(f"Proxy CONNECT failed: {status_line}\n")
        return 1
    if leftover:
        os.write(1, leftover)

    def _stdin_to_sock() -> None:
        try:
            while True:
                data = os.read(0, 32768)
                if not data:
                    break
                sock.sendall(data)
        except OSError:
            pass
        finally:
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    t = threading.Thread(target=_stdin_to_sock, daemon=True)
    t.start()

    try:
        while True:
            data = sock.recv(32768)
            if not data:
                break
            os.write(1, data)
    except OSError:
        pass
    finally:
        try:
            sock.close()
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
