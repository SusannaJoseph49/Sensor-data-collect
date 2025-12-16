#!/usr/bin/env python3
"""
Simple TCP helper that waits for a sensor-data-collect client to connect
and streams a local binary file to it. The chip should call sdc_recv_buf()
and it will store the incoming payload using the path encoded in this stream.
"""

import argparse
import socket
import struct
import sys
from pathlib import Path


def _send_file(conn: socket.socket, file_path: Path, chunk_size: int) -> None:
    """Read file_path and send it over conn until EOF."""
    with file_path.open("rb") as fp:
        while True:
            chunk = fp.read(chunk_size)
            if not chunk:
                break
            conn.sendall(chunk)


def run_server(host: str, port: int, file_path: Path, remote_path: str,
               chunk_size: int) -> None:
    """Bind a TCP server socket and send file_path to the first connection."""
    file_size = file_path.stat().st_size
    path_bytes = remote_path.encode("utf-8")
    if not path_bytes or len(path_bytes) >= 256:
        raise ValueError("Remote path must be 1-255 bytes once encoded in UTF-8.")

    print(
        f"[PC] Ready to send '{file_path}' ({file_size} bytes) "
        f"as '/mnt/{remote_path}'. Waiting for chip connection on {host}:{port}..."
    )

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((host, port))
        server_sock.listen(1)

        conn, addr = server_sock.accept()
        with conn:
            print(f"[PC] Chip connected from {addr[0]}:{addr[1]}. Sending header...")
            header = struct.pack("!HI", len(path_bytes), file_size)
            conn.sendall(header)
            conn.sendall(path_bytes)
            print("[PC] Header sent. Streaming file...")
            _send_file(conn, file_path, chunk_size)
            print("[PC] File transfer finished.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Serve a local file to the sensor data collection module over TCP. "
            "Run this on the PC and ensure the chip connects to the PC's IP "
            "with proto=TCP."
        )
    )
    parser.add_argument(
        "file",
        type=Path,
        help="Path to the local file you would like to send to the chip.",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="IP address to bind on the PC (default: 0.0.0.0 to listen on all interfaces).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8123,
        help="TCP port number to listen on (must match SERVER_PORT on the chip).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=4096,
        help="Bytes per TCP send() call (default: 4096).",
    )
    parser.add_argument(
        "--remote-path",
        default=None,
        help=(
            "Path (relative to /mnt) where the chip should store the file. "
            "This value is sent to the firmware, so the receive API does not "
            "need any additional arguments. If omitted, uses the file's name."
        ),
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    file_path = args.file.expanduser().resolve()

    if not file_path.is_file():
        print(f"[PC] ERROR: {file_path} is not a regular file.", file=sys.stderr)
        sys.exit(1)

    remote_path = args.remote_path or file_path.name
    print(
        f"[PC] Expecting chip call: sdc_recv_buf() "
        f"(path comes from stream as '{remote_path}')."
    )

    try:
        run_server(args.host, args.port, file_path, remote_path, args.chunk_size)
    except KeyboardInterrupt:
        print("\n[PC] Transfer aborted by user.")
    except OSError as exc:
        print(f"[PC] Socket error: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
