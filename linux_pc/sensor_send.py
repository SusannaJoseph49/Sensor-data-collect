import socket
import struct
import os
import sys
import glob
import time
from pathlib import Path

MAGIC_WORD = 0x70736B67
SDC_BINARY = 0
SDC_RECV_HEADER_LEN = 6
SDC_RECV_CHUNK_SIZE = 1024


def create_receive_packet(file_path, file_data):
    file_name = os.path.basename(file_path)
    path_bytes = file_name.encode("utf-8")
    path_length = len(path_bytes)
    file_size = len(file_data)

    header = struct.pack("!HI", path_length, file_size)
    packet = header + path_bytes + file_data
    return packet


def send_file_tcp(board_ip, port, file_path):
    sock = None
    try:
        with open(file_path, "rb") as f:
            file_data = f.read()

        file_name = os.path.basename(file_path)
        print(f"Sending file: {file_name} ({len(file_data)} bytes) via TCP to board")

        packet = create_receive_packet(file_path, file_data)
        print(f"Created receive packet: {len(packet)} bytes")

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(30)

        print(f"Connecting to board at {board_ip}:{port}...")
        sock.connect((board_ip, port))
        print(f"Connected to board at {board_ip}:{port}")

        sock.sendall(packet)
        print("File sent successfully to board")

        return True

    except socket.timeout:
        print(f"Timeout connecting to board at {board_ip}:{port}")
        return False
    except ConnectionRefusedError:
        print(f"Connection refused by board at {board_ip}:{port}")
        print("Make sure the AIFW app is running on the board with receive functionality")
        return False
    except socket.error as e:
        print(f"Socket error connecting to board: {e}")
        return False
    except Exception as e:
        print(f"Error sending file {file_path}: {e}")
        return False
    finally:
        if sock:
            try:
                sock.close()
            except:
                pass


def send_file_udp(board_ip, port, file_path):
    """Send file to board using UDP protocol with SDC receive format"""
    sock = None
    try:
        with open(file_path, "rb") as f:
            file_data = f.read()

        file_name = os.path.basename(file_path)
        print(f"Sending file: {file_name} ({len(file_data)} bytes) via UDP to board")

        packet = create_receive_packet(file_path, file_data)
        print(f"Created receive packet: {len(packet)} bytes")

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(30)

        sock.sendto(packet, (board_ip, port))
        print(f"File sent successfully to board at {board_ip}:{port}")

        return True

    except socket.error as e:
        print(f"Socket error sending to board: {e}")
        return False
    except Exception as e:
        print(f"Error sending file {file_path}: {e}")
        return False
    finally:
        if sock:
            try:
                sock.close()
            except:
                pass


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 sensor_send.py <board_ip> [port] [protocol] [file_pattern]")
        print("Example: python3 sensor_send.py 10.0.0.6 8123 tcp '*.bin'")
        print("Example: python3 sensor_send.py 10.0.0.6 8123 udp '*.bin'")
        sys.exit(1)

    board_ip = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8123
    protocol = sys.argv[3] if len(sys.argv) > 3 else "tcp"
    file_pattern = sys.argv[4] if len(sys.argv) > 4 else "*"

    if protocol not in ["tcp", "udp"]:
        print("Error: Protocol must be 'tcp' or 'udp'")
        sys.exit(1)

    send_data_dir = Path("send_data")
    if not send_data_dir.exists():
        print(f"Error: send_data directory not found at {send_data_dir.absolute()}")
        print("Please create the send_data directory and add files to send.")
        sys.exit(1)

    file_pattern = str(send_data_dir / file_pattern)
    files = glob.glob(file_pattern)

    if not files:
        print(f"No files found matching pattern: {file_pattern}")
        sys.exit(1)

    print(f"Found {len(files)} files to send via {protocol.upper()}:")
    for file_path in files:
        print(f" - {os.path.basename(file_path)}")

    print(f"\nMake sure AIFW app is running on board at {board_ip}:{port}")
    print("The board should be running the receive functionality")

    success_count = 0
    for file_path in files:
        print(f"\n{'=' * 60}")
        if protocol == "tcp":
            if send_file_tcp(board_ip, port, file_path):
                success_count += 1
        else:
            if send_file_udp(board_ip, port, file_path):
                success_count += 1

        time.sleep(0.5)

    print(f"\n{'=' * 60}")
    print(f"Successfully sent {success_count}/{len(files)} files")


if __name__ == "__main__":
    main()