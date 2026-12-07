# sends add/delete/pause/resume to a running node, the makefile calls this
import json
import socket
import sys

from config import HOST, port_of

USAGE = """usage:
    python3 cli.py add <k> <song>
    python3 cli.py delete <k> <song>
    python3 cli.py pause <k>
    python3 cli.py resume <k>"""


def send_command(k: int, msg: dict):
    msg = {"kind": "control", **msg}
    try:
        with socket.create_connection((HOST, port_of(k)), timeout=2) as s:
            s.sendall((json.dumps(msg) + "\n").encode())
    except OSError as e:
        sys.exit(f"could not reach node {k} on port {port_of(k)}: {e}")


def main(argv):
    if len(argv) < 2:
        sys.exit(USAGE)
    cmd, k = argv[0], int(argv[1])
    if cmd in ("add", "delete"):
        if len(argv) != 3:
            sys.exit(USAGE)
        send_command(k, {"cmd": "propose", "op": cmd.upper(), "song": int(argv[2])})
    elif cmd in ("pause", "resume"):
        send_command(k, {"cmd": cmd})
    else:
        sys.exit(USAGE)
    print(f"sent {' '.join(argv)}")


if __name__ == "__main__":
    main(sys.argv[1:])
