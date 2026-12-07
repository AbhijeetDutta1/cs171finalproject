# sockets + delay + messages log
# control msgs from cli.py go through even when paused, peer msgs get delayed and dropped when paused
import json
import os
import random
import socket
import threading
import time

from config import DELAY_MAX, DELAY_MIN, HOST, NUM_NODES, OUTPUT_DIR, port_of


class Network:
    def __init__(self, k: int, deliver, on_control):
        self.k = k
        self.deliver = deliver          # where peer messages go
        self.on_control = on_control    # where cli commands go
        self.paused = False
        self._log_lock = threading.Lock()
        self._log_path = os.path.join(OUTPUT_DIR, f"messages_{k}.log")
        open(self._log_path, "a").close()

    # receiving
    def start(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, port_of(self.k)))
        server.listen()
        threading.Thread(target=self._accept_loop, args=(server,), daemon=True).start()

    def _accept_loop(self, server):
        while True:
            conn, _ = server.accept()
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn):
        with conn, conn.makefile("r") as f:
            for line in f:
                msg = json.loads(line)
                if msg["kind"] == "control":
                    self.on_control(msg)
                elif not self.paused:           # drop it if paused
                    self._log("<--", msg["sender"], msg)
                    self.deliver(msg)

    # sending
    def send(self, to: int, msg: dict):
        # each message gets its own thread so the delays don't block each other
        if self.paused:
            return
        msg = dict(msg, kind="peer", sender=self.k)
        threading.Thread(target=self._delayed_send, args=(to, msg), daemon=True).start()

    def broadcast(self, msg: dict):
        # everyone except us
        for j in range(1, NUM_NODES + 1):
            if j != self.k:
                self.send(j, msg)

    def _delayed_send(self, to: int, msg: dict):
        time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
        if self.paused:  # got paused while it was in flight
            return
        try:
            with socket.create_connection((HOST, port_of(to)), timeout=2) as s:
                s.sendall((json.dumps(msg) + "\n").encode())
            self._log("-->", to, msg)
        except OSError:
            pass  # other node is down, just lose the message

    # messages_k.log
    def _log(self, arrow: str, peer: int, msg: dict):
        # looks like: 2 <-- 1: VOTE_REQUEST    ballot_num=(1,1) log_index=0      O=add 12121
        line = f"{self.k} {arrow} {peer}: {msg['type']:<15}"
        for key, v in msg.items():
            if key not in ("kind", "sender", "type"):
                line += f" {key + '=' + _fmt(key, v):<18}"
        line = line.rstrip() + "\n"
        with self._log_lock, open(self._log_path, "a") as f:
            f.write(line)


# make field values readable in the log
def _fmt(key, v):
    if v is None:
        return "None"
    if key in ("ballot_num", "accept_num"):
        return f"({v[0]},{v[1]})"
    if key in ("O", "accept_op"):
        return f"{v[0].lower()} {v[1]}"
    if key == "vote":
        return "YES" if v else "NO"
    return json.dumps(v, separators=(",", ":"))
