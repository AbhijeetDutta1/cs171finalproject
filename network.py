"""Socket layer: one TCP listener per node, newline-delimited JSON messages.

  * "control" messages come from cli.py (propose / pause / resume). They are
    never delayed and are handled even while paused, so a node can be resumed.
  * "peer" messages come from other nodes. Each send sleeps a random 3-6 s in
    its own thread, and nothing is sent or received while paused.
"""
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
        self.deliver = deliver          # called for every peer message received
        self.on_control = on_control    # called for every CLI command
        self.paused = False
        self._log_lock = threading.Lock()
        self._log_path = os.path.join(OUTPUT_DIR, f"messages_{k}.log")
        open(self._log_path, "a").close()

    # ---------- receiving ----------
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
                elif not self.paused:           # paused: peer message is dropped
                    self._log("<--", msg["sender"], msg)
                    self.deliver(msg)

    # ---------- sending ----------
    def send(self, to: int, msg: dict):
        """Send msg to node `to` after a random delay, in its own thread."""
        if self.paused:
            return
        msg = dict(msg, kind="peer", sender=self.k)
        threading.Thread(target=self._delayed_send, args=(to, msg), daemon=True).start()

    def broadcast(self, msg: dict):
        """Send to every *other* node."""
        for j in range(1, NUM_NODES + 1):
            if j != self.k:
                self.send(j, msg)

    def _delayed_send(self, to: int, msg: dict):
        time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
        if self.paused:  # lost connection while the message was "in flight"
            return
        try:
            with socket.create_connection((HOST, port_of(to)), timeout=2) as s:
                s.sendall((json.dumps(msg) + "\n").encode())
            self._log("-->", to, msg)
        except OSError:
            pass  # target is down; Paxos tolerates lost messages

    # ---------- messages_k.log ----------
    def _log(self, arrow: str, peer: int, msg: dict):
        """e.g. '2 <-- 1: VOTE_REQUEST ballot_num=(1,1) log_index=0 O=ADD 12121'"""
        fields = " ".join(f"{key}={_fmt(key, v)}" for key, v in msg.items()
                          if key not in ("kind", "sender", "type"))
        line = f"{self.k} {arrow} {peer}: {msg['type']} {fields}  [{time.strftime('%H:%M:%S')}]\n"
        with self._log_lock, open(self._log_path, "a") as f:
            f.write(line)


def _fmt(key, v):
    if v is None:
        return "None"
    if key in ("ballot_num", "accept_num"):
        return f"({v[0]},{v[1]})"
    if key in ("O", "accept_op"):
        return f"{v[0]} {v[1]}"
    if key == "vote":
        return "YES" if v else "NO"
    return json.dumps(v, separators=(",", ":"))
