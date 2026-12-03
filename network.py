"""Socket layer: one TCP listener per node, newline-delimited JSON messages.

Two kinds of messages arrive on a node's port:
  * "control" messages from cli.py (propose / pause / resume). These are
    never delayed and are handled even while paused, otherwise you could
    never resume a paused node.
  * "peer" messages from other nodes. These get a random 3-6 s delay and
    are dropped while the node is paused.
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
        """
        deliver(msg)    -- called for every peer message received while not paused
        on_control(msg) -- called for every control message from the CLI
        """
        self.k = k
        self.deliver = deliver
        self.on_control = on_control
        self.paused = False
        self._log_lock = threading.Lock()
        self._log_path = os.path.join(OUTPUT_DIR, f"messages_{k}.log")
        open(self._log_path, "a").close()

    # ---------- receiving ----------
    def start(self):
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((HOST, port_of(self.k)))
        self._server.listen()
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        while True:
            conn, _ = self._server.accept()
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn):
        with conn, conn.makefile("r") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if msg.get("kind") == "control":
                    self.on_control(msg)
                elif not self.paused:
                    self._log("RECV", msg)
                    self.deliver(msg)
                # paused: peer message is silently dropped

    # ---------- sending ----------
    def send(self, to: int, msg: dict):
        """Send msg to node `to` after a random delay. Fire-and-forget."""
        if self.paused:
            return
        msg = dict(msg, kind="peer", sender=self.k, to=to)
        threading.Thread(target=self._delayed_send, args=(to, msg), daemon=True).start()

    def broadcast(self, msg: dict):
        """Send to every *other* node. (Count your own reply locally.)"""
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
            self._log("SENT", msg)
        except OSError:
            pass  # target is down/unreachable; Paxos must tolerate lost messages

    # ---------- message log ----------
    def _log(self, direction: str, msg: dict):
        peer = msg.get("to") if direction == "SENT" else msg.get("sender")
        arrow = "->" if direction == "SENT" else "<-"
        body = {k: v for k, v in msg.items() if k not in ("kind", "sender", "to")}
        line = f"{time.strftime('%H:%M:%S')} {direction} {arrow} {peer}: {json.dumps(body)}\n"
        with self._log_lock, open(self._log_path, "a") as f:
            f.write(line)
