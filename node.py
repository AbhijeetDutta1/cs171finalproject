"""One student process.   Usage: python3 node.py <k>

Concurrency model: every incoming peer message, CLI command and timer
becomes an event dict with a "type" field, pushed onto one queue. A single
loop thread pops events and calls handle_<type>(event). So all your Paxos
handlers run one at a time on one thread, and you don't need locks.
"""
import queue
import sys
import threading
import time
import traceback

from config import NUM_NODES
from network import Network
from paxos import PaxosMixin
from song import OPS, can_propose, is_valid_song, vote
from state import ReplicaState


class Node(PaxosMixin):
    def __init__(self, k: int):
        self.id = k
        self.events = queue.Queue()
        self.state = ReplicaState(k)
        self.net = Network(k, deliver=self.events.put, on_control=self.on_control)
        self.init_paxos()

    # ---------- main loop ----------
    def run(self):
        self.net.start()
        self.log("up")
        while True:
            self.dispatch(self.events.get())

    def dispatch(self, ev: dict):
        handler = getattr(self, "handle_" + str(ev.get("type", "")).lower(), None)
        if handler is None:
            self.log(f"no handler for event type {ev.get('type')!r}")
            return
        try:
            handler(ev)
        except Exception:
            traceback.print_exc()

    # ---------- CLI commands (called on a network thread) ----------
    def on_control(self, msg: dict):
        cmd = msg.get("cmd")
        if cmd == "pause":
            self.net.paused = True
            self.log("PAUSED")
        elif cmd == "resume":
            self.net.paused = False
            self.log("RESUMED")
            self.events.put({"type": "RESUMED"})
        elif cmd == "propose":
            # Validation touches state, so do it on the loop thread.
            self.events.put({"type": "PROPOSE", "op": msg["op"], "song": int(msg["song"])})
        else:
            self.log(f"unknown command {cmd!r}")

    def handle_propose(self, ev: dict):
        """propose_song(k, song, op): local checks, then hand off to Paxos."""
        op, song = ev["op"], ev["song"]
        if self.net.paused:
            self.log(f"ignoring propose {op} {song}: node is paused")
        elif op not in OPS or not is_valid_song(song):
            self.log(f"invalid proposal {op} {song}")
        elif not can_propose(self.id, song, op):
            self.log(f"node {self.id} is not allowed to propose {op} {song}")
        elif not self.state.can_apply(op, song):
            self.log(f"{op} {song} is not applicable to the current playlist")
        else:
            self.log(f"proposing {op} {song}")
            self.start_proposal(op, song)

    # ---------- helpers for paxos.py ----------
    def send(self, to: int, msg_type: str, **fields):
        self.net.send(to, {"type": msg_type, **fields})

    def broadcast(self, msg_type: str, **fields):
        self.net.broadcast({"type": msg_type, **fields})

    def schedule(self, delay: float, event: dict):
        """Push `event` onto the queue after `delay` seconds (e.g. a vote timeout)."""
        t = threading.Timer(delay, self.events.put, args=[event])
        t.daemon = True
        t.start()

    def my_vote(self, op: str, song: int) -> bool:
        return vote(self.id, song, op)

    def commit(self, index: int, op: str, song: int):
        """Record a decided entry, update playlist + files."""
        if self.state.record_decision(index, op, song):
            self.log(f"DECIDED [{index}] {op} {song}  playlist={sorted(self.state.playlist)}")

    def log(self, text: str):
        print(f"{time.strftime('%H:%M:%S')} [node {self.id}] {text}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdigit() or not 1 <= int(sys.argv[1]) <= NUM_NODES:
        sys.exit(f"usage: python3 node.py <k>   (1..{NUM_NODES})")
    Node(int(sys.argv[1])).run()
