# one student process, run with: python3 node.py <k>
# everything (messages, commands, timers) goes on one queue so handlers run one at a time
import queue
import sys
import threading
import time
import traceback

from config import NUM_NODES
from network import Network
from paxos import PaxosMixin
from song import can_propose, vote
from state import ReplicaState


class Node(PaxosMixin):
    def __init__(self, k: int):
        self.id = k
        self.events = queue.Queue()
        self.state = ReplicaState(k)
        self.net = Network(k, deliver=self.events.put, on_control=self.on_control)
        self.init_paxos()

    def run(self):
        self.net.start()
        self.log("up")
        while True:
            ev = self.events.get()
            try:
                getattr(self, "handle_" + ev["type"].lower())(ev)
            except Exception:
                traceback.print_exc()

    # commands from cli.py
    def on_control(self, msg: dict):
        if msg["cmd"] == "pause":
            self.net.paused = True
            self.log("PAUSED")
        elif msg["cmd"] == "resume":
            self.net.paused = False
            self.log("RESUMED")
            self.events.put({"type": "RESUMED"})
        elif msg["cmd"] == "propose":
            self.events.put({"type": "PROPOSE", "op": msg["op"], "song": msg["song"]})

    def handle_propose(self, ev: dict):
        # check the song is valid and we're allowed to propose it, then start paxos
        op, song = ev["op"], ev["song"]
        if not 10000 <= song <= 99999:
            self.log(f"{song} is not a 5-digit song")
        elif not can_propose(self.id, song, op):
            self.log(f"node {self.id} is not allowed to propose {op} {song}")
        elif not self.state.can_apply(op, song):
            self.log(f"{op} {song} can't be performed on the current playlist")
        else:
            self.log(f"proposing {op} {song}")
            self.start_proposal(op, song)

    # helpers for paxos.py
    def send(self, to: int, msg_type: str, **fields):
        self.net.send(to, {"type": msg_type, **fields})

    def broadcast(self, msg_type: str, **fields):
        self.net.broadcast({"type": msg_type, **fields})

    def schedule(self, delay: float, event: dict):
        # put event on the queue after delay seconds (used for timeouts)
        t = threading.Timer(delay, self.events.put, args=[event])
        t.daemon = True
        t.start()

    def my_vote(self, op: str, song: int) -> bool:
        return vote(self.id, song, op)

    def commit(self, index: int, op: str, song: int):
        if self.state.record_decision(index, op, song):
            self.log(f"DECIDED [{index}] {op} {song}  playlist={sorted(self.state.playlist)}")

    def log(self, text: str):
        print(f"{time.strftime('%H:%M:%S')} [node {self.id}] {text}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in [str(k) for k in range(1, NUM_NODES + 1)]:
        sys.exit(f"usage: python3 node.py <k>   (1..{NUM_NODES})")
    Node(int(sys.argv[1])).run()
