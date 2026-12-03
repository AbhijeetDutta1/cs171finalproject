"""Local replica state: the change log and the playlist built from it.

Nothing distributed happens here. Paxos decides *what* goes in each log
slot; this class just records decisions and keeps the files up to date.
"""
import os

from config import OUTPUT_DIR
from song import ADD, DELETE


class ReplicaState:
    def __init__(self, k: int):
        self.k = k
        self.decided = {}      # log index -> (op, song)
        self.applied = 0       # entries 0..applied-1 have been applied to the playlist
        self.playlist = set()
        self.write_files()

    # ---------- queries ----------
    def is_decided(self, index: int) -> bool:
        return index in self.decided

    def next_undecided_index(self) -> int:
        """Smallest log index with no decided operation yet."""
        i = 0
        while i in self.decided:
            i += 1
        return i

    def can_apply(self, op: str, song: int) -> bool:
        """ADD only if absent, DELETE only if present (against the current playlist)."""
        if op == ADD:
            return song not in self.playlist
        if op == DELETE:
            return song in self.playlist
        return False

    # ---------- updates ----------
    def record_decision(self, index: int, op: str, song: int) -> bool:
        """Store a decided entry. Returns True if it was new.

        Entries are applied to the playlist strictly in log order, so if
        index 3 is decided before index 2, it waits until 2 arrives.
        """
        if index in self.decided:
            if self.decided[index] != (op, song):
                # Two different values decided for one slot = your Paxos is broken.
                print(f"!!! SAFETY VIOLATION at index {index}: "
                      f"have {self.decided[index]}, got {(op, song)}", flush=True)
            return False

        self.decided[index] = (op, song)
        while self.applied in self.decided:
            a_op, a_song = self.decided[self.applied]
            if a_op == ADD:
                self.playlist.add(a_song)
            else:
                self.playlist.discard(a_song)
            self.applied += 1
        self.write_files()
        return True

    # ---------- files ----------
    def write_files(self):
        """Rewrite playlist_k.txt and changes_k.log (only the applied, gap-free prefix)."""
        with open(os.path.join(OUTPUT_DIR, f"playlist_{self.k}.txt"), "w") as f:
            for s in sorted(self.playlist):
                f.write(f"{s}\n")
        with open(os.path.join(OUTPUT_DIR, f"changes_{self.k}.log"), "w") as f:
            for i in range(self.applied):
                op, song = self.decided[i]
                f.write(f"{i} {op} {song}\n")
