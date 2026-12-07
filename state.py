# change log + playlist for one node, and writing the output files
import os

from config import OUTPUT_DIR
from song import ADD


class ReplicaState:
    def __init__(self, k: int):
        self.k = k
        self.decided = {}      # log index -> (op, song)
        self.applied = 0       # how many entries are applied to the playlist so far
        self.playlist = set()
        self.write_files()

    def next_undecided_index(self) -> int:
        i = 0
        while i in self.decided:
            i += 1
        return i

    def can_apply(self, op: str, song: int) -> bool:
        if op == ADD:
            return song not in self.playlist
        return song in self.playlist

    def record_decision(self, index: int, op: str, song: int) -> bool:
        # returns False if we already had it. playlist only applies entries in order, no gaps
        if index in self.decided:
            if self.decided[index] != (op, song):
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

    def write_files(self):
        with open(os.path.join(OUTPUT_DIR, f"playlist_{self.k}.txt"), "w") as f:
            f.writelines(f"{s}\n" for s in sorted(self.playlist))
        with open(os.path.join(OUTPUT_DIR, f"changes_{self.k}.log"), "w") as f:
            for i in range(self.applied):
                op, song = self.decided[i]
                f.write(f"{i} {op} {song}\n")
