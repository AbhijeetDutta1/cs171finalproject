"""Song preferences: who likes what, who may propose what, how each node votes."""
from enum import Enum

ADD = "ADD"
DELETE = "DELETE"
OPS = (ADD, DELETE)


class Pref(Enum):
    LIKE = "LIKE"
    DISLIKE = "DISLIKE"
    INDIFFERENT = "INDIFFERENT"


def is_valid_song(song: int) -> bool:
    """A song is a 5-digit positive integer."""
    return 10000 <= song <= 99999


def preference(k: int, song: int) -> Pref:
    """Person k's opinion = k-th digit from the left (1-indexed)."""
    digit = int(str(song)[k - 1])
    if digit in (1, 2):
        return Pref.LIKE
    if digit in (3, 4):
        return Pref.DISLIKE
    return Pref.INDIFFERENT


def can_propose(k: int, song: int, op: str) -> bool:
    """LIKE -> may only propose ADD; DISLIKE -> only DELETE; INDIFFERENT -> nothing."""
    pref = preference(k, song)
    return (pref == Pref.LIKE and op == ADD) or (pref == Pref.DISLIKE and op == DELETE)


def vote(k: int, song: int, op: str) -> bool:
    """True = YES, False = NO."""
    pref = preference(k, song)
    if pref == Pref.LIKE:
        return op == ADD
    if pref == Pref.DISLIKE:
        return op == DELETE
    return True  # indifferent always votes YES


if __name__ == "__main__":
    # Sanity check against the example in the handout (song 19403).
    for k in range(1, 6):
        print(k, preference(k, 19403).value)
