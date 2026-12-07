"""Preferences: person k's opinion of a song is the k-th digit from the left."""
ADD, DELETE = "ADD", "DELETE"


def preference(k: int, song: int) -> str:
    digit = int(str(song)[k - 1])
    return "LIKE" if digit in (1, 2) else "DISLIKE" if digit in (3, 4) else "INDIFFERENT"


def can_propose(k: int, song: int, op: str) -> bool:
    """LIKE may only propose ADD, DISLIKE only DELETE, INDIFFERENT nothing."""
    return (preference(k, song), op) in (("LIKE", ADD), ("DISLIKE", DELETE))


def vote(k: int, song: int, op: str) -> bool:
    """YES (True) if k would propose this op itself, or doesn't care."""
    return preference(k, song) == "INDIFFERENT" or can_propose(k, song, op)
