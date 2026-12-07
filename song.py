# likes/dislikes, person k looks at the k-th digit of the song
ADD, DELETE = "ADD", "DELETE"


def preference(k: int, song: int) -> str:
    digit = int(str(song)[k - 1])
    return "LIKE" if digit in (1, 2) else "DISLIKE" if digit in (3, 4) else "INDIFFERENT"


def can_propose(k: int, song: int, op: str) -> bool:
    # like -> add only, dislike -> delete only, indifferent -> can't propose
    return (preference(k, song), op) in (("LIKE", ADD), ("DISLIKE", DELETE))


def vote(k: int, song: int, op: str) -> bool:
    # yes if we'd propose it ourselves, or if we don't care
    return preference(k, song) == "INDIFFERENT" or can_propose(k, song, op)
