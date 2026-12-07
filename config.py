# constants for the nodes and cli
import os

NUM_NODES = 5
HOST = "127.0.0.1"
BASE_PORT = int(os.environ.get("BASE_PORT", 5000))


def port_of(k: int) -> int:
    # node 1 -> 5001, node 2 -> 5002, ...
    return BASE_PORT + k


# random delay on every message (seconds)
DELAY_MIN = float(os.environ.get("DELAY_MIN", 2.0))
DELAY_MAX = float(os.environ.get("DELAY_MAX", 3.0))

# quorums from the spec, these include the proposer
PREPARE_QUORUM = 2     # > 1/3 of nodes
VOTE_YES_QUORUM = 3
VOTE_NO_QUORUM = 3
ACCEPT_QUORUM = 4      # > 2/3 of nodes
TIMEOUT = 20.0         # give up if a phase takes longer than this

# where the output files go
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", ".")
