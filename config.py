"""Shared constants for every node and the CLI."""
import os

NUM_NODES = 5
HOST = "127.0.0.1"
BASE_PORT = int(os.environ.get("BASE_PORT", 5000))


def port_of(k: int) -> int:
    """Port that node k listens on (node 1 -> 5001, ...)."""
    return BASE_PORT + k


# Artificial network delay (seconds) applied to every peer message.
# Override for quick local testing, e.g.  DELAY_MIN=0 DELAY_MAX=0 make start
DELAY_MIN = float(os.environ.get("DELAY_MIN", 3.0))
DELAY_MAX = float(os.environ.get("DELAY_MAX", 6.0))

# Quorum sizes from the spec (all counts include the proposer itself).
PREPARE_QUORUM = 2     # PROMISEs needed  (> 1/3 of nodes)
VOTE_YES_QUORUM = 3    # YES votes needed to go on to ACCEPT
VOTE_NO_QUORUM = 3     # NO votes that kill the proposal
ACCEPT_QUORUM = 4      # ACCEPTEDs needed (> 2/3 of nodes)
VOTE_TIMEOUT = 20.0    # seconds to wait for enough YES votes

# Where playlist_k.txt / changes_k.log / messages_k.log are written.
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", ".")
