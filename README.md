# Paxos Playlist (CS171 Final Project)

## Layout

| File | What it does | Status |
|---|---|---|
| `config.py` | Ports, delays, quorum sizes | done |
| `song.py` | Likes/dislikes from digits, who may propose, how to vote | done |
| `state.py` | Change log + playlist, writes `playlist_k.txt` / `changes_k.log` | done |
| `network.py` | TCP sockets, JSON messages, 3–6 s delay, pause/resume, `messages_k.log` | done |
| `node.py` | Event loop, CLI command handling, helper methods | done |
| `cli.py` | Sends commands to running nodes (used by the Makefile) | done |
| **`paxos.py`** | **PREPARE / PROMISE / VOTE / ACCEPT / DECIDE + catch-up** | **TODO** |

## Running

```
make start
make add NODE=1 SONG=19403
make delete NODE=3 SONG=19403
make pause NODE=2
make resume NODE=2
make killall
make clean
```

Each node's console output goes to `node_<k>.out` (`tail -f node_1.out` to watch).

For quick testing without the 3–6 s delay:

```
DELAY_MIN=0 DELAY_MAX=0.5 make start
```

## How a message reaches your code

`self.send(3, "PREPARE", index=0, ballot=[1, 2])` on node 2 →
node 3's event loop calls `handle_prepare({"type": "PREPARE", "index": 0, "ballot": [1, 2], "sender": 2, ...})`.

All handlers run on one thread, so you don't need locks. Messages travel as
JSON, so tuples arrive as lists (convert ballots with `tuple(...)` before comparing).
