# Paxos Playlist (CS171 Final Project)

## Layout

| File | What it does |
|---|---|
| `config.py` | Ports, 3–6 s delay, quorum sizes, 20 s timeout |
| `song.py` | Likes/dislikes from digits, who may propose, how to vote |
| `state.py` | Change log + playlist, writes `playlist_k.txt` / `changes_k.log` |
| `network.py` | TCP sockets, JSON messages, per-message random delay, pause/resume, `messages_k.log` |
| `node.py` | Event loop, CLI command handling, helper methods |
| `cli.py` | Sends commands to running nodes (used by the Makefile) |
| `paxos.py` | PREPARE / PROMISE / VOTE / ACCEPT / DECIDE, phase timeout, catch-up |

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

## Design notes

- Ballots are `(counter, node_id)`, so two nodes never pick the same ballot.
- A proposal has one timer that restarts in every phase (PREPARE, VOTE, ACCEPT).
  If the proposal is still in that phase after 20 s, it gives up. This gives the
  spec's vote timeout and keeps a node from staying busy forever if it never
  reaches a PREPARE/ACCEPT quorum (e.g. it was paused mid-proposal).
- Catch-up: on `resume`, or when a DECIDE leaves a gap below it, a node sends
  `CATCHUP_REQUEST` with its first missing index; peers reply with every
  decided entry from there on.
