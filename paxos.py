"""The distributed part: this is the file you write.

Node inherits from PaxosMixin, so `self` here is the Node. Available tools:

    self.id                       this node's id (1..5)
    self.state                    ReplicaState: .playlist, .decided, .is_decided(i),
                                  .next_undecided_index(), .can_apply(op, song)
    self.send(to, TYPE, **f)      send one message (delayed 3-6 s)
    self.broadcast(TYPE, **f)     send to all *other* nodes (count yourself locally)
    self.schedule(sec, event)     put `event` on the queue later, e.g.
                                  self.schedule(VOTE_TIMEOUT, {"type": "VOTE_TIMEOUT", ...})
    self.my_vote(op, song)        True = YES / False = NO for this node
    self.commit(index, op, song)  record a DECIDED entry (writes the files)
    self.log(text)                print to this node's console (node_k.out)

Every handler gets the message dict. Peer messages carry whatever fields
you passed to send/broadcast, plus msg["sender"] (who sent it).

A handler is found by name: a message with type "VOTE_REQUEST" calls
handle_vote_request. Add any new message types you need the same way
(for example for catch-up).

Quorums are in config.py: PREPARE_QUORUM, VOTE_YES_QUORUM, VOTE_NO_QUORUM,
ACCEPT_QUORUM, VOTE_TIMEOUT.
"""
from config import ACCEPT_QUORUM, PREPARE_QUORUM, VOTE_NO_QUORUM, VOTE_TIMEOUT, VOTE_YES_QUORUM  # noqa: F401


class PaxosMixin:
    def init_paxos(self):
        """Set up this node's Paxos state.

        BALLOTS
        A ballot is a pair (counter, node_id), for example (3, 2) means
        "counter 3, made by node 2". Python compares tuples left to right:
            (4, 1) > (3, 5)   because 4 > 3
            (3, 2) > (3, 1)   counters tie, so node id decides
        So two different nodes can never make the same ballot.
        (0, 0) means "no ballot yet"; every real ballot is bigger.

        Messages are sent as JSON, and JSON turns (3, 2) into the list [3, 2].
        Before comparing a ballot you received, turn it back into a tuple:
            ballot = tuple(msg["ballot"])

        WHY DICTIONARIES
        Every log index is its own separate Paxos round. So each acceptor
        value is stored per index:  self.promise[0] is the promise for
        log slot 0, self.promise[1] for slot 1, and so on. If an index is
        not in the dictionary yet, nothing has happened at that slot.
        """

        # ===== ACCEPTOR STATE (one entry per log index) =====

        # promise[index] = highest ballot this node has promised for that index.
        # Example: {0: (2, 3)} means "for slot 0 I promised ballot (2, 3)".
        self.promise = {}

        # accept_num[index] = the ballot under which this node last accepted a value.
        # Example: {0: (2, 3)}
        self.accept_num = {}

        # accept_val[index] = the value this node last accepted, as (op, song).
        # Example: {0: ("ADD", 19403)}
        self.accept_val = {}

        # max_seen[index] = highest ballot this node has seen in ANY message
        # for that index. Used to pick a bigger ballot when proposing.
        self.max_seen = {}

        # ===== PROPOSER STATE =====

        # This node runs at most one proposal at a time.
        # self.prop is None when this node is not proposing anything.
        # When it is proposing, self.prop is a dictionary like this:
        #
        #   self.prop = {
        #       "index":     0,            # log slot we are trying to fill
        #       "ballot":    (1, 1),       # our ballot for this attempt
        #       "op":        "ADD",        # operation we will send in ACCEPT
        #       "song":      19403,        #   (may change if we adopt another value)
        #       "phase":     "PREPARE",    # "PREPARE", then "VOTE", then "ACCEPT"
        #       "promises":  {},           # node id -> what it had accepted, or None
        #       "yes":       set(),        # node ids that voted YES
        #       "no":        set(),        # node ids that voted NO
        #       "accepteds": set(),        # node ids that replied ACCEPTED
        #   }
        #
        # Sets (not counters) are used so the same node is never counted twice.
        self.prop = None

    # ===== HELPERS =====

    def get_promise(self, index):
        """Return the ballot this node promised for `index`, or (0, 0) if none."""
        if index in self.promise:
            return self.promise[index]
        else:
            return (0, 0)

    def note_ballot(self, index, ballot):
        """Call this on every ballot you receive.

        1. Turns the JSON list [4, 1] back into the tuple (4, 1).
        2. Remembers it in max_seen if it's the biggest seen for `index`.
        Returns the tuple, so you can write:
            ballot = self.note_ballot(index, msg["ballot"])
        """
        ballot = tuple(ballot)
        if index not in self.max_seen or ballot > self.max_seen[index]:
            self.max_seen[index] = ballot
        return ballot

    def next_ballot(self, index):
        """Step 1: make a ballot bigger than any seen for `index`.

        Example on node 3: max_seen[0] = (4, 1)  ->  returns (5, 3)
                           nothing seen yet      ->  returns (1, 3)
        """
        if index in self.max_seen:
            highest_counter = self.max_seen[index][0]
        else:
            highest_counter = 0
        return (highest_counter + 1, self.id)

    # ---------------- proposer side ----------------
    def start_proposal(self, op: str, song: int):
        """Step 1. Local checks already passed (see Node.handle_propose).

        Pick the smallest undecided log index, choose a ballot higher than
        any seen for it, promise to ourselves, and broadcast PREPARE.
        """
        # Only one proposal at a time.
        if self.prop is not None:
            self.log(f"busy with {self.prop['op']} {self.prop['song']} "
                     f"at index {self.prop['index']}; ignoring {op} {song}")
            return

        index = self.state.next_undecided_index()
        ballot = self.next_ballot(index)
        self.note_ballot(index, ballot)

        # We count as one of the PREPARE_QUORUM, so promise to ourselves,
        # exactly like handle_prepare would.
        self.promise[index] = ballot

        # Our own PROMISE "reply": what have we accepted at this index already?
        if index in self.accept_num:
            my_promise = (self.accept_num[index], self.accept_val[index])
        else:
            my_promise = None

        self.prop = {
            "index": index,
            "ballot": ballot,
            "op": op,
            "song": song,
            "phase": "PREPARE",
            "promises": {self.id: my_promise},
            "yes": set(),
            "no": set(),
            "accepteds": set(),
        }

        self.log(f"PREPARE ballot={ballot} index={index} for {op} {song}")
        self.broadcast("PREPARE", ballot=ballot, index=index)

    def handle_promise(self, msg: dict):
        """Step 3. Count promises; once we have PREPARE_QUORUM, either adopt
        the already-accepted value with the highest accept_num, or start the vote."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])

        # Ignore anything that isn't for the proposal we're running right now
        # (late promises, promises for an old ballot, or we already moved on).
        if self.prop is None:
            return
        if index != self.prop["index"] or ballot != self.prop["ballot"]:
            return
        if self.prop["phase"] != "PREPARE":
            return

        # Record what this node told us it had accepted (or None).
        # JSON gave us lists, so turn them back into tuples.
        if msg["accept_num"] is None:
            self.prop["promises"][msg["sender"]] = None
        else:
            accept_num = tuple(msg["accept_num"])
            accept_val = tuple(msg["accept_val"])     # ("ADD", 19403)
            self.prop["promises"][msg["sender"]] = (accept_num, accept_val)

        if len(self.prop["promises"]) < PREPARE_QUORUM:
            return  # not enough yet, wait for more

        # ---- quorum reached: did anyone already accept a value here? ----
        best_num = None
        best_val = None
        for reply in self.prop["promises"].values():
            if reply is None:
                continue
            accept_num, accept_val = reply
            if best_num is None or accept_num > best_num:
                best_num = accept_num
                best_val = accept_val

        if best_val is not None:
            # Someone accepted a value at this index: we must finish THAT value,
            # not our own. Our own op loses this slot (and is not re-proposed).
            adopted_op, adopted_song = best_val
            if (adopted_op, adopted_song) != (self.prop["op"], self.prop["song"]):
                self.log(f"index {index}: adopting {adopted_op} {adopted_song} "
                         f"(accepted at {best_num}) instead of "
                         f"{self.prop['op']} {self.prop['song']}")
            self.prop["op"] = adopted_op
            self.prop["song"] = adopted_song
            self.start_accept()      # adopted values skip the vote
        else:
            self.start_vote()

    def start_vote(self):
        """Step 3 (vote). Count our own vote, broadcast VOTE_REQUEST,
        and start the 20 s timer."""
        index = self.prop["index"]
        ballot = self.prop["ballot"]
        op = self.prop["op"]
        song = self.prop["song"]

        self.prop["phase"] = "VOTE"   # from now on, late PROMISEs are ignored

        # Our own vote counts toward the 3 YES / 3 NO.
        if self.my_vote(op, song):
            self.prop["yes"].add(self.id)
        else:
            self.prop["no"].add(self.id)

        self.log(f"VOTE_REQUEST ballot={ballot} index={index} for {op} {song}")
        self.broadcast("VOTE_REQUEST", ballot=ballot, index=index, op=op, song=song)

        # If we don't have enough YES votes in VOTE_TIMEOUT seconds, give up.
        # The event remembers index+ballot so it can tell if it's stale.
        self.schedule(VOTE_TIMEOUT, {"type": "VOTE_TIMEOUT", "index": index, "ballot": ballot})

    def handle_vote_reply(self, msg: dict):
        """Step 3 (vote). Count YES/NO; YES quorum -> ACCEPT; NO quorum -> give up."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])

        # Ignore replies that aren't for the vote we're running right now.
        if self.prop is None:
            return
        if index != self.prop["index"] or ballot != self.prop["ballot"]:
            return
        if self.prop["phase"] != "VOTE":
            return

        if msg["vote"]:
            self.prop["yes"].add(msg["sender"])
        else:
            self.prop["no"].add(msg["sender"])

        if len(self.prop["yes"]) >= VOTE_YES_QUORUM:
            self.log(f"vote PASSED for {self.prop['op']} {self.prop['song']} "
                     f"(yes={sorted(self.prop['yes'])})")
            self.start_accept()
        elif len(self.prop["no"]) >= VOTE_NO_QUORUM:
            self.log(f"vote FAILED for {self.prop['op']} {self.prop['song']} "
                     f"(no={sorted(self.prop['no'])}); not proposing it")
            self.prop = None

    def handle_vote_timeout(self, msg: dict):
        """Step 3 (vote). If still voting on this same proposal, it fails."""
        # This event comes from self.schedule, not the network. It fires
        # 20 s after EVERY vote, even ones that already finished, so check
        # that it is about the vote that is still running.
        if self.prop is None:
            return
        if msg["index"] != self.prop["index"] or tuple(msg["ballot"]) != self.prop["ballot"]:
            return
        if self.prop["phase"] != "VOTE":
            return

        self.log(f"vote TIMED OUT for {self.prop['op']} {self.prop['song']} "
                 f"(yes={sorted(self.prop['yes'])}); not proposing it")
        self.prop = None

    def start_accept(self):
        """Step 4. Accept locally (if our promise allows it), broadcast ACCEPT."""
        index = self.prop["index"]
        ballot = self.prop["ballot"]
        op = self.prop["op"]
        song = self.prop["song"]

        self.prop["phase"] = "ACCEPT"

        if ballot >= self.get_promise(index):
            self.promise[index] = ballot
            self.accept_num[index] = ballot
            self.accept_val[index] = (op, song)
            self.prop["accepteds"].add(self.id)

        self.log(f"ACCEPT ballot={ballot} index={index} for {op} {song}")
        self.broadcast("ACCEPT", ballot=ballot, index=index, op=op, song=song)

    def handle_accepted(self, msg: dict):
        """Step 6. Count ACCEPTEDs; at ACCEPT_QUORUM commit and broadcast DECIDE."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])

        if self.prop is None:
            return
        if index != self.prop["index"] or ballot != self.prop["ballot"]:
            return
        if self.prop["phase"] != "ACCEPT":
            return

        self.prop["accepteds"].add(msg["sender"])

        if len(self.prop["accepteds"]) >= ACCEPT_QUORUM:
            op = self.prop["op"]
            song = self.prop["song"]
            self.commit(index, op, song)
            self.broadcast("DECIDE", ballot=ballot, index=index, op=op, song=song)
            self.prop = None

    # ---------------- acceptor side ----------------
    def handle_prepare(self, msg: dict):
        """Step 2. Reply PROMISE if this ballot is higher than what we've promised."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])

        if ballot <= self.get_promise(index):
            return  # already promised an equal or higher ballot: no reply

        self.promise[index] = ballot

        # Tell the proposer what we've already accepted at this index (if anything).
        if index in self.accept_num:
            accept_num = self.accept_num[index]
            accept_val = self.accept_val[index]
        else:
            accept_num = None
            accept_val = None

        self.send(msg["sender"], "PROMISE", ballot=ballot, index=index,
                  accept_num=accept_num, accept_val=accept_val)

    def handle_vote_request(self, msg: dict):
        """Step 3. Reply VOTE_REPLY with this student's opinion of the operation."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])
        op = msg["op"]
        song = msg["song"]

        my_vote = self.my_vote(op, song)   # True = YES, False = NO
        self.send(msg["sender"], "VOTE_REPLY", ballot=ballot, index=index,
                  op=op, song=song, vote=my_vote)

    def handle_accept(self, msg: dict):
        """Step 5. Accept and reply ACCEPTED unless we promised a higher ballot."""
        index = msg["index"]
        ballot = self.note_ballot(index, msg["ballot"])

        if ballot < self.get_promise(index):
            return  # promised a higher ballot: ignore

        self.promise[index] = ballot
        self.accept_num[index] = ballot
        self.accept_val[index] = (msg["op"], msg["song"])

        self.send(msg["sender"], "ACCEPTED", ballot=ballot, index=index,
                  op=msg["op"], song=msg["song"])

    # ---------------- learner side ----------------
    def handle_decide(self, msg: dict):
        """Commit the decided entry. If we were proposing at this index, we lost it."""
        index = msg["index"]
        self.note_ballot(index, msg["ballot"])
        self.commit(index, msg["op"], msg["song"])

        if self.prop is not None and self.prop["index"] == index:
            self.prop = None

        # A gap below this index means we missed some decisions.
        if self.state.applied < index:
            self.request_catchup()

    # ---------------- recovery / catch-up ----------------
    def request_catchup(self):
        """Ask everyone for decided entries from our first missing index on."""
        self.broadcast("CATCHUP_REQUEST", from_index=self.state.applied)

    def handle_resumed(self, msg: dict):
        """Called right after `make resume`: we may have missed decisions."""
        self.request_catchup()

    def handle_catchup_request(self, msg: dict):
        """Send back every decided entry at or after from_index."""
        entries = [[i, op, song] for i, (op, song) in self.state.decided.items()
                   if i >= msg["from_index"]]
        if entries:
            self.send(msg["sender"], "CATCHUP_REPLY", entries=entries)

    def handle_catchup_reply(self, msg: dict):
        """Commit the entries we were missing (duplicates are ignored)."""
        for index, op, song in msg["entries"]:
            self.commit(index, op, song)
