# this file is the paxos algo: prepare, promise, vote, accept, decide + catchup
from config import ACCEPT_QUORUM, PREPARE_QUORUM, TIMEOUT, VOTE_NO_QUORUM, VOTE_YES_QUORUM

NO_BALLOT = (0, 0)


class PaxosMixin:
    def init_paxos(self):
        # acceptor stuff, keyed by log index
        self.promised = {}
        self.accept_num = {}
        self.accept_op = {}
        self.max_seen = {}    # biggest ballot we've seen, used to pick our next ballot
        # the proposal we're running, None if we're not proposing
        self.prop = None

    # helpers
    def see(self, msg):
        # pull out index + ballot, and update max_seen
        i, b = msg["log_index"], tuple(msg["ballot_num"])
        self.max_seen[i] = max(self.max_seen.get(i, NO_BALLOT), b)
        return i, b

    def is_current(self, i, b, phase):
        # is this message for the proposal we're running right now
        p = self.prop
        if p is None:
            return False
        return (p["index"], p["ballot"], p["phase"]) == (i, b, phase)

    def enter(self, phase):
        # go to the next phase and restart the timeout
        p = self.prop
        p["phase"] = phase
        self.schedule(TIMEOUT, {
            "type": "TIMEOUT",
            "log_index": p["index"],
            "ballot_num": p["ballot"],
            "phase": phase,
        })

    def learn(self, i, operation):
        # commit it, and if we were proposing at this index we're done
        op, song = operation
        self.commit(i, op, song)
        if self.prop and self.prop["index"] == i:
            self.prop = None

    # step 1: prepare
    def start_proposal(self, op, song):
        if self.prop:
            self.log(f"busy with index {self.prop['index']}; ignoring {op} {song}")
            return
        i = self.state.next_undecided_index()
        # ballot is (counter, node id) so two nodes never pick the same one
        b = (self.max_seen.get(i, NO_BALLOT)[0] + 1, self.id)
        self.max_seen[i] = b
        self.promised[i] = b      # promise to ourselves

        # our own promise, counts toward the quorum
        if i in self.accept_num:
            mine = (self.accept_num[i], self.accept_op[i])
        else:
            mine = None

        self.prop = {
            "index": i,
            "ballot": b,
            "operation": (op, song),
            "promises": {self.id: mine},
            "yes": set(),
            "no": set(),
            "accepted": set(),
        }
        self.enter("PREPARE")
        self.broadcast("PREPARE", ballot_num=b, log_index=i)

    # step 2: promise
    def handle_prepare(self, msg):
        i, b = self.see(msg)
        if b <= self.promised.get(i, NO_BALLOT):
            return
        self.promised[i] = b
        self.send(msg["sender"], "PROMISE", ballot_num=b, log_index=i,
                  accept_num=self.accept_num.get(i), accept_op=self.accept_op.get(i))

    # step 3: count promises
    def handle_promise(self, msg):
        i, b = self.see(msg)
        if not self.is_current(i, b, "PREPARE"):
            return
        p = self.prop

        if msg["accept_num"] is None:
            p["promises"][msg["sender"]] = None
        else:
            p["promises"][msg["sender"]] = (tuple(msg["accept_num"]), tuple(msg["accept_op"]))

        if len(p["promises"]) < PREPARE_QUORUM:
            return

        # did anyone already accept something here
        accepted = []
        for a in p["promises"].values():
            if a is not None:
                accepted.append(a)

        if accepted:
            p["operation"] = max(accepted)[1]   # take the highest accept_num, no vote needed
            self.log(f"index {i}: adopting already-accepted {p['operation']}")
            self.start_accept()
        else:
            self.start_vote()

    # step 3: vote
    def start_vote(self):
        p = self.prop
        self.enter("VOTE")
        op, song = p["operation"]
        if self.my_vote(op, song):
            p["yes"].add(self.id)
        else:
            p["no"].add(self.id)
        self.broadcast("VOTE_REQUEST", ballot_num=p["ballot"], log_index=p["index"], O=p["operation"])

    def handle_vote_request(self, msg):
        i, b = self.see(msg)
        operation = tuple(msg["O"])
        op, song = operation
        self.send(msg["sender"], "VOTE_REPLY", ballot_num=b, log_index=i, O=operation,
                  vote=self.my_vote(op, song))

    def handle_vote_reply(self, msg):
        # 3 yes -> accept, 3 no -> give up
        i, b = self.see(msg)
        if not self.is_current(i, b, "VOTE"):
            return
        p = self.prop
        if msg["vote"]:
            p["yes"].add(msg["sender"])
        else:
            p["no"].add(msg["sender"])

        if len(p["yes"]) >= VOTE_YES_QUORUM:
            self.log(f"vote PASSED for {p['operation']} yes={sorted(p['yes'])}")
            self.start_accept()
        elif len(p["no"]) >= VOTE_NO_QUORUM:
            self.log(f"vote FAILED for {p['operation']} no={sorted(p['no'])}")
            self.prop = None

    # step 4: accept
    def start_accept(self):
        p = self.prop
        self.enter("ACCEPT")
        if self.accept(p["index"], p["ballot"], p["operation"]):
            p["accepted"].add(self.id)
        self.broadcast("ACCEPT", ballot_num=p["ballot"], log_index=p["index"], O=p["operation"])

    # step 5: accepted
    def accept(self, i, b, operation):
        if b < self.promised.get(i, NO_BALLOT):
            return False
        self.promised[i] = b
        self.accept_num[i] = b
        self.accept_op[i] = operation
        return True

    def handle_accept(self, msg):
        i, b = self.see(msg)
        operation = tuple(msg["O"])
        if self.accept(i, b, operation):
            self.send(msg["sender"], "ACCEPTED", ballot_num=b, log_index=i, O=operation)

    # step 6: decide
    def handle_accepted(self, msg):
        i, b = self.see(msg)
        if not self.is_current(i, b, "ACCEPT"):
            return
        p = self.prop
        p["accepted"].add(msg["sender"])
        if len(p["accepted"]) >= ACCEPT_QUORUM:
            operation = p["operation"]
            self.learn(i, operation)
            self.broadcast("DECIDE", ballot_num=b, log_index=i, O=operation)

    def handle_decide(self, msg):
        i, _ = self.see(msg)
        self.learn(i, tuple(msg["O"]))
        if self.state.applied < i:      # missed something below i
            self.request_catchup()

    # timeout, only does something if we're still stuck in that phase
    def handle_timeout(self, ev):
        if self.is_current(ev["log_index"], ev["ballot_num"], ev["phase"]):
            self.log(f"{ev['phase']} TIMED OUT for {self.prop['operation']}; giving up")
            self.prop = None

    # catchup
    def request_catchup(self):
        self.broadcast("CATCHUP_REQUEST", log_index=self.state.applied)

    def handle_resumed(self, ev):
        self.request_catchup()

    def handle_catchup_request(self, msg):
        entries = []
        for i, (op, song) in sorted(self.state.decided.items()):
            if i >= msg["log_index"]:
                entries.append([i, op, song])
        if entries:
            self.send(msg["sender"], "CATCHUP_REPLY", entries=entries)

    def handle_catchup_reply(self, msg):
        for i, op, song in msg["entries"]:
            self.learn(i, (op, song))
