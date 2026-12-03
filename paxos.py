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
        """Set up your per-node Paxos state.

        TODO: e.g. per log index: highest promised ballot, accept_num,
        accept_op; plus bookkeeping for proposals this node is running
        (promises / votes / accepteds collected so far).
        """
        pass

    # ---------------- proposer side ----------------
    def start_proposal(self, op: str, song: int):
        """Step 1. Local checks already passed (see Node.handle_propose).

        TODO: pick the smallest undecided log index, choose a ballot higher
        than any seen for it, and broadcast PREPARE.
        """
        self.log(f"TODO start_proposal({op} {song})")

    def handle_promise(self, msg: dict):
        """Step 3. TODO: count promises; once you have PREPARE_QUORUM, either
        adopt the highest-accept_num op you learned about, or start the vote."""
        pass

    def handle_vote_reply(self, msg: dict):
        """Step 3 (vote). TODO: count YES/NO; YES quorum -> ACCEPT; NO quorum -> give up."""
        pass

    def handle_vote_timeout(self, msg: dict):
        """Step 3 (vote). TODO: if still not enough YES votes, the proposal fails."""
        pass

    def handle_accepted(self, msg: dict):
        """Step 6. TODO: count ACCEPTEDs; at ACCEPT_QUORUM broadcast DECIDE (and commit locally)."""
        pass

    # ---------------- acceptor side ----------------
    def handle_prepare(self, msg: dict):
        """Step 2. TODO: reply PROMISE if this ballot is higher than what you've promised."""
        pass

    def handle_vote_request(self, msg: dict):
        """Step 3. TODO: reply VOTE_REPLY with self.my_vote(op, song)."""
        pass

    def handle_accept(self, msg: dict):
        """Step 5. TODO: accept and reply ACCEPTED unless you promised a higher ballot."""
        pass

    # ---------------- learner side ----------------
    def handle_decide(self, msg: dict):
        """TODO: self.commit(index, op, song). Also a good place to notice you're behind."""
        pass

    # ---------------- recovery / catch-up ----------------
    def handle_resumed(self, msg: dict):
        """Called on this node right after `make resume`.

        TODO: design your catch-up mechanism (e.g. ask peers for log
        entries you're missing). Add handle_<your_type> methods for any
        new message types it needs.
        """
        pass
