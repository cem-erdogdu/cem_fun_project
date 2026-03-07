import random

from node import Node
from reliable_broadcast import ReliableBroadcast


class RaftNode(Node):
    def __init__(
        self,
        node_id,
        election_timeout_range=(3, 6),
        heartbeat_interval=2,
    ):
        super().__init__(node_id)
        self.state = "follower"
        self.current_term = 0
        self.voted_for = None
        self.votes_received = set()
        self.last_heard_tick = 0
        self.election_timeout_range = election_timeout_range
        self.election_timeout = self._next_election_timeout()
        self.heartbeat_interval = heartbeat_interval
        self.last_heartbeat_tick = 0
        self.reliable_broadcast = ReliableBroadcast(self)
        self.delivered_messages = 0

    def _next_election_timeout(self):
        return random.randint(*self.election_timeout_range)

    def _reset_election_timer(self, current_tick):
        self.last_heard_tick = current_tick
        self.election_timeout = self._next_election_timeout()

    def _majority(self):
        if not self.network:
            return 1
        return (len(self.network.nodes) // 2) + 1

    def _become_follower(self, term, current_tick):
        self.state = "follower"
        self.current_term = term
        self.voted_for = None
        self.votes_received.clear()
        self._reset_election_timer(current_tick)

    def _become_leader(self, current_tick):
        self.state = "leader"
        self.last_heartbeat_tick = current_tick
        self.reliable_broadcast.broadcast("heartbeat", {"term": self.current_term})

    def _start_election(self, current_tick):
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}
        self._reset_election_timer(current_tick)
        self.reliable_broadcast.broadcast(
            "request_vote",
            {"term": self.current_term, "candidate_id": self.node_id},
        )

    def on_message(self, message):
        msg_type = message.msg_type
        payload = message.payload
        if msg_type == "rb_relay":
            decoded = self.reliable_broadcast.on_message(message)
            if decoded is None:
                return
            msg_type, payload, sender = decoded
            self.delivered_messages += 1
        if msg_type == "heartbeat":
            term = payload.get("term", 0)
            self.reliable_broadcast.record_heartbeat(message.sender, self.network.tick)
            if term >= self.current_term:
                if term > self.current_term or self.state != "follower":
                    self._become_follower(term, self.network.tick)
                else:
                    self._reset_election_timer(self.network.tick)
        elif msg_type == "request_vote":
            term = payload.get("term", 0)
            candidate_id = payload.get("candidate_id")
            if term > self.current_term:
                self._become_follower(term, self.network.tick)
            vote_granted = False
            if term == self.current_term and (
                self.voted_for in (None, candidate_id)
            ):
                vote_granted = True
                self.voted_for = candidate_id
                self._reset_election_timer(self.network.tick)
            self.send(
                message.sender,
                "vote_response",
                {"term": self.current_term, "vote_granted": vote_granted},
            )
        elif msg_type == "vote_response":
            if self.state != "candidate":
                return
            term = payload.get("term", 0)
            if term > self.current_term:
                self._become_follower(term, self.network.tick)
                return
            if term < self.current_term:
                return
            if payload.get("vote_granted"):
                self.votes_received.add(message.sender)
                if len(self.votes_received) >= self._majority():
                    self._become_leader(self.network.tick)

    def tick(self, current_tick):
        if self.crashed:
            return
        deliveries = self.reliable_broadcast.tick(current_tick)
        for _msg_type, _payload, _sender in deliveries:
            self.delivered_messages += 1
        if self.state == "leader":
            if current_tick - self.last_heartbeat_tick >= self.heartbeat_interval:
                self.last_heartbeat_tick = current_tick
                self.reliable_broadcast.broadcast(
                    "heartbeat", {"term": self.current_term}
                )
            return

        if current_tick - self.last_heard_tick >= self.election_timeout:
            self._start_election(current_tick)
