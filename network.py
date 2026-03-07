import random
from collections import defaultdict


class Message:
    def __init__(self, sender, receiver, msg_type, payload=None):
        self.sender = sender
        self.receiver = receiver
        self.msg_type = msg_type
        self.payload = payload or {}

    def __repr__(self):
        return f"Message({self.sender}->{self.receiver}: {self.msg_type})"


class Network:
    def __init__(self, latency=0):
        self.nodes = {}
        self.latency = latency
        self.partitions = []
        self.message_queue = []
        self.tick = 0
        self.event_log = []

    def add_node(self, node):
        self.nodes[node.node_id] = node
        node.network = self

    def send(self, message):
        deliver_at = self.tick + self.latency + random.randint(0, 1)
        self.message_queue.append((deliver_at, message))
        self.event_log.append({
            "tick": self.tick,
            "event": "message_sent",
            "sender": message.sender,
            "receiver": message.receiver,
            "type": message.msg_type,
        })

    def is_partitioned(self, sender, receiver):
        for group_a, group_b in self.partitions:
            if sender in group_a and receiver in group_b:
                return True
            if sender in group_b and receiver in group_a:
                return True
        return False

    def partition(self, group_a, group_b):
        self.partitions.append((set(group_a), set(group_b)))
        self.event_log.append({
            "tick": self.tick,
            "event": "partition",
            "group_a": list(group_a),
            "group_b": list(group_b),
        })

    def heal_partitions(self):
        self.partitions.clear()
        self.event_log.append({"tick": self.tick, "event": "partition_healed"})

    def step(self):
        self.tick += 1
        deliverable = []
        remaining = []
        for deliver_at, msg in self.message_queue:
            if deliver_at <= self.tick:
                deliverable.append(msg)
            else:
                remaining.append((deliver_at, msg))
        self.message_queue = remaining

        for msg in deliverable:
            if self.is_partitioned(msg.sender, msg.receiver):
                self.event_log.append({
                    "tick": self.tick,
                    "event": "message_dropped",
                    "sender": msg.sender,
                    "receiver": msg.receiver,
                    "type": msg.msg_type,
                })
                continue
            if msg.receiver in self.nodes:
                self.nodes[msg.receiver].receive(msg)

        for node in self.nodes.values():
            node.tick(self.tick)

    def run(self, ticks):
        for _ in range(ticks):
            self.step()