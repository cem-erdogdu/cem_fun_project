class ReliableBroadcast:
    def __init__(self, node, heartbeat_timeout=6):
        self.node = node
        self.seen = set()
        self.delivered = set()
        self.pending = {}
        self.last_heartbeat = {}
        self.alive_nodes = set()
        self.heartbeat_timeout = heartbeat_timeout

    def broadcast(self, msg_type, payload=None):
        payload = payload or {}
        msg_id = self.message_id(self.node.node_id, msg_type, payload)
        wrapped = {
            "rb_id": msg_id,
            "rb_sender": self.node.node_id,
            "rb_type": msg_type,
            "rb_payload": payload,
            "rb_acks": [self.node.node_id],
        }
        self._track_message(msg_id, wrapped)
        self._relay(wrapped)
        return self._maybe_deliver(msg_id)

    def on_message(self, message):
        payload = message.payload or {}
        if "rb_id" not in payload:
            return None
        rb_id = payload["rb_id"]
        if rb_id in self.delivered:
            return None

        incoming_acks = set(payload.get("rb_acks", []))
        incoming_acks.add(message.sender)
        incoming_acks.add(self.node.node_id)

        changed = self._track_message(rb_id, payload, incoming_acks)
        if changed:
            payload["rb_acks"] = sorted(self.pending[rb_id]["acks"])
            self._relay(payload)

        return self._maybe_deliver(rb_id)

    def record_heartbeat(self, sender_id, current_tick):
        self.last_heartbeat[sender_id] = current_tick
        self._ensure_alive_nodes()
        self.alive_nodes.add(sender_id)

    def tick(self, current_tick):
        self._ensure_alive_nodes()
        self._expire_heartbeats(current_tick)
        deliveries = []
        for msg_id in list(self.pending.keys()):
            if msg_id in self.delivered:
                continue
            delivery = self._maybe_deliver(msg_id)
            if delivery:
                deliveries.append(delivery)
        return deliveries

    def ack_count(self, msg_id):
        if msg_id not in self.pending:
            return 0
        alive = self._current_alive_nodes()
        return len(self.pending[msg_id]["acks"] & alive)

    def _relay(self, payload):
        if not self.node.network or self.node.crashed:
            return
        for nid in self.node.network.nodes:
            if nid != self.node.node_id:
                self.node.send(nid, "rb_relay", payload)

    def message_id(self, sender, msg_type, payload):
        return f"{sender}:{msg_type}:{self._payload_key(payload)}"

    def _payload_key(self, payload):
        if isinstance(payload, dict):
            return tuple(sorted(payload.items()))
        return payload

    def _track_message(self, msg_id, payload, incoming_acks=None):
        if msg_id not in self.pending:
            self.pending[msg_id] = {
                "sender": payload.get("rb_sender"),
                "type": payload.get("rb_type"),
                "payload": payload.get("rb_payload", {}),
                "acks": set(),
            }
        ack_set = self.pending[msg_id]["acks"]
        before = len(ack_set)
        if incoming_acks is not None:
            ack_set.update(incoming_acks)
        self.seen.add(msg_id)
        return len(ack_set) > before

    def _maybe_deliver(self, msg_id):
        if msg_id in self.delivered:
            return None
        if msg_id not in self.pending:
            return None
        if self._has_majority(msg_id):
            self.delivered.add(msg_id)
            self.seen.add(msg_id)
            message = self.pending[msg_id]
            return message["type"], message["payload"], message["sender"]
        return None

    def _has_majority(self, msg_id):
        alive = self._current_alive_nodes()
        majority = (len(alive) // 2) + 1 if alive else 1
        ack_count = len(self.pending[msg_id]["acks"] & alive)
        return ack_count >= majority

    def _current_alive_nodes(self):
        if self.alive_nodes:
            return set(self.alive_nodes)
        if self.node.network:
            return set(self.node.network.nodes.keys())
        return {self.node.node_id}

    def _ensure_alive_nodes(self):
        if not self.alive_nodes and self.node.network:
            self.alive_nodes = set(self.node.network.nodes.keys())
        self.alive_nodes.add(self.node.node_id)

    def _expire_heartbeats(self, current_tick):
        if not self.node.network:
            return
        for nid in list(self.alive_nodes):
            if nid == self.node.node_id:
                continue
            last_seen = self.last_heartbeat.get(nid)
            if last_seen is None:
                continue
            if current_tick - last_seen >= self.heartbeat_timeout:
                self.alive_nodes.discard(nid)
