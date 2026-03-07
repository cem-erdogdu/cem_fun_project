class Node:
    def __init__(self, node_id):
        self.node_id = node_id
        self.network = None
        self.inbox = []
        self.crashed = False

    def crash(self):
        self.crashed = True

    def send(self, receiver_id, msg_type, payload=None):
        if self.crashed:
            return
        from network import Message
        if self.network:
            msg = Message(self.node_id, receiver_id, msg_type, payload)
            self.network.send(msg)

    def broadcast(self, msg_type, payload=None):
        if self.crashed:
            return
        if self.network:
            for nid in self.network.nodes:
                if nid != self.node_id:
                    self.send(nid, msg_type, payload)

    def receive(self, message):
        if self.crashed:
            return
        self.inbox.append(message)
        self.on_message(message)

    def on_message(self, message):
        pass

    def tick(self, current_tick):
        pass

    def __repr__(self):
        return f"Node({self.node_id})"