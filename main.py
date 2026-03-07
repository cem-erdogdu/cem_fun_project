from rich.console import Console
from rich.table import Table

from network import Network
from raft_node import RaftNode


console = Console()


def render_ack_state(nodes, msg_id, title):
    table = Table(title=title)
    table.add_column("Node ID", justify="right")
    table.add_column("Ack Count", justify="right")
    table.add_column("Delivered")
    table.add_column("Crashed")

    for node in nodes:
        ack_count = node.reliable_broadcast.ack_count(msg_id)
        delivered = msg_id in node.reliable_broadcast.delivered
        style = "white"
        if node.crashed:
            style = "red strike"

        table.add_row(
            str(node.node_id),
            str(ack_count),
            "yes" if delivered else "no",
            "yes" if node.crashed else "no",
            style=style,
        )

    console.print(table)


def run_majority_ack_demo(num_nodes=5, ticks=12):
    net = Network(latency=1)
    nodes = [RaftNode(i) for i in range(num_nodes)]
    for node in nodes:
        net.add_node(node)

    sender = nodes[0]
    payload = {"msg": "majority-ack"}
    msg_id = sender.reliable_broadcast.message_id(sender.node_id, "demo", payload)
    sender.reliable_broadcast.broadcast("demo", payload)

    net.step()
    nodes[2].crash()

    for _ in range(ticks):
        net.step()

    render_ack_state(nodes, msg_id, "Ack Counts Before Delivery")

    while not all(
        msg_id in node.reliable_broadcast.delivered
        for node in nodes
        if not node.crashed
    ):
        net.step()

    render_ack_state(nodes, msg_id, "Ack Counts After Delivery")


if __name__ == "__main__":
    run_majority_ack_demo()
