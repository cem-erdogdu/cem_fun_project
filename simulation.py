from network import Network
from node import Node


def run_basic_simulation(num_nodes=5, ticks=20):
    net = Network(latency=1)

    nodes = [Node(i) for i in range(num_nodes)]
    for n in nodes:
        net.add_node(n)

    # Node 0 broadcasts a hello to all others
    nodes[0].broadcast("hello", {"from": 0})

    net.run(ticks)

    print(f"Simulation complete. Ticks: {net.tick}")
    print(f"Events logged: {len(net.event_log)}")
    for event in net.event_log:
        print(event)


if __name__ == "__main__":
    run_basic_simulation()