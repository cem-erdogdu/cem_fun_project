import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from network import Network
from raft_node import RaftNode


def _run_ticks(net, ticks):
    for _ in range(ticks):
        net.step()


def _wait_for_leader(net, nodes, max_ticks=300):
    while net.tick < max_ticks:
        net.step()
        leaders = [node for node in nodes if node.state == "leader" and not node.crashed]
        if leaders:
            return leaders
    return []


def test_election_single_leader():
    net = Network(latency=0)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    leaders = _wait_for_leader(net, nodes)
    assert len(leaders) == 1


def test_leader_crash_triggers_new_leader():
    net = Network(latency=0)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    leaders = _wait_for_leader(net, nodes)
    assert len(leaders) == 1
    leader = leaders[0]
    leader_id = leader.node_id
    leader.crash()

    new_leaders = _wait_for_leader(net, nodes)
    assert len(new_leaders) == 1
    assert new_leaders[0].node_id != leader_id


def test_no_duplicate_delivery():
    net = Network(latency=0)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    sender = nodes[0]
    payload = {"msg": "dedupe"}
    sender.reliable_broadcast.broadcast("demo", payload)

    _run_ticks(net, 10)

    msg_id = f"{sender.node_id}:demo:{tuple(sorted(payload.items()))}"
    for node in nodes:
        assert msg_id in node.reliable_broadcast.delivered
        assert len(node.reliable_broadcast.delivered) == len(
            set(node.reliable_broadcast.delivered)
        )


def test_sender_crash_still_delivers():
    net = Network(latency=1)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    sender = nodes[0]
    payload = {"msg": "crash-broadcast"}
    sender.reliable_broadcast.broadcast("demo", payload)
    sender.crash()

    _run_ticks(net, 10)

    msg_id = f"{sender.node_id}:demo:{tuple(sorted(payload.items()))}"
    for node in nodes[1:]:
        assert msg_id in node.reliable_broadcast.delivered


def test_partition_minority_cannot_elect():
    net = Network(latency=0)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    _wait_for_leader(net, nodes)

    net.partition({0, 1}, {2, 3, 4})
    _run_ticks(net, 30)

    minority_leaders = [
        node for node in nodes if node.node_id in {0, 1} and node.state == "leader"
    ]
    assert len(minority_leaders) == 0


def test_partition_heal_re_elects_leader():
    net = Network(latency=0)
    nodes = [RaftNode(i) for i in range(5)]
    for node in nodes:
        net.add_node(node)

    _wait_for_leader(net, nodes)
    net.partition({0, 1}, {2, 3, 4})
    _run_ticks(net, 20)
    net.heal_partitions()

    leaders = _wait_for_leader(net, nodes)
    assert len(leaders) == 1
