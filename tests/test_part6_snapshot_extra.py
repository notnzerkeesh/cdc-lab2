from cluster import wait
from test_part6_snapshot import collect, transfer


def test_snapshot_immutable_after_transfer(nodes):
    a, b, c = nodes

    # Create a snapshot before transferring money
    sid = a.ok("POST", "/snapshot")["id"]

    # Wait until the snapshot is complete
    assert collect(nodes, sid) == (3000, 0)

    # Save the recorded state of every node
    before = [
        n.ok("GET", f"/snapshot/{sid}")
        for n in nodes
    ]

    # Transfer money after the snapshot is completed
    transfer(a, b, 25)

    # Wait until the transfer reaches node B
    wait(
        lambda: b.ok("GET", "/balance")["balance"] == 1025,
        "Node B receives the transfer"
    )

    # Verify that actual balances have changed
    assert a.ok("GET", "/balance")["balance"] == 975
    assert b.ok("GET", "/balance")["balance"] == 1025
    assert c.ok("GET", "/balance")["balance"] == 1000

    # Retrieve the previously completed snapshot
    after = [
        n.ok("GET", f"/snapshot/{sid}")
        for n in nodes
    ]

    # The snapshot must remain unchanged
    assert before == after
