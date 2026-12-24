"""The assignment strategies are the point of the rewrite, so they get the
most scrutiny: distribution shape, capacity limits and determinism."""

from __future__ import annotations

from collections import Counter

import pytest

from pybiogrid.assigners import (
    available_assigners,
    candidates,
    get_assigner,
    register_assigner,
    Assigner,
)
from pybiogrid.nodes import ComputingNode


def make_nodes(*slots):
    return [
        ComputingNode(host=f"n{i}", slots=n, workdir="/tmp", is_local=True, group_id=i)
        for i, n in enumerate(slots)
    ]


def deal(assigner, nodes, count, *, free_after_each=True):
    """Hand out ``count`` slices; slots are freed immediately unless told not to."""
    assigner.prepare(nodes, count)
    picks = []
    for _ in range(count):
        ready = candidates(nodes)
        assert ready, "no node had capacity"
        node = assigner.select(ready)
        node.acquire()
        picks.append(node.host)
        if free_after_each:
            node.release(ok=True)
    return picks


def test_even_assigner_is_round_robin():
    nodes = make_nodes(1, 2, 4)
    picks = deal(get_assigner("even"), nodes, 12)
    assert picks[:6] == ["n0", "n1", "n2", "n0", "n1", "n2"]
    assert Counter(picks) == {"n0": 4, "n1": 4, "n2": 4}


def test_even_assigner_equalises_counts_regardless_of_size():
    nodes = make_nodes(1, 8, 32)
    deal(get_assigner("even"), nodes, 300)
    counts = [node.assigned for node in nodes]
    assert max(counts) - min(counts) <= 1
    assert sum(counts) == 300


def test_even_assigner_waits_rather_than_over_feeding_a_big_node():
    """The fairness/utilization trade-off, made explicit.

    With slots 1/2/4 and nothing completing, strict evenness stops after each
    node has 2 slices: n2 has free slots left, but taking a third would put it
    two ahead of n0, so the assigner declines and the scheduler waits.
    """
    nodes = make_nodes(1, 2, 4)
    assigner = get_assigner("even")
    assigner.prepare(nodes, 7)
    placed = []
    for _ in range(7):
        node = assigner.select(candidates(nodes))
        if node is None:
            break
        node.acquire()
        placed.append(node.host)

    assert Counter(placed) == {"n0": 1, "n1": 2, "n2": 2}
    assert assigner.select(candidates(nodes)) is None  # deliberately idle
    assert nodes[2].free_slots == 2


def test_balanced_assigner_fills_every_slot():
    """Same cluster, no fairness cap: utilization wins, counts follow capacity."""
    nodes = make_nodes(1, 2, 4)
    picks = deal(get_assigner("balanced"), nodes, 7, free_after_each=False)
    assert Counter(picks) == {"n0": 1, "n1": 2, "n2": 4}
    for node in nodes:
        assert node.running == node.slots
    assert candidates(nodes) == []


def test_even_assigner_max_skew_relaxes_the_cap():
    nodes = make_nodes(1, 2, 4)
    assigner = get_assigner("even", max_skew=4)
    assigner.prepare(nodes, 7)
    placed = []
    for _ in range(7):
        node = assigner.select(candidates(nodes))
        if node is None:
            break
        node.acquire()
        placed.append(node.host)
    assert len(placed) == 7  # the whole cluster is used

    unlimited = get_assigner("even", max_skew=0)
    nodes2 = make_nodes(1, 2, 4)
    assert len(deal(unlimited, nodes2, 7, free_after_each=False)) == 7


def test_even_assigner_skips_disabled_nodes():
    nodes = make_nodes(2, 2)
    nodes[0].disable("network")
    picks = deal(get_assigner("even"), nodes, 6)
    assert set(picks) == {"n1"}


def test_weighted_assigner_is_proportional_to_slots():
    nodes = make_nodes(1, 3, 4)
    deal(get_assigner("weighted"), nodes, 80)
    counts = {node.host: node.assigned for node in nodes}
    assert counts == {"n0": 10, "n1": 30, "n2": 40}


def test_least_loaded_prefers_the_idlest_node():
    nodes = make_nodes(4, 4)
    nodes[0].running = 3  # 75% busy
    nodes[1].running = 1  # 25% busy
    assigner = get_assigner("least-loaded")
    assigner.prepare(nodes, 1)
    assert assigner.select(candidates(nodes)).host == "n1"


def test_random_assigner_is_reproducible_with_a_seed():
    first = deal(get_assigner("random", seed=7), make_nodes(2, 2, 2), 30)
    second = deal(get_assigner("random", seed=7), make_nodes(2, 2, 2), 30)
    assert first == second
    # ...and it actually spreads work around rather than sticking to one node.
    assert len(set(first)) == 3


def test_registry_lists_the_built_ins():
    assert set(available_assigners()) >= {
        "even", "balanced", "weighted", "least-loaded", "random"
    }


def test_custom_assigner_can_be_registered():
    class AlwaysFirst(Assigner):
        name = "always-first"
        description = "test double"

        def select(self, cands):
            return cands[0]

    register_assigner("always-first", AlwaysFirst)
    nodes = make_nodes(2, 2)
    assert set(deal(get_assigner("always-first"), nodes, 5)) == {"n0"}


def test_unknown_assigner_raises():
    with pytest.raises(ValueError, match="Unknown assigner"):
        get_assigner("magic")
