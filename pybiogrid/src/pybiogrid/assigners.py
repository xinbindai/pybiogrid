"""Task-assignment algorithms.

The scheduler asks an :class:`Assigner` which node should receive the next
slice.  Only nodes that are enabled *and* have a free worker slot are offered
as candidates, so an assigner never has to think about capacity -- it only
decides *which* of the ready nodes gets the work.

Add your own strategy with :func:`register_assigner`.

Fairness versus utilization
---------------------------

"Evenly assigned" and "keep every core busy" pull against each other, and it is
worth being explicit about which one you are buying.  A node with 4 slots
finishes work 4x faster than a node with 1 slot, so if you always feed whoever
is free, the big node ends up with 4x the slices -- even counts are gone.  If
instead you insist on even counts, the big node has to sit idle waiting its
turn -- utilization is gone.

``even`` takes the first position (exactly even counts, enforced by
``max_skew``), ``balanced`` and ``weighted`` take the second.  Pick ``even``
when a slice must be counted per host (licence seats, per-host quotas,
reproducible sharding); pick ``weighted`` when you just want the job done.

Built-in strategies
-------------------

``even`` (default)
    Strict round-robin: a node may only be handed a slice while its slice count
    is within ``max_skew`` (default 1) of the *least-loaded* node's count.  Slice
    counts therefore stay equal to within one for the whole run.  When the node
    whose turn it is has no free slot, the assigner returns ``None`` and the
    scheduler waits rather than handing the work to a node that is already
    ahead -- so a big node's extra slots stay idle.  Raise ``max_skew`` to trade
    fairness for utilization; ``max_skew=0`` means unlimited (see ``balanced``).
``balanced``
    Least-assigned-first with no fairness cap: always fills a free slot, and
    keeps counts as equal as capacity allows.  Utilization is full; the
    distribution drifts toward being proportional to node size under sustained
    load.  This is the pragmatic default if you do not need strict counts.
``weighted``
    Balances slices per *slot* instead of per node -- big nodes get
    proportionally more work by design.  Throughput-optimal when nodes differ a
    lot in size.
``least-loaded``
    Whichever candidate has the lowest fraction of busy slots, i.e. greedy
    "keep everyone equally busy" scheduling.
``random``
    The Java implementation's behaviour (it shuffled the thread list once).
    Kept for comparison and for shaking out ordering assumptions in tests.
"""

from __future__ import annotations

import abc
import random
from typing import Callable, Iterable, List, Optional, Sequence

from .nodes import ComputingNode


class Assigner(abc.ABC):
    """Chooses the node that runs the next slice."""

    name: str = ""
    description: str = ""

    def __init__(self, **options: object) -> None:
        self.options = options

    def prepare(self, nodes: Sequence[ComputingNode], total_slices: int) -> None:
        """Hook called once, after nodes are known and slices are counted."""

    @abc.abstractmethod
    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        """Pick one node from ``candidates`` (never empty), or ``None`` to wait."""

    def __repr__(self) -> str:  # pragma: no cover - cosmetic
        return f"<{type(self).__name__} {self.name}>"


class BalancedAssigner(Assigner):
    """Least-assigned-first; always fills a free slot (never stalls)."""

    name = "balanced"
    description = "least-assigned-first; full utilization, counts drift with size"

    def __init__(self, **options: object) -> None:
        super().__init__(**options)
        self._rank: dict[int, int] = {}
        self._nodes: List[ComputingNode] = []

    def prepare(self, nodes: Sequence[ComputingNode], total_slices: int) -> None:
        self._nodes = list(nodes)
        self._rank = {id(node): index for index, node in enumerate(nodes)}

    def _order(self, node: ComputingNode) -> int:
        return self._rank.get(id(node), 0)

    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        return min(candidates, key=lambda n: (n.assigned, self._order(n)))


class EvenAssigner(BalancedAssigner):
    """Strict round-robin: slice counts stay within ``max_skew`` of each other.

    The scheduler only ever offers nodes that have a free slot.  If none of
    those is still within the fairness window, this assigner returns ``None``
    and the scheduler waits for the lagging node instead of over-feeding a fast
    one -- that wait is the price of exactly even counts.
    """

    name = "even"
    description = "strict round-robin; equal slice count per node (may idle big nodes)"

    def __init__(self, max_skew: int = 1, **options: object) -> None:
        super().__init__(**options)
        #: How far ahead of the least-loaded node a node may run.
        #: 1 = exactly even; 0 or negative = unlimited (same as ``balanced``).
        self.max_skew = max_skew

    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        if self.max_skew <= 0:
            return super().select(candidates)
        enabled = [node for node in self._nodes if node.enabled] or list(candidates)
        floor = min(node.assigned for node in enabled)
        eligible = [
            node for node in candidates if node.assigned - floor < self.max_skew
        ]
        if not eligible:
            return None
        return min(eligible, key=lambda n: (n.assigned, self._order(n)))


class WeightedAssigner(BalancedAssigner):
    """Round-robin by slices *per slot* -- proportional to node size."""

    name = "weighted"
    description = "balance slices per slot, so bigger nodes get more work"

    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        return min(
            candidates,
            key=lambda n: (n.assigned / max(1, n.slots), self._order(n)),
        )


class LeastLoadedAssigner(BalancedAssigner):
    """Pick the node with the most idle capacity right now."""

    name = "least-loaded"
    description = "greedy: node with the lowest fraction of busy slots"

    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        return min(
            candidates,
            key=lambda n: (n.load, -n.free_slots, self._order(n)),
        )


class RandomAssigner(Assigner):
    """Uniformly random choice among the ready nodes (legacy behaviour)."""

    name = "random"
    description = "uniformly random among nodes with a free slot"

    def __init__(self, seed: Optional[int] = None, **options: object) -> None:
        super().__init__(**options)
        self._random = random.Random(seed)

    def select(self, candidates: Sequence[ComputingNode]) -> Optional[ComputingNode]:
        return self._random.choice(list(candidates))


_REGISTRY: dict[str, Callable[..., Assigner]] = {
    EvenAssigner.name: EvenAssigner,
    BalancedAssigner.name: BalancedAssigner,
    WeightedAssigner.name: WeightedAssigner,
    LeastLoadedAssigner.name: LeastLoadedAssigner,
    RandomAssigner.name: RandomAssigner,
}


def register_assigner(name: str, factory: Callable[..., Assigner]) -> None:
    """Register a custom assignment strategy under ``name``."""
    _REGISTRY[name] = factory


def available_assigners() -> List[str]:
    return sorted(_REGISTRY)


def describe_assigners() -> str:
    lines = []
    for name in available_assigners():
        instance = _REGISTRY[name]()
        lines.append(f"  {name:<13} {instance.description}")
    return "\n".join(lines)


def get_assigner(name: str, **options: object) -> Assigner:
    try:
        factory = _REGISTRY[name]
    except KeyError:
        raise ValueError(
            f"Unknown assigner {name!r}; available: {', '.join(available_assigners())}"
        ) from None
    return factory(**options)


def candidates(nodes: Iterable[ComputingNode]) -> List[ComputingNode]:
    """Nodes that are enabled and have at least one free slot."""
    return [node for node in nodes if node.enabled and node.free_slots > 0]
