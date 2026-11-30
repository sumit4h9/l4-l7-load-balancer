"""
Load Balancing Algorithms:
- Round Robin (with weights)
- Least Connections
- Consistent Hashing (Ketama-style virtual ring for session & cache affinity)
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
import hashlib
import bisect
from typing import List, Optional, Dict


@dataclass
class Backend:
    host: str
    port: int
    weight: int = 1
    healthy: bool = True
    active_connections: int = 0
    total_requests: int = 0
    failure_count: int = 0
    success_count: int = 0

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def __hash__(self):
        return hash(self.address)

    def __eq__(self, other):
        if isinstance(other, Backend):
            return self.address == other.address
        return False


class LoadBalancingAlgorithm(ABC):
    @abstractmethod
    def select(self, backends: List[Backend], client_key: Optional[str] = None) -> Optional[Backend]:
        """Select a healthy backend based on the algorithm."""
        pass


class RoundRobinAlgorithm(LoadBalancingAlgorithm):
    """Standard Round-Robin algorithm distributing requests cyclically."""

    def __init__(self):
        self._index = 0

    def select(self, backends: List[Backend], client_key: Optional[str] = None) -> Optional[Backend]:
        healthy_backends = [b for b in backends if b.healthy]
        if not healthy_backends:
            return None

        backend = healthy_backends[self._index % len(healthy_backends)]
        self._index = (self._index + 1) % len(healthy_backends)
        return backend


class WeightedRoundRobinAlgorithm(LoadBalancingAlgorithm):
    """
    Smooth Weighted Round-Robin algorithm (Nginx style).
    Distributes requests proportional to assigned backend weights.
    """

    def __init__(self):
        self._current_weights: Dict[str, int] = {}

    def select(self, backends: List[Backend], client_key: Optional[str] = None) -> Optional[Backend]:
        healthy_backends = [b for b in backends if b.healthy]
        if not healthy_backends:
            return None

        # Initialize current weights if new backends appear
        for b in healthy_backends:
            if b.address not in self._current_weights:
                self._current_weights[b.address] = 0

        total_weight = sum(b.weight for b in healthy_backends)
        best_backend = None
        best_weight = -float("inf")

        for b in healthy_backends:
            self._current_weights[b.address] += b.weight
            if self._current_weights[b.address] > best_weight:
                best_weight = self._current_weights[b.address]
                best_backend = b

        if best_backend:
            self._current_weights[best_backend.address] -= total_weight

        return best_backend


class LeastConnectionsAlgorithm(LoadBalancingAlgorithm):
    """
    Directs new traffic to the backend with the minimum active TCP/HTTP connections.
    Ideal for requests with varying processing times.
    """

    def select(self, backends: List[Backend], client_key: Optional[str] = None) -> Optional[Backend]:
        healthy_backends = [b for b in backends if b.healthy]
        if not healthy_backends:
            return None

        # Find backend with minimum active connections
        return min(healthy_backends, key=lambda b: (b.active_connections, b.total_requests))


class ConsistentHashRing(LoadBalancingAlgorithm):
    """
    Consistent Hashing ring with virtual nodes (Ketama approach).
    Guarantees deterministic routing for client sessions/keys while minimizing
    remapping when servers scale up or down.
    """

    def __init__(self, virtual_nodes: int = 150):
        self.virtual_nodes = virtual_nodes
        self.ring: Dict[int, Backend] = {}
        self.sorted_keys: List[int] = []
        self._last_backends_hash = ""

    def _hash(self, key: str) -> int:
        """MD5 32-bit hash value mapping to ring space [0, 2^32 - 1]."""
        return int(hashlib.md5(key.encode("utf-8")).hexdigest()[:8], 16)

    def _rebuild_ring(self, backends: List[Backend]):
        healthy_backends = [b for b in backends if b.healthy]
        current_hash = ",".join(sorted(b.address for b in healthy_backends))
        if current_hash == self._last_backends_hash:
            return

        self.ring.clear()
        self.sorted_keys.clear()

        for backend in healthy_backends:
            # Virtual nodes proportional to weight
            vnodes = self.virtual_nodes * max(1, backend.weight)
            for vnode_idx in range(vnodes):
                vnode_key = f"{backend.address}#vnode-{vnode_idx}"
                h = self._hash(vnode_key)
                self.ring[h] = backend
                self.sorted_keys.append(h)

        self.sorted_keys.sort()
        self._last_backends_hash = current_hash

    def select(self, backends: List[Backend], client_key: Optional[str] = None) -> Optional[Backend]:
        self._rebuild_ring(backends)
        if not self.sorted_keys:
            return None

        if not client_key:
            client_key = "default-anonymous-key"

        h = self._hash(client_key)
        # Binary search for the first node clockwise >= h
        idx = bisect.bisect_right(self.sorted_keys, h)
        if idx == len(self.sorted_keys):
            idx = 0

        target_hash = self.sorted_keys[idx]
        return self.ring[target_hash]
