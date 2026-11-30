"""
Unit and integration tests for Load Balancer components.
"""

import pytest
import time
import asyncio
from src.algorithms import (
    Backend,
    RoundRobinAlgorithm,
    WeightedRoundRobinAlgorithm,
    LeastConnectionsAlgorithm,
    ConsistentHashRing,
)
from src.rate_limiter import TokenBucket, RateLimiter
from src.metrics import MetricsCollector


def test_round_robin():
    b1 = Backend("127.0.0.1", 8001)
    b2 = Backend("127.0.0.1", 8002)
    b3 = Backend("127.0.0.1", 8003)
    algo = RoundRobinAlgorithm()

    selected = [algo.select([b1, b2, b3]).port for _ in range(6)]
    assert selected == [8001, 8002, 8003, 8001, 8002, 8003]


def test_round_robin_unhealthy_skip():
    b1 = Backend("127.0.0.1", 8001, healthy=True)
    b2 = Backend("127.0.0.1", 8002, healthy=False)
    b3 = Backend("127.0.0.1", 8003, healthy=True)
    algo = RoundRobinAlgorithm()

    selected = [algo.select([b1, b2, b3]).port for _ in range(4)]
    assert 8002 not in selected
    assert selected == [8001, 8003, 8001, 8003]


def test_least_connections():
    b1 = Backend("127.0.0.1", 8001, active_connections=5)
    b2 = Backend("127.0.0.1", 8002, active_connections=1)
    b3 = Backend("127.0.0.1", 8003, active_connections=3)
    algo = LeastConnectionsAlgorithm()

    assert algo.select([b1, b2, b3]).port == 8002


def test_weighted_round_robin():
    b1 = Backend("127.0.0.1", 8001, weight=1)
    b2 = Backend("127.0.0.1", 8002, weight=3)
    algo = WeightedRoundRobinAlgorithm()

    selections = [algo.select([b1, b2]).port for _ in range(8)]
    assert selections.count(8002) == 6
    assert selections.count(8001) == 2


def test_consistent_hashing_sticky():
    b1 = Backend("127.0.0.1", 8001)
    b2 = Backend("127.0.0.1", 8002)
    b3 = Backend("127.0.0.1", 8003)
    ring = ConsistentHashRing(virtual_nodes=100)

    # Same client key must always resolve to the exact same backend
    target1 = ring.select([b1, b2, b3], client_key="client-session-123")
    target2 = ring.select([b1, b2, b3], client_key="client-session-123")
    assert target1.address == target2.address


def test_token_bucket():
    bucket = TokenBucket(capacity=5, refill_rate=10.0)
    # Consume 5 initial tokens
    for _ in range(5):
        allowed, rem, _ = bucket.consume(1)
        assert allowed is True

    # 6th should be rejected
    allowed, rem, retry_after = bucket.consume(1)
    assert allowed is False
    assert retry_after > 0


def test_async_rate_limiter():
    async def _run():
        limiter = RateLimiter(capacity=3, refill_rate=5.0)
        allowed1, _ = await limiter.is_allowed("192.168.1.100")
        allowed2, _ = await limiter.is_allowed("192.168.1.100")
        allowed3, _ = await limiter.is_allowed("192.168.1.100")
        allowed4, _ = await limiter.is_allowed("192.168.1.100")

        assert allowed1 and allowed2 and allowed3
        assert not allowed4

    asyncio.run(_run())


def test_metrics_prometheus_generation():
    collector = MetricsCollector()
    b1 = Backend("127.0.0.1", 8001)
    collector.record_request(b1, latency_sec=0.012)
    collector.record_rate_limit()

    output = collector.generate_prometheus([b1])
    assert "loadbalancer_requests_total 2" in output
    assert "loadbalancer_rate_limited_total 1" in output
    assert 'loadbalancer_backend_requests_total{backend="127.0.0.1:8001"} 1' in output
