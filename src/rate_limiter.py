"""
Token Bucket Rate Limiter
Prevents backend overloading and mitigates DoS by tracking client tokens per time window.
"""

import time
import asyncio
from typing import Dict, Tuple


class TokenBucket:
    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity
        self.refill_rate = refill_rate  # tokens per second
        self.tokens = float(capacity)
        self.last_update = time.monotonic()

    def consume(self, amount: int = 1) -> Tuple[bool, float, float]:
        """
        Attempts to consume tokens.
        Returns: (allowed, remaining_tokens, retry_after_seconds)
        """
        now = time.monotonic()
        elapsed = now - self.last_update
        self.last_update = now

        # Add newly generated tokens based on elapsed time
        self.tokens = min(float(self.capacity), self.tokens + elapsed * self.refill_rate)

        if self.tokens >= amount:
            self.tokens -= amount
            return True, self.tokens, 0.0

        missing = amount - self.tokens
        retry_after = missing / self.refill_rate if self.refill_rate > 0 else 1.0
        return False, self.tokens, retry_after


class RateLimiter:
    """Thread/async-safe container for per-IP token buckets."""

    def __init__(self, capacity: int = 100, refill_rate: float = 20.0, enabled: bool = True):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self.enabled = enabled
        self.buckets: Dict[str, TokenBucket] = {}
        self._lock = asyncio.Lock()

    async def is_allowed(self, client_ip: str) -> Tuple[bool, float]:
        if not self.enabled:
            return True, 0.0

        async with self._lock:
            if client_ip not in self.buckets:
                self.buckets[client_ip] = TokenBucket(self.capacity, self.refill_rate)

            allowed, _, retry_after = self.buckets[client_ip].consume(1)
            return allowed, retry_after

    async def cleanup_idle_buckets(self, max_idle_seconds: float = 300.0):
        """Periodically prune buckets that haven't been active to avoid memory growth."""
        now = time.monotonic()
        async with self._lock:
            idle_keys = [
                ip for ip, b in self.buckets.items()
                if (now - b.last_update) > max_idle_seconds
            ]
            for ip in idle_keys:
                del self.buckets[ip]
