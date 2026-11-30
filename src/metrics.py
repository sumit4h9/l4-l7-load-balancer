"""
Lightweight Prometheus Metrics Exporter
Exposes real-time traffic statistics, latency, and backend health status.
"""

import time
from typing import Dict, List
from .algorithms import Backend


class MetricsCollector:
    def __init__(self):
        self.total_requests = 0
        self.rejected_rate_limited = 0
        self.backend_requests: Dict[str, int] = {}
        self.backend_errors: Dict[str, int] = {}
        self.latency_sum_seconds: float = 0.0
        self.latency_count: int = 0

    def record_request(self, backend: Backend, latency_sec: float, status_code: int = 200):
        self.total_requests += 1
        addr = backend.address
        self.backend_requests[addr] = self.backend_requests.get(addr, 0) + 1
        backend.total_requests += 1

        self.latency_sum_seconds += latency_sec
        self.latency_count += 1

        if status_code >= 500:
            self.backend_errors[addr] = self.backend_errors.get(addr, 0) + 1

    def record_rate_limit(self):
        self.total_requests += 1
        self.rejected_rate_limited += 1

    def generate_prometheus(self, backends: List[Backend]) -> str:
        lines = [
            "# HELP loadbalancer_requests_total Total number of requests processed",
            "# TYPE loadbalancer_requests_total counter",
            f"loadbalancer_requests_total {self.total_requests}",
            "",
            "# HELP loadbalancer_rate_limited_total Total requests rejected by rate limiting",
            "# TYPE loadbalancer_rate_limited_total counter",
            f"loadbalancer_rate_limited_total {self.rejected_rate_limited}",
            "",
            "# HELP loadbalancer_backend_requests_total Requests routed to specific backends",
            "# TYPE loadbalancer_backend_requests_total counter",
        ]

        for b in backends:
            count = self.backend_requests.get(b.address, 0)
            lines.append(f'loadbalancer_backend_requests_total{{backend="{b.address}"}} {count}')

        lines.extend([
            "",
            "# HELP loadbalancer_backend_healthy Current health status of backends (1 = healthy, 0 = unhealthy)",
            "# TYPE loadbalancer_backend_healthy gauge",
        ])
        for b in backends:
            val = 1 if b.healthy else 0
            lines.append(f'loadbalancer_backend_healthy{{backend="{b.address}"}} {val}')

        lines.extend([
            "",
            "# HELP loadbalancer_active_connections Current active connections per backend",
            "# TYPE loadbalancer_active_connections gauge",
        ])
        for b in backends:
            lines.append(f'loadbalancer_active_connections{{backend="{b.address}"}} {b.active_connections}')

        avg_latency = (self.latency_sum_seconds / self.latency_count) if self.latency_count > 0 else 0.0
        lines.extend([
            "",
            "# HELP loadbalancer_latency_seconds_avg Average request processing latency in seconds",
            "# TYPE loadbalancer_latency_seconds_avg gauge",
            f"loadbalancer_latency_seconds_avg {avg_latency:.6f}",
        ])

        return "\n".join(lines) + "\n"
