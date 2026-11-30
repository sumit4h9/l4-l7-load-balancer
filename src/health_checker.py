"""
Active Health Checker
Periodically sends TCP/HTTP probes to backends with hysteresis to prevent flapping.
"""

import asyncio
import logging
from typing import List
from .algorithms import Backend

logger = logging.getLogger("loadbalancer.health")


class HealthChecker:
    def __init__(
        self,
        backends: List[Backend],
        check_interval: float = 3.0,
        timeout: float = 1.5,
        healthy_threshold: int = 2,
        unhealthy_threshold: int = 3,
        path: str = "/health",
        use_http: bool = True,
    ):
        self.backends = backends
        self.check_interval = check_interval
        self.timeout = timeout
        self.healthy_threshold = healthy_threshold
        self.unhealthy_threshold = unhealthy_threshold
        self.path = path
        self.use_http = use_http
        self._running = False
        self._task: asyncio.Task = None

    async def _check_backend_tcp(self, backend: Backend) -> bool:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(backend.host, backend.port),
                timeout=self.timeout
            )
            writer.close()
            await writer.wait_closed()
            return True
        except Exception:
            return False

    async def _check_backend_http(self, backend: Backend) -> bool:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(backend.host, backend.port),
                timeout=self.timeout
            )
            req = (
                f"GET {self.path} HTTP/1.1\r\n"
                f"Host: {backend.host}:{backend.port}\r\n"
                f"User-Agent: L7-HealthChecker/1.0\r\n"
                f"Connection: close\r\n\r\n"
            )
            writer.write(req.encode("latin1"))
            await writer.drain()

            status_line = await asyncio.wait_for(reader.readline(), timeout=self.timeout)
            writer.close()
            await writer.wait_closed()

            line_str = status_line.decode("latin1", errors="replace")
            # HTTP/1.1 200 OK -> 2xx or 3xx counts as healthy
            if line_str.startswith("HTTP/"):
                parts = line_str.split(" ", 2)
                if len(parts) >= 2 and parts[1].isdigit():
                    code = int(parts[1])
                    return 200 <= code < 400
            return False
        except Exception:
            return False

    async def _probe_backend(self, backend: Backend):
        if self.use_http:
            success = await self._check_backend_http(backend)
        else:
            success = await self._check_backend_tcp(backend)

        if success:
            backend.success_count += 1
            backend.failure_count = 0
            if not backend.healthy and backend.success_count >= self.healthy_threshold:
                backend.healthy = True
                logger.info(f"🟢 Backend {backend.address} is now HEALTHY")
        else:
            backend.failure_count += 1
            backend.success_count = 0
            if backend.healthy and backend.failure_count >= self.unhealthy_threshold:
                backend.healthy = False
                logger.warning(
                    f"🔴 Backend {backend.address} marked UNHEALTHY (Failed {backend.failure_count} consecutive probes)"
                )

    async def _run_loop(self):
        while self._running:
            tasks = [self._probe_backend(b) for b in self.backends]
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(self.check_interval)

    def start(self):
        if not self._running:
            self._running = True
            self._task = asyncio.create_task(self._run_loop())

    def stop(self):
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
