"""
Layer 4 (Transport Layer) TCP Stream Load Balancer
Performs high-performance bidirectional byte streaming between client and chosen upstream backend.
"""

import asyncio
import logging
import time
from typing import List
from .algorithms import Backend, LoadBalancingAlgorithm
from .metrics import MetricsCollector

logger = logging.getLogger("loadbalancer.l4")


class Layer4LoadBalancer:
    def __init__(
        self,
        host: str,
        port: int,
        backends: List[Backend],
        algorithm: LoadBalancingAlgorithm,
        metrics: MetricsCollector,
        buffer_size: int = 65536,
    ):
        self.host = host
        self.port = port
        self.backends = backends
        self.algorithm = algorithm
        self.metrics = metrics
        self.buffer_size = buffer_size
        self._server = None

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Continuously streams data from reader to writer until EOF or error."""
        try:
            while not reader.at_eof():
                data = await reader.read(self.buffer_size)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_connection(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter):
        client_addr = client_writer.get_extra_info("peername")
        client_ip = client_addr[0] if client_addr else "unknown"

        # Select upstream backend
        backend = self.algorithm.select(self.backends, client_key=client_ip)
        if not backend:
            logger.error(f"No healthy upstream backend available for L4 connection from {client_ip}")
            client_writer.close()
            await client_writer.wait_closed()
            return

        start_time = time.monotonic()
        backend.active_connections += 1

        try:
            # Connect to chosen backend
            backend_reader, backend_writer = await asyncio.wait_for(
                asyncio.open_connection(backend.host, backend.port),
                timeout=5.0
            )

            logger.info(f"[L4] Routed TCP conn {client_ip} -> {backend.address} (Active: {backend.active_connections})")

            # Bidirectional streaming
            await asyncio.gather(
                self._pipe(client_reader, backend_writer),
                self._pipe(backend_reader, client_writer),
                return_exceptions=True
            )
        except Exception as e:
            logger.warning(f"[L4] Upstream connection failure to {backend.address}: {e}")
        finally:
            backend.active_connections = max(0, backend.active_connections - 1)
            duration = time.monotonic() - start_time
            self.metrics.record_request(backend, duration)

            try:
                client_writer.close()
                await client_writer.wait_closed()
            except Exception:
                pass

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_connection,
            self.host,
            self.port,
            reuse_address=True
        )
        logger.info(f"🚀 Layer 4 TCP Load Balancer listening on {self.host}:{self.port}")

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            logger.info("Layer 4 Load Balancer stopped.")
