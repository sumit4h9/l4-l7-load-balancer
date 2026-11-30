"""
Layer 7 (Application Layer) HTTP Reverse Proxy & Load Balancer
Provides URL-path routing, header rewriting (X-Forwarded-*), sticky sessions,
rate limiting, Prometheus /metrics exposition, and circuit breaker fallbacks.
"""

import asyncio
import logging
import time
import json
from typing import List, Tuple, Dict, Optional
from .algorithms import Backend, LoadBalancingAlgorithm, ConsistentHashRing
from .rate_limiter import RateLimiter
from .metrics import MetricsCollector

logger = logging.getLogger("loadbalancer.l7")


class Layer7LoadBalancer:
    def __init__(
        self,
        host: str,
        port: int,
        backends: List[Backend],
        algorithm: LoadBalancingAlgorithm,
        rate_limiter: RateLimiter,
        metrics: MetricsCollector,
        session_header: str = "X-Session-ID",
    ):
        self.host = host
        self.port = port
        self.backends = backends
        self.algorithm = algorithm
        self.rate_limiter = rate_limiter
        self.metrics = metrics
        self.session_header = session_header
        self._server = None

    async def _read_http_headers(self, reader: asyncio.StreamReader) -> Tuple[str, List[Tuple[str, str]], bytes]:
        """Reads the request line and headers until CRLF CRLF."""
        header_bytes = bytearray()
        while True:
            line = await reader.readline()
            if not line:
                break
            header_bytes.extend(line)
            if header_bytes.endswith(b"\r\n\r\n"):
                break
            if len(header_bytes) > 65536:
                raise ValueError("HTTP headers exceed 64KB limit")

        text = header_bytes.decode("latin1", errors="replace")
        lines = text.split("\r\n")
        if not lines or not lines[0]:
            return "", [], b""

        request_line = lines[0]
        headers = []
        for line in lines[1:]:
            if not line:
                continue
            if ":" in line:
                k, v = line.split(":", 1)
                headers.append((k.strip(), v.strip()))

        return request_line, headers, bytes(header_bytes)

    async def _send_response(
        self,
        writer: asyncio.StreamWriter,
        status_code: int,
        reason: str,
        headers: Dict[str, str],
        body: bytes = b"",
    ):
        headers_with_content = {
            "Server": "L7-Mesh-LoadBalancer/1.0",
            "Content-Length": str(len(body)),
            "Connection": "close",
            **headers,
        }
        res_lines = [f"HTTP/1.1 {status_code} {reason}"]
        for k, v in headers_with_content.items():
            res_lines.append(f"{k}: {v}")
        res_bytes = ("\r\n".join(res_lines) + "\r\n\r\n").encode("latin1") + body

        writer.write(res_bytes)
        await writer.drain()

    async def _handle_connection(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter):
        client_addr = client_writer.get_extra_info("peername")
        client_ip = client_addr[0] if client_addr else "127.0.0.1"

        try:
            request_line, headers, raw_headers = await asyncio.wait_for(
                self._read_http_headers(client_reader),
                timeout=10.0
            )
            if not request_line:
                client_writer.close()
                await client_writer.wait_closed()
                return

            parts = request_line.split(" ")
            if len(parts) < 2:
                await self._send_response(client_writer, 400, "Bad Request", {"Content-Type": "text/plain"}, b"400 Bad Request")
                return

            method, path = parts[0], parts[1]
            header_dict = {k.lower(): v for k, v in headers}

            # 1. Handle Built-in /metrics endpoint
            if path == "/metrics":
                metrics_data = self.metrics.generate_prometheus(self.backends).encode("utf-8")
                await self._send_response(
                    client_writer, 200, "OK",
                    {"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
                    metrics_data
                )
                return

            # 2. Handle Built-in /lb-status endpoint
            if path == "/lb-status":
                status_obj = {
                    "algorithm": self.algorithm.__class__.__name__,
                    "backends": [
                        {
                            "address": b.address,
                            "healthy": b.healthy,
                            "weight": b.weight,
                            "active_connections": b.active_connections,
                            "total_requests": b.total_requests,
                        }
                        for b in self.backends
                    ]
                }
                body = json.dumps(status_obj, indent=2).encode("utf-8")
                await self._send_response(client_writer, 200, "OK", {"Content-Type": "application/json"}, body)
                return

            # 3. Rate Limiting Check
            allowed, retry_after = await self.rate_limiter.is_allowed(client_ip)
            if not allowed:
                self.metrics.record_rate_limit()
                logger.warning(f"[Rate Limit] Rejected request from {client_ip}")
                await self._send_response(
                    client_writer, 429, "Too Many Requests",
                    {"Content-Type": "text/plain", "Retry-After": str(int(retry_after) + 1)},
                    b"429 Too Many Requests - Rate limit exceeded.\n"
                )
                return

            # 4. Routing key for consistent hashing or session sticky routing
            session_key = header_dict.get(self.session_header.lower(), client_ip)
            backend = self.algorithm.select(self.backends, client_key=session_key)

            if not backend:
                logger.error(f"[L7] No healthy backends available for request to {path}")
                await self._send_response(
                    client_writer, 503, "Service Unavailable",
                    {"Content-Type": "text/plain"},
                    b"503 Service Unavailable: No healthy upstream servers available.\n"
                )
                return

            # 5. Forward request to upstream backend with proxy headers
            start_time = time.monotonic()
            backend.active_connections += 1

            try:
                backend_reader, backend_writer = await asyncio.wait_for(
                    asyncio.open_connection(backend.host, backend.port),
                    timeout=5.0
                )

                # Reconstruct request headers with X-Forwarded-*
                forwarded_for = header_dict.get("x-forwarded-for")
                new_forwarded_for = f"{forwarded_for}, {client_ip}" if forwarded_for else client_ip

                modified_headers = [
                    request_line,
                    f"X-Forwarded-For: {new_forwarded_for}",
                    f"X-Forwarded-Proto: http",
                    f"X-Forwarded-Host: {header_dict.get('host', self.host)}",
                    f"X-Proxy-By: L7-Mesh-LoadBalancer",
                ]

                # Append original headers except connection overrides
                for k, v in headers:
                    if k.lower() not in ("x-forwarded-for", "x-forwarded-proto", "x-forwarded-host", "connection"):
                        modified_headers.append(f"{k}: {v}")
                modified_headers.append("Connection: close")

                upstream_request = ("\r\n".join(modified_headers) + "\r\n\r\n").encode("latin1")
                backend_writer.write(upstream_request)

                # Read request body if present (Content-Length)
                content_len = int(header_dict.get("content-length", 0))
                if content_len > 0:
                    body_data = await client_reader.readexactly(content_len)
                    backend_writer.write(body_data)

                await backend_writer.drain()

                # Stream response from backend to client
                status_code = 200
                first_chunk = True
                while not backend_reader.at_eof():
                    chunk = await backend_reader.read(65536)
                    if not chunk:
                        break
                    if first_chunk:
                        # Extract status code from status line for metrics
                        try:
                            line_end = chunk.find(b"\r\n")
                            if line_end != -1:
                                s_line = chunk[:line_end].decode("latin1", errors="replace")
                                s_parts = s_line.split(" ", 2)
                                if len(s_parts) >= 2 and s_parts[1].isdigit():
                                    status_code = int(s_parts[1])
                        except Exception:
                            pass
                        first_chunk = False

                    client_writer.write(chunk)
                    await client_writer.drain()

                backend_writer.close()
                await backend_writer.wait_closed()

                duration = time.monotonic() - start_time
                self.metrics.record_request(backend, duration, status_code)
                logger.info(f"[L7] {method} {path} -> {backend.address} [{status_code}] ({duration*1000:.1f}ms)")

            except Exception as e:
                logger.warning(f"[L7] Upstream communication failed with {backend.address}: {e}")
                await self._send_response(
                    client_writer, 502, "Bad Gateway",
                    {"Content-Type": "text/plain"},
                    b"502 Bad Gateway: Upstream connection failed.\n"
                )
            finally:
                backend.active_connections = max(0, backend.active_connections - 1)

        except asyncio.TimeoutError:
            pass
        except Exception as e:
            logger.debug(f"[L7] Connection handler exception: {e}")
        finally:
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
        logger.info(f"🚀 Layer 7 HTTP Reverse Proxy listening on http://{self.host}:{self.port}")

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            logger.info("Layer 7 Reverse Proxy stopped.")
