"""
Multi-Backend Mock Server
Runs 3 HTTP backends concurrently on ports 8001, 8002, 8003 with chaos simulation endpoints.
"""

import asyncio
import json
import logging
from typing import Dict

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s")
logger = logging.getLogger("demo_backends")

# Server state
SERVER_STATES = {
    8001: {"name": "Server-Alpha", "healthy": True, "delay_ms": 0, "requests": 0},
    8002: {"name": "Server-Beta", "healthy": True, "delay_ms": 0, "requests": 0},
    8003: {"name": "Server-Gamma", "healthy": True, "delay_ms": 0, "requests": 0},
}


async def handle_request(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, port: int):
    state = SERVER_STATES[port]
    try:
        # Read request line
        line = await reader.readline()
        if not line:
            writer.close()
            return
        req_line = line.decode("latin1").strip()
        parts = req_line.split(" ")
        method = parts[0] if parts else "GET"
        path = parts[1] if len(parts) > 1 else "/"

        # Read headers
        headers: Dict[str, str] = {}
        while True:
            hline = await reader.readline()
            if not hline or hline == b"\r\n":
                break
            text = hline.decode("latin1").strip()
            if ":" in text:
                k, v = text.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        # Check chaos endpoints
        if path == "/chaos/fail":
            state["healthy"] = False
            body = json.dumps({"status": "Backend manually set to FAILING"}).encode("utf-8")
            status = "200 OK"
        elif path == "/chaos/recover":
            state["healthy"] = True
            body = json.dumps({"status": "Backend manually RECOVERED"}).encode("utf-8")
            status = "200 OK"
        elif path.startswith("/chaos/delay"):
            # e.g. /chaos/delay?ms=300
            ms = 200
            if "ms=" in path:
                try:
                    ms = int(path.split("ms=")[1].split("&")[0])
                except Exception:
                    pass
            state["delay_ms"] = ms
            body = json.dumps({"status": f"Delay set to {ms}ms"}).encode("utf-8")
            status = "200 OK"
        elif path == "/health":
            if state["healthy"]:
                status = "200 OK"
                body = b'{"status": "UP"}'
            else:
                status = "500 Internal Server Error"
                body = b'{"status": "DOWN"}'
        else:
            state["requests"] += 1
            if not state["healthy"]:
                status = "500 Internal Server Error"
                body = json.dumps({"error": f"{state['name']} is simulated unhealthy"}).encode("utf-8")
            else:
                if state["delay_ms"] > 0:
                    await asyncio.sleep(state["delay_ms"] / 1000.0)

                status = "200 OK"
                res_payload = {
                    "server": state["name"],
                    "port": port,
                    "request_count": state["requests"],
                    "received_path": path,
                    "forwarded_for": headers.get("x-forwarded-for", "none"),
                    "proxy_header": headers.get("x-proxy-by", "none"),
                }
                body = json.dumps(res_payload, indent=2).encode("utf-8")

        response = (
            f"HTTP/1.1 {status}\r\n"
            f"Server: {state['name']}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("latin1") + body

        writer.write(response)
        await writer.drain()
    except Exception as e:
        logger.debug(f"[{port}] Handler error: {e}")
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def start_server_on_port(port: int):
    server = await asyncio.start_server(
        lambda r, w: handle_request(r, w, port),
        "127.0.0.1",
        port,
        reuse_address=True
    )
    logger.info(f"Mock Backend [{SERVER_STATES[port]['name']}] listening on http://127.0.0.1:{port}")
    async with server:
        await server.serve_forever()


async def main():
    logger.info("Starting 3 Mock Backend Servers...")
    await asyncio.gather(
        start_server_on_port(8001),
        start_server_on_port(8002),
        start_server_on_port(8003),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down mock backends.")
