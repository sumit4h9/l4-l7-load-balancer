# ⚖️ High-Performance L4 / L7 Reverse Proxy & Load Balancer

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue?style=flat-square&logo=python&logoColor=white)](https://python.org)
[![OSI Layer](https://img.shields.io/badge/OSI-Layer%204%20%26%20Layer%207-orange?style=flat-square)](https://en.wikipedia.org/wiki/OSI_model)
[![Tests](https://img.shields.io/badge/Tests-8%20Passed-brightgreen?style=flat-square)](./tests/)

A production-grade, asynchronous Layer 4 (TCP Stream) and Layer 7 (HTTP Reverse Proxy) load balancer built from scratch in Python using `asyncio` non-blocking sockets.

---

## 🏗️ Architectural Topology

```text
                           Incoming Client Traffic
                                     │
                                     ▼
                 ┌───────────────────────────────────────┐
                 │    L7 / L4 Reverse Proxy (:8080)      │
                 │                                       │
                 │  ┌─────────────────────────────────┐  │
                 │  │ Token Bucket Rate Limiter       │  │
                 │  │ (Per-IP capacity & leak rate)   │  │
                 │  └────────────────┬────────────────┘  │
                 │                   │ (Allowed)         │
                 │  ┌────────────────▼────────────────┐  │
                 │  │ Balancing Algorithm Engine      │  │
                 │  │ ├─ Round-Robin & Weighted RR    │  │
                 │  │ ├─ Least Connections            │  │
                 │  │ └─ Consistent Hashing (Ketama)  │  │
                 │  └────────────────┬────────────────┘  │
                 │                   │                   │
                 │  ┌────────────────▼────────────────┐  │
                 │  │ Observability Exporter          │  │
                 │  │ ├─ Prometheus /metrics          │  │
                 │  │ └─ JSON Cluster /lb-status      │  │
                 │  └─────────────────────────────────┘  │
                 └───────────────────┬───────────────────┘
                                     │
             ┌───────────────────────┼───────────────────────┐
             │                       │                       │
             ▼                       ▼                       ▼
     ┌───────────────┐       ┌───────────────┐       ┌───────────────┐
     │ Backend Alpha │       │ Backend Beta  │       │ Backend Gamma │
     │   127.0.0.1   │       │   127.0.0.1   │       │   127.0.0.1   │
     │   Port 8001   │       │   Port 8002   │       │   Port 8003   │
     └───────────────┘       └───────────────┘       └───────────────┘
             ▲                       ▲                       ▲
             └───────────┬───────────┴───────────┬───────────┘
                         │ Active Health Probes  │
                         └───────────────────────┘
```

---

## 🌟 Core Engineering Features

### 1. Dual Operating Modes
- **Layer 7 Mode (HTTP Reverse Proxy)**:
  - Parses HTTP request lines and headers.
  - Injects proxy provenance headers: `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Proxy-By`.
  - Supports session affinity using `X-Session-ID` or client IP.
  - Exposes internal status and Prometheus telemetry directly on HTTP endpoints.
- **Layer 4 Mode (TCP Stream Proxy)**:
  - Non-blocking bidirectional streaming between client and chosen upstream backend.
  - Zero-copy buffer pipelines (`asyncio.gather`) handling arbitrary binary streams (e.g. database connections, raw sockets).

### 2. Balancing Algorithms
- **Round Robin**: Classical cyclical rotation across all healthy upstream backends.
- **Weighted Round Robin**: Smooth Nginx-style dynamic weight redistribution for heterogeneous server hardware.
- **Least Connections**: Tracks inflight TCP connections per server and dispatches new work to the least loaded node.
- **Consistent Hashing (Ketama Algorithm)**:
  - Builds a 32-bit virtual node ring space $[0, 2^{32} - 1]$ using MD5 digests.
  - Generates 100+ virtual replicas per backend, guaranteeing uniform distribution and minimal cache remapping when servers scale.

### 3. Resilience & Security
- **Token Bucket Rate Limiter**:
  - Implements the formal Token Bucket algorithm per client IP.
  - Allows bursts up to `capacity` while enforcing a strict refill rate (tokens/sec).
  - Returns `429 Too Many Requests` with dynamic `Retry-After` header when depleted.
- **Active Health Checking with Hysteresis**:
  - Background asynchronous probes pinging `/health` or TCP connect.
  - Hysteresis thresholds (`unhealthy_threshold = 3`, `healthy_threshold = 2`) prevent route flapping during intermittent network drops.

---

## 🚀 Quickstart

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Start the 3 Mock Upstream Servers
```bash
python demo_backends.py
```
*Listens on `127.0.0.1:8001`, `8002`, and `8003` with endpoints to simulate delays (`/chaos/delay?ms=200`) and failures (`/chaos/fail`).*

### 3. Launch the Load Balancer
```bash
# In L7 mode with Round-Robin:
python -m src.main --config config.yaml --mode l7 --algo round_robin

# Or in L4 TCP mode with Least-Connections:
python -m src.main --config config.yaml --mode l4 --algo least_connections
```

### 4. Run Traffic Verification Testbench
```bash
python traffic_generator.py
```

### 5. Inspect Prometheus Metrics & Status
- **Prometheus Metrics**: `curl http://127.0.0.1:8080/metrics`
- **Cluster Status**: `curl http://127.0.0.1:8080/lb-status`

---

## 🧪 Running Unit Tests
```bash
pytest tests -v
```
Output:
```text
tests/test_load_balancer.py::test_round_robin PASSED
tests/test_load_balancer.py::test_round_robin_unhealthy_skip PASSED
tests/test_load_balancer.py::test_least_connections PASSED
tests/test_load_balancer.py::test_weighted_round_robin PASSED
tests/test_load_balancer.py::test_consistent_hashing_sticky PASSED
tests/test_load_balancer.py::test_token_bucket PASSED
tests/test_load_balancer.py::test_async_rate_limiter PASSED
tests/test_load_balancer.py::test_metrics_prometheus_generation PASSED
```
