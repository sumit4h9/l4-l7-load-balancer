"""
Traffic Generator & Verification Script
Fires concurrent requests against the load balancer to demonstrate:
- Distribution across backends
- Sticky sessions with Consistent Hashing
- Rate limiting triggers
- Prometheus metric parsing
"""

import urllib.request
import urllib.error
import json
import time
import sys


def request_url(url: str, headers: dict = None) -> dict:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=3.0) as res:
            body = res.read().decode("utf-8")
            return {"status": res.status, "body": body}
    except urllib.error.HTTPError as e:
        return {"status": e.code, "body": e.read().decode("utf-8")}
    except Exception as e:
        return {"status": 0, "error": str(e)}


def test_round_robin():
    print("\n--- [Test 1: Traffic Distribution] ---")
    counts = {}
    for i in range(12):
        res = request_url("http://127.0.0.1:8080/api/items")
        if res.get("status") == 200:
            data = json.loads(res["body"])
            srv = data["server"]
            counts[srv] = counts.get(srv, 0) + 1
            print(f"Request #{i+1:02d} -> Routed to: {srv}")
        else:
            print(f"Request #{i+1:02d} -> Error: {res}")
        time.sleep(0.05)

    print("\nDistribution Summary:", counts)


def test_consistent_hashing():
    print("\n--- [Test 2: Consistent Hashing / Session Affinity] ---")
    sessions = ["user-alice-session", "user-bob-session", "user-carol-session"]
    for sess in sessions:
        servers = set()
        for _ in range(4):
            res = request_url("http://127.0.0.1:8080/profile", headers={"X-Session-ID": sess})
            if res.get("status") == 200:
                data = json.loads(res["body"])
                servers.add(data["server"])
        print(f"Session '{sess}' always routed to: {list(servers)} (Sticky: {len(servers) == 1})")


def test_rate_limiting():
    print("\n--- [Test 3: Rate Limiting Enforcement] ---")
    print("Sending rapid burst of 45 requests (Capacity is 30)...")
    accepted = 0
    rejected = 0
    for i in range(45):
        res = request_url("http://127.0.0.1:8080/fast-query")
        if res.get("status") == 200:
            accepted += 1
        elif res.get("status") == 429:
            rejected += 1

    print(f"Results: {accepted} Accepted (200 OK), {rejected} Throttled (429 Too Many Requests)")


def test_metrics():
    print("\n--- [Test 4: Prometheus /metrics Inspection] ---")
    res = request_url("http://127.0.0.1:8080/metrics")
    if res.get("status") == 200:
        print("Received Prometheus Metrics:\n")
        lines = [line for line in res["body"].split("\n") if line and not line.startswith("#")]
        for l in lines[:8]:
            print("  ", l)
    else:
        print("Failed to fetch /metrics:", res)


if __name__ == "__main__":
    print("Testing Load Balancer on http://127.0.0.1:8080...")
    try:
        test_round_robin()
        test_consistent_hashing()
        test_rate_limiting()
        test_metrics()
        print("\nAll verifications completed!")
    except ConnectionRefusedError:
        print("Error: Could not connect to load balancer on 127.0.0.1:8080.")
        print("Please ensure both 'demo_backends.py' and 'src/main.py' are running.")
