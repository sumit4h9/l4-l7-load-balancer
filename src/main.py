"""
Main Entry Point for L4/L7 Load Balancer
"""

import argparse
import asyncio
import logging
import signal
import sys
from .config import load_config
from .algorithms import (
    Backend,
    RoundRobinAlgorithm,
    WeightedRoundRobinAlgorithm,
    LeastConnectionsAlgorithm,
    ConsistentHashRing,
)
from .rate_limiter import RateLimiter
from .health_checker import HealthChecker
from .metrics import MetricsCollector
from .proxy_l4 import Layer4LoadBalancer
from .proxy_l7 import Layer7LoadBalancer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("loadbalancer")


def create_algorithm(algo_name: str):
    name = algo_name.lower().replace("-", "_")
    if name == "round_robin":
        return RoundRobinAlgorithm()
    elif name == "weighted_round_robin":
        return WeightedRoundRobinAlgorithm()
    elif name == "least_connections":
        return LeastConnectionsAlgorithm()
    elif name == "consistent_hashing":
        return ConsistentHashRing(virtual_nodes=100)
    else:
        logger.warning(f"Unknown algorithm '{algo_name}', defaulting to round_robin")
        return RoundRobinAlgorithm()


async def run_server(config_path: str = None, override_mode: str = None, override_algo: str = None):
    config = load_config(config_path)

    mode = override_mode or config.get("mode", "l7")
    algo_name = override_algo or config.get("algorithm", "round_robin")
    host = config.get("host", "0.0.0.0")
    port = config.get("port", 8080)

    # Initialize Backends
    backends = [
        Backend(
            host=b["host"],
            port=b["port"],
            weight=b.get("weight", 1),
            healthy=True
        )
        for b in config.get("backends", [])
    ]

    algorithm = create_algorithm(algo_name)
    metrics = MetricsCollector()

    # Rate Limiter
    rl_cfg = config.get("rate_limit", {})
    rate_limiter = RateLimiter(
        capacity=rl_cfg.get("capacity", 50),
        refill_rate=rl_cfg.get("refill_rate", 20.0),
        enabled=rl_cfg.get("enabled", True),
    )

    # Health Checker
    hc_cfg = config.get("health_check", {})
    health_checker = None
    if hc_cfg.get("enabled", True):
        health_checker = HealthChecker(
            backends=backends,
            check_interval=hc_cfg.get("interval_seconds", 3.0),
            timeout=hc_cfg.get("timeout_seconds", 1.5),
            healthy_threshold=hc_cfg.get("healthy_threshold", 2),
            unhealthy_threshold=hc_cfg.get("unhealthy_threshold", 3),
            path=hc_cfg.get("path", "/health"),
            use_http=(mode == "l7" and hc_cfg.get("use_http", True)),
        )
        health_checker.start()

    logger.info(f"Initialized {len(backends)} backends under algorithm [{algo_name.upper()}] in [{mode.upper()}] mode")

    if mode == "l4":
        balancer = Layer4LoadBalancer(
            host=host,
            port=port,
            backends=backends,
            algorithm=algorithm,
            metrics=metrics,
        )
    else:
        balancer = Layer7LoadBalancer(
            host=host,
            port=port,
            backends=backends,
            algorithm=algorithm,
            rate_limiter=rate_limiter,
            metrics=metrics,
        )

    await balancer.start()

    # Wait indefinitely
    stop_event = asyncio.Event()

    def _signal_handler():
        logger.info("Graceful shutdown signal received...")
        stop_event.set()

    # Support Ctrl+C cleanly
    loop = asyncio.get_running_loop()
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, _signal_handler)
    except NotImplementedError:
        # Windows does not support loop.add_signal_handler for all signals
        pass

    try:
        await stop_event.wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        logger.info("Shutting down load balancer...")
        if health_checker:
            health_checker.stop()
        await balancer.stop()


def main():
    parser = argparse.ArgumentParser(description="High-Performance L4/L7 Load Balancer")
    parser.add_argument("--config", "-c", type=str, default="config.yaml", help="Path to config.yaml")
    parser.add_argument("--mode", "-m", choices=["l4", "l7"], help="Override mode (l4 or l7)")
    parser.add_argument(
        "--algo", "-a",
        choices=["round_robin", "weighted_round_robin", "least_connections", "consistent_hashing"],
        help="Override load balancing algorithm"
    )
    args = parser.parse_args()

    try:
        asyncio.run(run_server(args.config, args.mode, args.algo))
    except KeyboardInterrupt:
        logger.info("Stopped by user.")


if __name__ == "__main__":
    main()
