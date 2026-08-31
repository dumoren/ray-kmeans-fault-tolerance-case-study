from __future__ import annotations

import collections
import time

import ray


@ray.remote
def task_location(task_number: int) -> tuple[int, str]:
    time.sleep(1.0)
    return task_number, ray.util.get_node_ip_address()


def main() -> None:
    ray.init(address="auto")
    alive_nodes = [node for node in ray.nodes() if node["Alive"]]
    node_ips = sorted(node["NodeManagerAddress"] for node in alive_nodes)

    print(f"Ray version: {ray.__version__}")
    print(f"Active nodes ({len(node_ips)}): {node_ips}")
    print(f"Cluster resources: {ray.cluster_resources()}")

    if len(node_ips) != 2:
        raise RuntimeError(f"Expected exactly 2 active nodes, found {len(node_ips)}.")

    cpu_count = max(1, int(ray.cluster_resources().get("CPU", 1)))
    result_count = max(32, cpu_count * 4)
    results = ray.get([task_location.remote(index) for index in range(result_count)])
    counts = collections.Counter(ip for _, ip in results)
    print(f"Task placement: {dict(counts)}")

    missing = set(node_ips) - set(counts)
    if missing:
        raise RuntimeError(f"No task ran on node(s): {sorted(missing)}")

    print("PASS: both nodes are active and execute tasks.")


if __name__ == "__main__":
    main()
