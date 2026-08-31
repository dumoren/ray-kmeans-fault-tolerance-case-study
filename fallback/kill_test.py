from __future__ import annotations

import collections
import time

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@ray.remote(max_retries=5)
def recoverable_work(task_number: int, duration_seconds: float) -> tuple[int, str]:
    node_ip = ray.util.get_node_ip_address()
    print(f"task {task_number:02d} started on {node_ip}", flush=True)
    time.sleep(duration_seconds)
    return task_number, node_ip


@ray.remote
def identify_node() -> str:
    return ray.util.get_node_ip_address()


def main() -> None:
    ray.init(address="auto")
    driver_ip = ray.util.get_node_ip_address()
    alive_nodes = [node for node in ray.nodes() if node["Alive"]]
    workers = [
        node for node in alive_nodes if node["NodeManagerAddress"] != driver_ip
    ]

    if len(workers) != 1:
        raise RuntimeError(
            f"Expected one worker besides driver {driver_ip}, found {len(workers)}."
        )

    worker = workers[0]
    worker_ip = worker["NodeManagerAddress"]
    affinity = NodeAffinitySchedulingStrategy(node_id=worker["NodeID"], soft=True)

    placed_ip = ray.get(identify_node.options(scheduling_strategy=affinity).remote())
    if placed_ip != worker_ip:
        raise RuntimeError(
            f"Could not place the probe on worker {worker_ip}; it ran on {placed_ip}."
        )

    refs = [
        recoverable_work.options(scheduling_strategy=affinity).remote(index, 60.0)
        for index in range(8)
    ]
    time.sleep(3.0)
    print(f"\nREADY: kill the raylet on worker {worker_ip} now.", flush=True)
    print("Windows command: .\\scripts\\kill_worker.ps1", flush=True)

    started = time.perf_counter()
    results = ray.get(refs, timeout=180)
    recovery_seconds = time.perf_counter() - started
    counts = collections.Counter(ip for _, ip in results)

    print(f"Completed task locations: {dict(counts)}")
    print(f"Time after kill prompt: {recovery_seconds:.1f} seconds")
    if len(results) != 8 or driver_ip not in counts:
        raise RuntimeError("The fallback recovery criteria were not met.")
    print("PASS: all tasks completed after the worker node failed.")


if __name__ == "__main__":
    main()
