from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
import time
from pathlib import Path
from typing import Any, Callable, Sequence

import numpy as np
from numpy.typing import NDArray
import ray
from ray.exceptions import GetTimeoutError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from .core import KMeansRun, PartialStats, combine_partials


FloatArray = NDArray[np.floating]


@ray.remote(num_cpus=0)
class TaskStartTracker:
    """Track failure-task placement before the operator stops the worker."""

    def __init__(self) -> None:
        self._started: dict[int, str] = {}

    def mark_started(self, shard_id: int, node_ip: str) -> None:
        self._started[int(shard_id)] = str(node_ip)

    def snapshot(self) -> dict[int, str]:
        return dict(self._started)


@ray.remote
def assignment_task(
    shard: FloatArray,
    centroids: FloatArray,
    shard_id: int,
    iteration: int,
    delay_seconds: float,
    delay_node_ip: str | None,
    start_tracker: Any | None,
) -> dict[str, object]:
    """Compute one k-means partial and expose placement in presentation logs."""

    from .core import assignment_statistics

    node_ip = ray.util.get_node_ip_address()
    try:
        attempt = int(ray.get_runtime_context().get_task_attempt_number())
    except (AttributeError, TypeError, ValueError):
        attempt = -1

    attempt_text = f" attempt={attempt}" if attempt >= 0 else ""
    print(
        f"TASK START iteration={iteration:02d} shard={shard_id:02d} "
        f"node={node_ip}{attempt_text}",
        flush=True,
    )
    if start_tracker is not None:
        ray.get(start_tracker.mark_started.remote(shard_id, node_ip))
    # Failure demos keep the first attempts alive on the selected worker long
    # enough for the operator to stop it. A retry on the surviving head should
    # compute immediately instead of repeating that artificial delay.
    if delay_seconds > 0 and (delay_node_ip is None or node_ip == delay_node_ip):
        time.sleep(delay_seconds)

    partial = assignment_statistics(shard, centroids)
    print(
        f"TASK DONE  iteration={iteration:02d} shard={shard_id:02d} "
        f"node={node_ip}{attempt_text}",
        flush=True,
    )
    return {
        "sums": partial.sums,
        "counts": partial.counts,
        "inertia": partial.inertia,
        "shard_id": shard_id,
        "node_ip": node_ip,
        "attempt": attempt,
        "elapsed_seconds": partial.elapsed_seconds,
    }


@dataclass
class RayKMeansRun(KMeansRun):
    node_inventory: list[dict[str, object]]
    failure_iteration: int | None = None
    failure_worker_ip: str | None = None
    failure_completion_locations: dict[str, int] | None = None
    failure_wait_seconds: float | None = None
    final_attempts: dict[int, int] | None = None

    def to_dict(self) -> dict[str, object]:
        result = asdict(self)
        result["centroids"] = self.centroids.tolist()
        result["final_inertia"] = self.final_inertia
        return result


def connect_ray(
    address: str,
    local_cpus: int | None = None,
    working_dir: Path | None = None,
) -> None:
    if ray.is_initialized():
        return
    runtime_env: dict[str, object] | None = None
    if working_dir is not None:
        runtime_env = {
            "working_dir": str(working_dir),
            "excludes": [
                "/.venv/",
                "/dashboard/",
                "/results/",
                "/recordings/",
                "**/__pycache__/",
            ],
        }

    if address == "local":
        options: dict[str, object] = {
            "include_dashboard": False,
            "ignore_reinit_error": True,
        }
        if local_cpus is not None:
            options["num_cpus"] = local_cpus
        if runtime_env is not None:
            options["runtime_env"] = runtime_env
        ray.init(**options)
    else:
        ray.init(address=address, runtime_env=runtime_env)


def cluster_snapshot() -> list[dict[str, object]]:
    nodes: list[dict[str, object]] = []
    for node in ray.nodes():
        nodes.append(
            {
                "node_id": node["NodeID"],
                "ip": node["NodeManagerAddress"],
                "alive": bool(node["Alive"]),
                "resources": {
                    key: value
                    for key, value in node.get("Resources", {}).items()
                    if key == "CPU" or key.startswith("node:")
                },
            }
        )
    return sorted(nodes, key=lambda item: (not bool(item["alive"]), str(item["ip"])))


def driver_node() -> dict[str, object]:
    driver_ip = ray.util.get_node_ip_address()
    matches = [
        node
        for node in ray.nodes()
        if node["Alive"] and node["NodeManagerAddress"] == driver_ip
    ]
    if len(matches) != 1:
        raise RuntimeError(f"Could not identify the driver node at {driver_ip}.")
    return matches[0]


def select_worker(worker_ip: str | None = None) -> dict[str, object]:
    head = driver_node()
    candidates = [
        node
        for node in ray.nodes()
        if node["Alive"] and node["NodeID"] != head["NodeID"]
    ]
    if worker_ip is not None:
        candidates = [node for node in candidates if node["NodeManagerAddress"] == worker_ip]
    if len(candidates) != 1:
        visible = [node["NodeManagerAddress"] for node in candidates]
        raise RuntimeError(
            "Failure mode requires exactly one selected worker besides the driver; "
            f"found {visible}. Use --worker-ip if the cluster has multiple workers."
        )
    return candidates[0]


def put_shards(shards: Sequence[FloatArray]) -> list[ray.ObjectRef]:
    """Place shards from the surviving driver so their owner remains alive."""

    return [ray.put(np.ascontiguousarray(shard, dtype=np.float32)) for shard in shards]


def _decode_partial(result: dict[str, object]) -> PartialStats:
    return PartialStats(
        sums=np.asarray(result["sums"], dtype=np.float64),
        counts=np.asarray(result["counts"], dtype=np.int64),
        inertia=float(result["inertia"]),
        shard_id=int(result["shard_id"]),
        node_ip=str(result["node_ip"]),
        attempt=int(result["attempt"]),
        elapsed_seconds=float(result["elapsed_seconds"]),
    )


def run_ray_kmeans(
    shard_refs: Sequence[ray.ObjectRef],
    initial_centroids: FloatArray,
    max_iterations: int,
    tolerance: float,
    *,
    max_retries: int = 3,
    task_delay_seconds: float = 0.0,
    failure_iteration: int | None = None,
    failure_worker: dict[str, object] | None = None,
    failure_delay_seconds: float = 15.0,
    failure_hook: Callable[[str], None] | None = None,
    get_timeout_seconds: float = 240.0,
    verbose: bool = True,
) -> RayKMeansRun:
    if failure_iteration is not None:
        if failure_iteration < 1 or failure_iteration > max_iterations:
            raise ValueError("failure_iteration must fall within the configured iterations")
        if failure_worker is None or failure_hook is None:
            raise ValueError("failure mode requires a worker and a failure hook")

    centroids = np.asarray(initial_centroids, dtype=np.float64).copy()
    inertia_history: list[float] = []
    shift_history: list[float] = []
    location_counts: Counter[str] = Counter()
    failure_locations: Counter[str] | None = None
    failure_wait_seconds: float | None = None
    final_attempts: dict[int, int] | None = None
    started = time.perf_counter()
    converged = False

    for iteration in range(1, max_iterations + 1):
        is_failure_iteration = iteration == failure_iteration
        options: dict[str, object] = {"max_retries": max_retries}
        delay = task_delay_seconds
        delay_node_ip: str | None = None
        start_tracker: Any | None = None

        if is_failure_iteration:
            assert failure_worker is not None
            options["scheduling_strategy"] = NodeAffinitySchedulingStrategy(
                node_id=str(failure_worker["NodeID"]),
                soft=True,
            )
            delay = failure_delay_seconds
            delay_node_ip = str(failure_worker["NodeManagerAddress"])
            head = driver_node()
            start_tracker = TaskStartTracker.options(
                scheduling_strategy=NodeAffinitySchedulingStrategy(
                    node_id=str(head["NodeID"]),
                    soft=False,
                )
            ).remote()

        refs = [
            assignment_task.options(**options).remote(
                shard_ref,
                centroids,
                shard_id,
                iteration,
                delay,
                delay_node_ip,
                start_tracker,
            )
            for shard_id, shard_ref in enumerate(shard_refs)
        ]

        wait_started: float | None = None
        if is_failure_iteration:
            assert failure_hook is not None
            assert start_tracker is not None
            worker_ip = str(failure_worker["NodeManagerAddress"])
            ready_timeout = max(1.0, min(45.0, failure_delay_seconds - 2.0))
            ready_deadline = time.monotonic() + ready_timeout
            task_starts: dict[int, str] = {}
            while time.monotonic() < ready_deadline:
                task_starts = ray.get(start_tracker.snapshot.remote())
                if len(task_starts) == len(refs):
                    break
                time.sleep(0.15)
            if len(task_starts) != len(refs):
                raise RuntimeError(
                    "Failure tasks did not all start before the safety timeout; "
                    f"started {len(task_starts)} of {len(refs)}. Keep both nodes alive, "
                    "increase the failure delay, and try the run again."
                )
            misplaced = {shard_id: ip for shard_id, ip in task_starts.items() if ip != worker_ip}
            if misplaced:
                raise RuntimeError(
                    "Failure tasks were not placed exclusively on the Windows worker: "
                    f"{misplaced}. Reset the two-node cluster and try again."
                )
            failure_hook(worker_ip)
            wait_started = time.perf_counter()

        try:
            raw_results = ray.get(refs, timeout=get_timeout_seconds)
        except GetTimeoutError as error:
            raise RuntimeError(
                f"Ray did not finish iteration {iteration} within "
                f"{get_timeout_seconds:.0f} seconds."
            ) from error

        partials = [_decode_partial(result) for result in raw_results]
        for partial in partials:
            location_counts[partial.node_ip] += 1

        if is_failure_iteration:
            failure_locations = Counter(partial.node_ip for partial in partials)
            final_attempts = {partial.shard_id: partial.attempt for partial in partials}
            assert wait_started is not None
            failure_wait_seconds = time.perf_counter() - wait_started

        next_centroids, inertia = combine_partials(partials, centroids)
        shift = float(np.linalg.norm(next_centroids - centroids, axis=1).max())
        inertia_history.append(inertia)
        shift_history.append(shift)
        centroids = next_centroids

        if verbose:
            iteration_locations = Counter(partial.node_ip for partial in partials)
            print(
                f"RAY iteration={iteration:02d} inertia={inertia:.3f} "
                f"shift={shift:.6f} locations={dict(iteration_locations)}",
                flush=True,
            )

        # Do not stop before the requested failure has actually been exercised.
        may_stop = failure_iteration is None or iteration >= failure_iteration
        if shift <= tolerance and may_stop:
            converged = True
            break

    return RayKMeansRun(
        implementation="ray",
        centroids=centroids,
        iterations=len(inertia_history),
        converged=converged,
        inertia_history=inertia_history,
        shift_history=shift_history,
        elapsed_seconds=time.perf_counter() - started,
        task_locations=dict(location_counts),
        node_inventory=cluster_snapshot(),
        failure_iteration=failure_iteration,
        failure_worker_ip=(
            str(failure_worker["NodeManagerAddress"]) if failure_worker is not None else None
        ),
        failure_completion_locations=(
            dict(failure_locations) if failure_locations is not None else None
        ),
        failure_wait_seconds=failure_wait_seconds,
        final_attempts=final_attempts,
    )
