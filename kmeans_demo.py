from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
import statistics
import sys
import time
from typing import Sequence

import numpy as np
import ray
from ray.exceptions import NodeDiedError, RayTaskError, WorkerCrashedError

from ray_kmeans.core import (
    KMeansConfig,
    KMeansRun,
    make_dataset_shards,
    make_initial_centroids,
    run_sequential_kmeans,
)
from ray_kmeans.ray_runner import (
    RayKMeansRun,
    cluster_snapshot,
    connect_ray,
    driver_node,
    put_shards,
    run_ray_kmeans,
    select_worker,
)
from ray_kmeans.reporting import save_benchmark_plot, save_cluster_plot, write_json


PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = PROJECT_DIR / "results"


def add_dataset_arguments(
    parser: argparse.ArgumentParser,
    *,
    default_points: int,
    default_shards: int,
) -> None:
    parser.add_argument("--points", type=int, default=default_points)
    parser.add_argument("--clusters", type=int, default=4)
    parser.add_argument("--dimensions", type=int, default=2)
    parser.add_argument("--shards", type=int, default=default_shards)
    parser.add_argument("--iterations", type=int, default=8)
    parser.add_argument("--tolerance", type=float, default=1e-4)
    parser.add_argument("--seed", type=int, default=7400)
    parser.add_argument("--cluster-std", type=float, default=0.85)


def add_ray_arguments(
    parser: argparse.ArgumentParser,
    *,
    default_address: str,
    default_required_nodes: int,
) -> None:
    parser.add_argument(
        "--address",
        default=default_address,
        help="Ray address, normally 'auto' for the two-laptop cluster or 'local' for testing.",
    )
    parser.add_argument("--local-cpus", type=int, default=None)
    parser.add_argument("--require-nodes", type=int, default=default_required_nodes)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=240.0)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)


def config_from_args(args: argparse.Namespace, *, points: int | None = None) -> KMeansConfig:
    return KMeansConfig(
        points=args.points if points is None else points,
        clusters=args.clusters,
        dimensions=args.dimensions,
        shards=args.shards,
        max_iterations=args.iterations,
        tolerance=args.tolerance,
        seed=args.seed,
        cluster_std=args.cluster_std,
    )


def print_cluster(nodes: Sequence[dict[str, object]]) -> None:
    alive = [node for node in nodes if node["alive"]]
    resources = ray.cluster_resources()
    print("\nCLUSTER")
    print(f"  Ray version: {ray.__version__}")
    print(f"  Active nodes: {len(alive)}")
    print(f"  Total CPUs: {resources.get('CPU', 0):g}")
    for node in alive:
        cpu_count = node["resources"].get("CPU", 0)  # type: ignore[union-attr]
        print(f"  - {node['ip']} ({cpu_count:g} CPUs)")


def require_cluster_size(nodes: Sequence[dict[str, object]], required: int) -> None:
    active = sum(1 for node in nodes if node["alive"])
    if active < required:
        raise RuntimeError(f"Expected at least {required} active Ray nodes, found {active}.")


def compare_runs(reference: KMeansRun, candidate: KMeansRun) -> tuple[float, float]:
    centroid_error = float(np.max(np.abs(reference.centroids - candidate.centroids)))
    inertia_error = abs(reference.final_inertia - candidate.final_inertia)
    inertia_scale = max(abs(reference.final_inertia), 1.0)
    relative_inertia_error = inertia_error / inertia_scale
    if centroid_error > 1e-5 or relative_inertia_error > 1e-8:
        raise RuntimeError(
            "Ray and sequential results do not match: "
            f"centroid error={centroid_error:.3e}, "
            f"relative inertia error={relative_inertia_error:.3e}."
        )
    return centroid_error, relative_inertia_error


def print_run_summary(run: KMeansRun) -> None:
    print(f"\n{run.implementation.upper()} RESULT")
    print(f"  Runtime: {run.elapsed_seconds:.3f} seconds")
    print(f"  Iterations: {run.iterations}")
    print(f"  Converged: {run.converged}")
    print(f"  Final inertia: {run.final_inertia:.3f}")
    print(f"  Task locations: {run.task_locations}")


def result_paths(output_dir: Path, name: str) -> tuple[Path, Path, Path]:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return (
        output_dir / f"{name}_{stamp}.json",
        output_dir / f"{name}_latest.json",
        output_dir / f"{name}_clusters.png",
    )


def save_run_bundle(
    name: str,
    output_dir: Path,
    config: KMeansConfig,
    shards: Sequence[np.ndarray],
    sequential: KMeansRun,
    distributed: RayKMeansRun,
    centroid_error: float,
    inertia_error: float,
) -> None:
    timestamped, latest, plot = result_paths(output_dir, name)
    payload = {
        "recorded_at": datetime.now().astimezone().isoformat(),
        "configuration": asdict(config),
        "correctness": {
            "max_absolute_centroid_error": centroid_error,
            "relative_inertia_error": inertia_error,
        },
        "sequential": sequential.to_dict(),
        "ray": distributed.to_dict(),
    }
    write_json(timestamped, payload)
    write_json(latest, payload)
    plotted = save_cluster_plot(
        plot,
        shards,
        distributed.centroids,
        title=f"Distributed k-means: {config.points:,} points",
        seed=config.seed,
    )
    print(f"  Results: {latest}")
    if plotted:
        print(f"  Plot: {plot}")


def prepare(config: KMeansConfig) -> tuple[list[np.ndarray], np.ndarray]:
    print(
        f"DATASET points={config.points:,} dimensions={config.dimensions} "
        f"clusters={config.clusters} shards={config.shards} seed={config.seed}"
    )
    shards, _ = make_dataset_shards(config)
    initial = make_initial_centroids(shards, config.clusters, config.seed)
    return shards, initial


def command_verify(args: argparse.Namespace) -> int:
    config = config_from_args(args)
    shards, initial = prepare(config)
    sequential = run_sequential_kmeans(
        shards,
        initial,
        config.max_iterations,
        config.tolerance,
    )
    print_run_summary(sequential)

    connect_ray(args.address, args.local_cpus, PROJECT_DIR)
    nodes = cluster_snapshot()
    print_cluster(nodes)
    require_cluster_size(nodes, args.require_nodes)
    distributed = run_ray_kmeans(
        put_shards(shards),
        initial,
        config.max_iterations,
        config.tolerance,
        max_retries=args.max_retries,
        get_timeout_seconds=args.timeout,
    )
    print_run_summary(distributed)
    centroid_error, inertia_error = compare_runs(sequential, distributed)
    save_run_bundle(
        "verification",
        args.output_dir,
        config,
        shards,
        sequential,
        distributed,
        centroid_error,
        inertia_error,
    )
    print("\nPASS: sequential and Ray k-means produced matching results.")
    return 0


def command_healthy(args: argparse.Namespace) -> int:
    config = config_from_args(args)
    shards, initial = prepare(config)
    sequential = run_sequential_kmeans(
        shards,
        initial,
        config.max_iterations,
        config.tolerance,
    )

    connect_ray(args.address, args.local_cpus, PROJECT_DIR)
    nodes = cluster_snapshot()
    print_cluster(nodes)
    require_cluster_size(nodes, args.require_nodes)
    distributed = run_ray_kmeans(
        put_shards(shards),
        initial,
        config.max_iterations,
        config.tolerance,
        max_retries=args.max_retries,
        task_delay_seconds=args.task_delay,
        get_timeout_seconds=args.timeout,
    )
    print_run_summary(sequential)
    print_run_summary(distributed)
    centroid_error, inertia_error = compare_runs(sequential, distributed)

    alive_ips = {str(node["ip"]) for node in nodes if node["alive"]}
    used_ips = set(distributed.task_locations)
    missing = alive_ips - used_ips
    if missing and not args.allow_missing_nodes:
        raise RuntimeError(
            f"No k-means task completed on active node(s) {sorted(missing)}. "
            "Increase --shards or use --allow-missing-nodes for a non-presentation run."
        )

    save_run_bundle(
        "healthy",
        args.output_dir,
        config,
        shards,
        sequential,
        distributed,
        centroid_error,
        inertia_error,
    )
    speedup = sequential.elapsed_seconds / distributed.elapsed_seconds
    print(f"  Observed speedup: {speedup:.3f}x")
    print("\nPASS: healthy Ray k-means completed with correct centroids.")
    return 0


def command_failure(args: argparse.Namespace) -> int:
    config = config_from_args(args)
    shards, initial = prepare(config)
    sequential = run_sequential_kmeans(
        shards,
        initial,
        config.max_iterations,
        config.tolerance,
        verbose=False,
    )

    connect_ray(args.address, args.local_cpus, PROJECT_DIR)
    before_nodes = cluster_snapshot()
    print_cluster(before_nodes)
    require_cluster_size(before_nodes, args.require_nodes)
    worker = select_worker(args.worker_ip)
    head = driver_node()
    head_ip = str(head["NodeManagerAddress"])

    def failure_hook(worker_ip: str) -> None:
        print("\n" + "=" * 72)
        print("FAILURE PHASE READY")
        print(
            f"{config.shards} retryable k-means partitions are running on {worker_ip}."
        )
        print("On the Windows worker, run: .\\scripts\\kill_worker.ps1")
        print("Then return to the Mac and press Enter.")
        print("=" * 72, flush=True)
        if args.auto_continue > 0:
            print(f"Automatically continuing in {args.auto_continue:.1f} seconds.")
            time.sleep(args.auto_continue)
            return
        try:
            input("Press Enter AFTER the Windows raylet has been killed... ")
        except EOFError:
            print("No interactive input was available; continuing immediately.")

    try:
        distributed = run_ray_kmeans(
            put_shards(shards),
            initial,
            config.max_iterations,
            config.tolerance,
            max_retries=args.max_retries,
            failure_iteration=args.failure_iteration,
            failure_worker=worker,
            failure_delay_seconds=args.failure_delay,
            failure_hook=failure_hook,
            get_timeout_seconds=args.timeout,
        )
    except (NodeDiedError, RayTaskError, WorkerCrashedError) as error:
        if not args.expect_task_failure:
            raise
        failure_record = {
            "recorded_at": datetime.now().astimezone().isoformat(),
            "configuration": asdict(config),
            "max_retries": args.max_retries,
            "worker_ip": str(worker["NodeManagerAddress"]),
            "exception_type": type(error).__name__,
            "exception_message": str(error),
            "nodes_before_failure": before_nodes,
        }
        output_path = args.output_dir / "failure_disabled_latest.json"
        write_json(output_path, failure_record)
        print(f"\nEXPECTED FAILURE: {type(error).__name__}: {error}")
        print(f"Results: {output_path}")
        print("PASS: disabling task retries caused the worker loss to fail the run.")
        return 0

    if args.expect_task_failure:
        raise RuntimeError(
            "The run recovered even though --expect-task-failure was supplied. "
            "Confirm that --max-retries 0 was also supplied and the worker was killed."
        )
    print_run_summary(sequential)
    print_run_summary(distributed)
    centroid_error, inertia_error = compare_runs(sequential, distributed)

    completion_locations = distributed.failure_completion_locations or {}
    if head_ip not in completion_locations:
        raise RuntimeError(
            "No failed-iteration task completed on the surviving head; "
            "worker-loss recovery was not demonstrated."
        )
    if str(worker["NodeManagerAddress"]) in completion_locations:
        raise RuntimeError(
            "Some failure-iteration tasks completed on the worker. Kill the worker "
            "sooner after the READY message or increase --failure-delay."
        )

    save_run_bundle(
        "failure",
        args.output_dir,
        config,
        shards,
        sequential,
        distributed,
        centroid_error,
        inertia_error,
    )
    print(f"  Failed-iteration completions: {completion_locations}")
    print(f"  Recovery wait: {distributed.failure_wait_seconds:.1f} seconds")
    print("\nPASS: k-means converged after the Windows worker failed.")
    return 0


def parse_sizes(value: str) -> list[int]:
    try:
        sizes = [int(part.strip()) for part in value.split(",") if part.strip()]
    except ValueError as error:
        raise argparse.ArgumentTypeError("sizes must be comma-separated integers") from error
    if not sizes or any(size < 1 for size in sizes):
        raise argparse.ArgumentTypeError("at least one positive size is required")
    return sizes


def command_benchmark(args: argparse.Namespace) -> int:
    connect_ray(args.address, args.local_cpus, PROJECT_DIR)
    nodes = cluster_snapshot()
    print_cluster(nodes)
    require_cluster_size(nodes, args.require_nodes)
    records: list[dict[str, object]] = []

    for point_count in args.sizes:
        config = config_from_args(args, points=point_count)
        shards, initial = prepare(config)
        shard_refs = put_shards(shards)

        for _ in range(args.warmups):
            run_sequential_kmeans(
                shards, initial, config.max_iterations, config.tolerance, verbose=False
            )
            run_ray_kmeans(
                shard_refs,
                initial,
                config.max_iterations,
                config.tolerance,
                max_retries=args.max_retries,
                get_timeout_seconds=args.timeout,
                verbose=False,
            )

        sequential_times: list[float] = []
        ray_times: list[float] = []
        latest_sequential: KMeansRun | None = None
        latest_ray: RayKMeansRun | None = None
        for repetition in range(1, args.repetitions + 1):
            latest_sequential = run_sequential_kmeans(
                shards, initial, config.max_iterations, config.tolerance, verbose=False
            )
            latest_ray = run_ray_kmeans(
                shard_refs,
                initial,
                config.max_iterations,
                config.tolerance,
                max_retries=args.max_retries,
                get_timeout_seconds=args.timeout,
                verbose=False,
            )
            compare_runs(latest_sequential, latest_ray)
            sequential_times.append(latest_sequential.elapsed_seconds)
            ray_times.append(latest_ray.elapsed_seconds)
            print(
                f"MEASURE points={point_count:,} repetition={repetition} "
                f"sequential={latest_sequential.elapsed_seconds:.3f}s "
                f"ray={latest_ray.elapsed_seconds:.3f}s"
            )

        assert latest_sequential is not None and latest_ray is not None
        sequential_median = statistics.median(sequential_times)
        ray_median = statistics.median(ray_times)
        record = {
            "points": point_count,
            "shards": config.shards,
            "sequential_seconds": sequential_times,
            "ray_seconds": ray_times,
            "sequential_median_seconds": sequential_median,
            "ray_median_seconds": ray_median,
            "speedup": sequential_median / ray_median,
            "task_locations": latest_ray.task_locations,
            "final_inertia": latest_ray.final_inertia,
        }
        records.append(record)
        print(
            f"SUMMARY points={point_count:,} speedup={record['speedup']:.3f}x "
            f"locations={latest_ray.task_locations}"
        )

    output_dir: Path = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "recorded_at": datetime.now().astimezone().isoformat(),
        "ray_version": ray.__version__,
        "nodes": nodes,
        "warmups": args.warmups,
        "repetitions": args.repetitions,
        "records": records,
    }
    write_json(output_dir / "benchmark_latest.json", payload)
    save_benchmark_plot(output_dir / "benchmark_runtime.png", records)
    print(f"\nResults: {output_dir / 'benchmark_latest.json'}")
    print(f"Plot: {output_dir / 'benchmark_runtime.png'}")
    print("PASS: benchmark completed and all Ray results matched the baseline.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sequential, distributed, and worker-failure k-means case study."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    verify = subparsers.add_parser("verify", help="Run a small local correctness test.")
    add_dataset_arguments(verify, default_points=40_000, default_shards=4)
    add_ray_arguments(verify, default_address="local", default_required_nodes=1)
    verify.set_defaults(handler=command_verify)

    healthy = subparsers.add_parser("healthy", help="Run the healthy two-node demo.")
    add_dataset_arguments(healthy, default_points=400_000, default_shards=24)
    add_ray_arguments(healthy, default_address="auto", default_required_nodes=2)
    healthy.add_argument("--task-delay", type=float, default=0.0)
    healthy.add_argument("--allow-missing-nodes", action="store_true")
    healthy.set_defaults(handler=command_healthy)

    failure = subparsers.add_parser("failure", help="Run the live worker-failure demo.")
    add_dataset_arguments(failure, default_points=400_000, default_shards=8)
    add_ray_arguments(failure, default_address="auto", default_required_nodes=2)
    failure.set_defaults(max_retries=5)
    failure.add_argument("--worker-ip", default=None)
    failure.add_argument("--failure-iteration", type=int, default=2)
    failure.add_argument("--failure-delay", type=float, default=15.0)
    failure.add_argument(
        "--expect-task-failure",
        action="store_true",
        help="Treat a task error as the expected result for the retries-disabled experiment.",
    )
    failure.add_argument(
        "--auto-continue",
        type=float,
        default=0.0,
        help="Skip interactive confirmation after this many seconds; use only for automation.",
    )
    failure.set_defaults(handler=command_failure)

    benchmark = subparsers.add_parser(
        "benchmark", help="Measure sequential and Ray runtimes over multiple data sizes."
    )
    add_dataset_arguments(benchmark, default_points=400_000, default_shards=20)
    add_ray_arguments(benchmark, default_address="auto", default_required_nodes=2)
    benchmark.add_argument(
        "--sizes",
        type=parse_sizes,
        default=parse_sizes("50000,200000,800000"),
    )
    benchmark.add_argument("--warmups", type=int, default=1)
    benchmark.add_argument("--repetitions", type=int, default=5)
    benchmark.set_defaults(handler=command_benchmark)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return int(args.handler(args))
    except KeyboardInterrupt:
        print("\nCancelled.", file=sys.stderr)
        return 130
    finally:
        if ray.is_initialized():
            ray.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())
