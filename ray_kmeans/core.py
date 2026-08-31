from __future__ import annotations

from dataclasses import asdict, dataclass
import time
from typing import Iterable, Sequence

import numpy as np
from numpy.typing import NDArray


FloatArray = NDArray[np.floating]
IntArray = NDArray[np.integer]


@dataclass(frozen=True)
class KMeansConfig:
    """Configuration shared by the sequential and Ray implementations."""

    points: int = 400_000
    clusters: int = 4
    dimensions: int = 2
    shards: int = 8
    max_iterations: int = 8
    tolerance: float = 1e-4
    seed: int = 7400
    cluster_std: float = 0.85

    def validate(self) -> None:
        if self.points < self.clusters:
            raise ValueError("points must be at least as large as clusters")
        if self.clusters < 2:
            raise ValueError("clusters must be at least 2")
        if self.dimensions < 1:
            raise ValueError("dimensions must be at least 1")
        if self.shards < 1:
            raise ValueError("shards must be at least 1")
        if self.max_iterations < 1:
            raise ValueError("max_iterations must be at least 1")
        if self.tolerance < 0:
            raise ValueError("tolerance cannot be negative")
        if self.cluster_std <= 0:
            raise ValueError("cluster_std must be positive")


@dataclass
class PartialStats:
    sums: FloatArray
    counts: IntArray
    inertia: float
    shard_id: int = -1
    node_ip: str = "sequential"
    attempt: int = 0
    elapsed_seconds: float = 0.0


@dataclass
class KMeansRun:
    implementation: str
    centroids: FloatArray
    iterations: int
    converged: bool
    inertia_history: list[float]
    shift_history: list[float]
    elapsed_seconds: float
    task_locations: dict[str, int]

    @property
    def final_inertia(self) -> float:
        return self.inertia_history[-1]

    def to_dict(self) -> dict[str, object]:
        result = asdict(self)
        result["centroids"] = self.centroids.tolist()
        result["final_inertia"] = self.final_inertia
        return result


def _true_centers(config: KMeansConfig) -> FloatArray:
    """Create deterministic, well-separated centers for a synthetic dataset."""

    rng = np.random.default_rng(config.seed)
    if config.clusters == 4 and config.dimensions == 2:
        return np.asarray(
            [[-6.0, -6.0], [-6.0, 6.0], [6.0, -6.0], [6.0, 6.0]],
            dtype=np.float64,
        )

    directions = rng.normal(size=(config.clusters, config.dimensions))
    norms = np.linalg.norm(directions, axis=1, keepdims=True)
    norms[norms == 0.0] = 1.0
    radii = rng.uniform(6.0, 10.0, size=(config.clusters, 1))
    return (directions / norms) * radii


def make_dataset_shards(
    config: KMeansConfig,
) -> tuple[list[NDArray[np.float32]], FloatArray]:
    """Generate deterministic Gaussian clusters directly as independent shards."""

    config.validate()
    centers = _true_centers(config)
    quotient, remainder = divmod(config.points, config.shards)
    shards: list[NDArray[np.float32]] = []

    for shard_id in range(config.shards):
        shard_size = quotient + (1 if shard_id < remainder else 0)
        rng = np.random.default_rng(config.seed + 10_000 + shard_id)
        labels = rng.integers(0, config.clusters, size=shard_size)
        noise = rng.normal(
            loc=0.0,
            scale=config.cluster_std,
            size=(shard_size, config.dimensions),
        )
        points = centers[labels] + noise
        shards.append(np.ascontiguousarray(points, dtype=np.float32))

    return shards, centers


def make_initial_centroids(
    shards: Sequence[FloatArray],
    clusters: int,
    seed: int,
    sample_limit: int = 20_000,
) -> FloatArray:
    """Choose deterministic k-means++ centroids from a bounded data sample."""

    if not shards:
        raise ValueError("at least one shard is required")
    if clusters < 1:
        raise ValueError("clusters must be positive")

    per_shard = max(1, sample_limit // len(shards))
    sample = np.concatenate([shard[:per_shard] for shard in shards], axis=0)
    if sample.shape[0] < clusters:
        raise ValueError("sample contains fewer points than clusters")

    sample64 = np.asarray(sample, dtype=np.float64)
    rng = np.random.default_rng(seed + 20_000)
    chosen = [int(rng.integers(0, sample64.shape[0]))]
    closest_sq = np.sum((sample64 - sample64[chosen[0]]) ** 2, axis=1)

    while len(chosen) < clusters:
        total = float(closest_sq.sum())
        if total <= 0.0:
            candidate = int(rng.integers(0, sample64.shape[0]))
        else:
            candidate = int(rng.choice(sample64.shape[0], p=closest_sq / total))
        chosen.append(candidate)
        candidate_sq = np.sum((sample64 - sample64[candidate]) ** 2, axis=1)
        closest_sq = np.minimum(closest_sq, candidate_sq)

    return np.ascontiguousarray(sample64[chosen], dtype=np.float64)


def assignment_statistics(points: FloatArray, centroids: FloatArray) -> PartialStats:
    """Assign a shard and return only sums, counts, and its inertia."""

    started = time.perf_counter()
    points64 = np.asarray(points, dtype=np.float64)
    centers64 = np.asarray(centroids, dtype=np.float64)

    point_norms = np.einsum("ij,ij->i", points64, points64)[:, None]
    center_norms = np.einsum("ij,ij->i", centers64, centers64)[None, :]
    squared_distances = point_norms + center_norms - 2.0 * points64 @ centers64.T
    np.maximum(squared_distances, 0.0, out=squared_distances)
    labels = np.argmin(squared_distances, axis=1)

    cluster_count = centers64.shape[0]
    counts = np.bincount(labels, minlength=cluster_count).astype(np.int64)
    sums = np.zeros_like(centers64, dtype=np.float64)
    np.add.at(sums, labels, points64)
    inertia = float(squared_distances[np.arange(points64.shape[0]), labels].sum())

    return PartialStats(
        sums=sums,
        counts=counts,
        inertia=inertia,
        elapsed_seconds=time.perf_counter() - started,
    )


def combine_partials(
    partials: Iterable[PartialStats],
    previous_centroids: FloatArray,
) -> tuple[FloatArray, float]:
    partial_list = list(partials)
    if not partial_list:
        raise ValueError("at least one partial result is required")

    total_sums = np.sum([partial.sums for partial in partial_list], axis=0)
    total_counts = np.sum([partial.counts for partial in partial_list], axis=0)
    next_centroids = np.asarray(previous_centroids, dtype=np.float64).copy()
    nonempty = total_counts > 0
    next_centroids[nonempty] = total_sums[nonempty] / total_counts[nonempty, None]
    inertia = float(sum(partial.inertia for partial in partial_list))
    return next_centroids, inertia


def assign_labels(points: FloatArray, centroids: FloatArray) -> IntArray:
    points64 = np.asarray(points, dtype=np.float64)
    centers64 = np.asarray(centroids, dtype=np.float64)
    point_norms = np.einsum("ij,ij->i", points64, points64)[:, None]
    center_norms = np.einsum("ij,ij->i", centers64, centers64)[None, :]
    distances = point_norms + center_norms - 2.0 * points64 @ centers64.T
    return np.argmin(distances, axis=1)


def run_sequential_kmeans(
    shards: Sequence[FloatArray],
    initial_centroids: FloatArray,
    max_iterations: int,
    tolerance: float,
    verbose: bool = True,
) -> KMeansRun:
    """Run the same shard computation sequentially for a fair baseline."""

    centroids = np.asarray(initial_centroids, dtype=np.float64).copy()
    inertia_history: list[float] = []
    shift_history: list[float] = []
    started = time.perf_counter()
    converged = False

    for iteration in range(1, max_iterations + 1):
        partials = [assignment_statistics(shard, centroids) for shard in shards]
        next_centroids, inertia = combine_partials(partials, centroids)
        shift = float(np.linalg.norm(next_centroids - centroids, axis=1).max())
        inertia_history.append(inertia)
        shift_history.append(shift)
        centroids = next_centroids

        if verbose:
            print(
                f"SEQUENTIAL iteration={iteration:02d} "
                f"inertia={inertia:.3f} shift={shift:.6f}",
                flush=True,
            )
        if shift <= tolerance:
            converged = True
            break

    return KMeansRun(
        implementation="sequential",
        centroids=centroids,
        iterations=len(inertia_history),
        converged=converged,
        inertia_history=inertia_history,
        shift_history=shift_history,
        elapsed_seconds=time.perf_counter() - started,
        task_locations={"sequential": len(shards) * len(inertia_history)},
    )
