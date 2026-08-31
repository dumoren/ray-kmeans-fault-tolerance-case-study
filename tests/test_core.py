from __future__ import annotations

import unittest
from itertools import permutations

import numpy as np

from ray_kmeans.core import (
    KMeansConfig,
    assignment_statistics,
    combine_partials,
    make_dataset_shards,
    make_initial_centroids,
    run_sequential_kmeans,
)


def center_set_error(actual: np.ndarray, expected: np.ndarray) -> float:
    return min(
        float(np.max(np.abs(actual[list(order)] - expected)))
        for order in permutations(range(actual.shape[0]))
    )


class CoreTests(unittest.TestCase):
    def test_dataset_is_deterministic_and_correctly_partitioned(self) -> None:
        config = KMeansConfig(points=10_003, shards=8, seed=19)
        first, first_centers = make_dataset_shards(config)
        second, second_centers = make_dataset_shards(config)

        self.assertEqual(sum(shard.shape[0] for shard in first), config.points)
        self.assertTrue(np.array_equal(first_centers, second_centers))
        for first_shard, second_shard in zip(first, second, strict=True):
            self.assertEqual(first_shard.dtype, np.float32)
            self.assertTrue(np.array_equal(first_shard, second_shard))

    def test_partial_aggregation_matches_whole_dataset(self) -> None:
        config = KMeansConfig(points=4_000, shards=5, seed=22)
        shards, _ = make_dataset_shards(config)
        centroids = make_initial_centroids(shards, config.clusters, config.seed)
        partials = [assignment_statistics(shard, centroids) for shard in shards]
        combined_centroids, combined_inertia = combine_partials(partials, centroids)

        whole = assignment_statistics(np.concatenate(shards, axis=0), centroids)
        whole_centroids, whole_inertia = combine_partials([whole], centroids)
        self.assertTrue(np.allclose(combined_centroids, whole_centroids, atol=1e-12))
        self.assertAlmostEqual(combined_inertia, whole_inertia, places=7)

    def test_sequential_kmeans_recovers_synthetic_centers(self) -> None:
        config = KMeansConfig(
            points=20_000,
            shards=4,
            seed=31,
            cluster_std=0.35,
            max_iterations=10,
            tolerance=1e-6,
        )
        shards, true_centers = make_dataset_shards(config)
        initial = make_initial_centroids(shards, config.clusters, config.seed)
        run = run_sequential_kmeans(
            shards,
            initial,
            config.max_iterations,
            config.tolerance,
            verbose=False,
        )

        error = center_set_error(run.centroids, true_centers)
        self.assertTrue(run.converged)
        self.assertLess(error, 0.05)
        self.assertTrue(
            all(
                later <= earlier + 1e-8
                for earlier, later in zip(
                    run.inertia_history, run.inertia_history[1:], strict=False
                )
            )
        )


if __name__ == "__main__":
    unittest.main()
