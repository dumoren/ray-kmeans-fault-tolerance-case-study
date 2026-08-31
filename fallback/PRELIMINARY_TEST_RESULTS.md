# Preliminary two-laptop recovery results

These results were collected on 28 July 2026 over an iPhone hotspot before the
k-means implementation was added.

## Configuration

- Mac head and driver: `172.20.10.5`, Python 3.12.3, Ray 2.56.1
- Windows worker: `172.20.10.2`, Python 3.12.10, Ray 2.56.1
- Cluster resources: 20 CPUs total
- Task placement check: 56 of 80 tasks on Windows and 24 of 80 on Mac

## Worker-failure trials

| Trial | Result | Tasks recovered on Mac | Time after kill prompt |
|---|---|---:|---:|
| 1 | Pass | 8 of 8 | 118.3 s |
| 2 | Pass | 8 of 8 | 110.4 s |
| 3 | Pass | 8 of 8 | 101.3 s |
| 4 | Pass | 8 of 8 | 120.1 s |
| 5 | Pass | 8 of 8 | 96.1 s |

Median recovery-test time was 110.4 seconds. The measurement includes Ray's
node-death detection and a 60-second retried task, so it is not direct detection
latency.

Use these files only as the emergency presentation fallback. The final slides
should use new measurements from `kmeans_demo.py` whenever those pass.
