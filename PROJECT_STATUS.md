# Project status

Updated: 4 August 2026

## Complete

- Self-contained project structure and shared dependency list
- Deterministic synthetic dataset generator
- Sequential NumPy k-means baseline
- Distributed Ray k-means using object-store shard references
- Strict centroid and inertia correctness comparison
- Healthy two-node presentation command
- Retry-enabled worker-failure presentation command
- Retries-disabled expected-failure experiment
- Repeated dataset-size benchmark with medians and a runtime plot
- JSON result records and a two-dimensional cluster plot
- Mac and Windows setup, startup, firewall, failure, and stop scripts
- Previously proven synthetic recovery test preserved as a fallback
- Three deterministic unit tests
- Local Ray end-to-end correctness run
- Local execution of the failure-iteration scheduling and pause path

## Local verification result

The local Ray verification completed successfully on Windows with Ray 2.56.1,
Python 3.12.10, and NumPy 2.5.1. The sequential and Ray implementations
produced identical final centroids and inertia. The benchmark command also
completed successfully in single-node smoke-test mode.

Files named `benchmark_local_smoke` are implementation checks, not
presentation measurements.

## Required next gate

The following must be run with the Mac as head and Windows as worker:

1. `healthy` with two active nodes and task completion on both IP addresses.
2. `failure` with the eight failure-iteration tasks initially placed on
   Windows, the Windows raylet killed, and every lost task completed on Mac.
3. At least three consecutive successful recovery trials.
4. The full benchmark with one warm-up and five measured repetitions.

The presentation slides must use only the resulting two-node JSON records, not
the local smoke-test measurements.
