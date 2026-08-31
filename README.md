# Distributed k-means with Ray

This folder contains the complete demonstration and experiment for the Ray case
study. It uses an M1 MacBook Pro as the Ray head and driver and a Windows MSI
laptop as the worker.

The implementation provides four commands:

- `verify`: small, single-machine correctness test.
- `healthy`: sequential baseline followed by healthy distributed k-means.
- `failure`: retryable k-means tasks are placed on Windows, the worker is
  stopped, and the tasks finish on the surviving Mac.
- `benchmark`: repeated sequential and Ray runs over several dataset sizes.

Every Ray result is compared with the sequential NumPy result. A command prints
`PASS` only when the final centroids and inertia agree within a strict tolerance.

## Presentation dashboard

The project includes the **Ray K-Means Control Center**, a local web dashboard
for presenting the healthy, recovery, and retries-disabled experiments. It
keeps the terminal-based Ray cluster startup and the proven Python commands,
while adding live topology, an event timeline, curated results, expandable raw
logs, validated settings, and automatic run history. The command-line benchmark
implementation remains available for offline experimentation but is not exposed
in the presentation dashboard.

Start the head and worker normally. Then, on the Mac head:

```bash
bash scripts/run_dashboard.sh
```

Open `http://127.0.0.1:8088`. The recovery and retries-disabled experiments
still require the presenter to run `./scripts/kill_worker.ps1` manually on the
Windows laptop. The dashboard detects the worker loss and continues without an
extra confirmation click.

The default dashboard addresses match the tested campus Wi-Fi configuration:

- Mac head: `10.20.123.149`
- Windows worker: `10.20.143.169`

Override them before starting the dashboard if the network changes:

```bash
export RAY_HEAD_IP="NEW_MAC_IP"
export RAY_WORKER_IP="NEW_WINDOWS_IP"
bash scripts/run_dashboard.sh
```

## Project layout

```text
ray_kmeans_case_study/
|-- kmeans_demo.py              Main command-line program
|-- dashboard/                  React and TypeScript control center
|-- dashboard_server.py         FastAPI server and dashboard entry point
|-- ray_kmeans/                 K-means, Ray execution, and reporting modules
|-- scripts/                    Setup, cluster startup, and failure scripts
|-- tests/                      Deterministic core tests
|-- results/                    JSON measurements and PNG plots
|-- fallback/                   Previously proven synthetic recovery test
|-- recordings/                Store the presentation fallback recording here
`-- requirements.txt           Shared Mac and Windows dependencies
```

## Software

Both laptops must use Python 3.12, Ray 2.56.1, and the same NumPy version. Ray is
configured to compare only the Python major/minor versions because the tested
machines use Python 3.12.3 and 3.12.10.

On the Mac:

```bash
cd ~/ray_kmeans_case_study
bash scripts/setup_mac.sh
```

On Windows, from PowerShell:

```powershell
cd "C:\path\to\ray_kmeans_case_study"
.\scripts\setup_windows.ps1
```

If the hotspot addresses change, run an Administrator PowerShell on Windows:

```powershell
.\scripts\configure_firewall.ps1 -MacIp "NEW_MAC_IP"
```

## Local verification

Run this before involving the second laptop:

```bash
source .venv/bin/activate
python kmeans_demo.py verify
```

For the unit tests:

```bash
python -m unittest discover -s tests -v
```

## Start the two-laptop cluster

Current tested hotspot addresses:

- Mac head: `172.20.10.5`
- Windows worker: `172.20.10.2`

Start a clean head on the Mac:

```bash
bash scripts/start_head.sh 172.20.10.5
```

Then join from Windows:

```powershell
.\scripts\start_worker.ps1 -HeadIp "172.20.10.5" -NodeIp "172.20.10.2"
```

## Healthy demonstration

Run on the Mac:

```bash
bash scripts/run_healthy.sh
```

The presentation configuration uses 24 shards so a 20-CPU cluster has work on
both nodes. The program records the sequential and Ray runtimes, verifies the
centroids, and writes `results/healthy_latest.json` and
`results/healthy_clusters.png`.

Do not describe the result as a speedup unless the measured speedup is above
1.0. For small workloads, Ray scheduling and network overhead can make the
distributed version slower, which is itself a valid performance result.

## Live worker-failure demonstration

Start a fresh head and worker before every failure trial. On the Mac:

```bash
bash scripts/run_failure.sh
```

The program completes the first iteration, places eight delayed assignment
tasks on the Windows worker, and prints `FAILURE PHASE READY`. At that prompt,
run this on Windows:

```powershell
.\scripts\kill_worker.ps1
```

Return to the Mac and press Enter. Ray should mark the worker dead and retry the
lost assignment tasks on the Mac. The run passes only when:

1. final centroids match the sequential baseline;
2. a failure-iteration task completes on the surviving head; and
3. no failure-iteration task completes on the killed worker.

The default 20-second task delay leaves enough time to kill the worker and makes
the retries visible. Increase it with `--failure-delay 30` if the tasks complete
before the worker is stopped.

To collect the planned retries-disabled comparison, restart both Ray nodes and
run:

```bash
python kmeans_demo.py failure --max-retries 0 --expect-task-failure
```

After the worker is killed, the command passes only if the Ray task fails and it
records the exception in `results/failure_disabled_latest.json`. Restart the
entire cluster again before the normal recovery demonstration.

## Communication-to-computation benchmark

After the healthy cluster is stable, run on the Mac:

```bash
python kmeans_demo.py benchmark \
  --sizes 50000,200000,800000 \
  --warmups 1 \
  --repetitions 5
```

Cluster startup and dataset generation are excluded from the recorded k-means
runtimes. The command creates:

- `results/benchmark_latest.json`
- `results/benchmark_runtime.png`

The benchmark must be completed before the results slide is finalized. Never
leave an unmeasured crossover value or placeholder on the slide.

## Presentation safeguards

- Keep the driver and all dataset ObjectRefs on the Mac, which survives the
  demonstration.
- Fail only the Windows raylet, not the hotspot or the Mac head.
- Free disk space on the Mac before testing. Ray previously warned that only
  about 10 GB was available and object spilling could fail.
- Run at least three consecutive successful failure trials.
- Record one complete successful run and store it in `recordings/`.
- If live recovery has not completed by the presentation cutoff, show the
  recording rather than debugging the cluster in front of the audience.

Mixed Windows/macOS multi-node Ray use remains experimental or untested. The
demonstration should state this limitation explicitly.

If the k-means recovery path is not stable by the final rehearsal, restart the
two-node cluster and run `bash scripts/run_fallback.sh`. That is the same
synthetic recovery experiment that previously passed five consecutive trials.
