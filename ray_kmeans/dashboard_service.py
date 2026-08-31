from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
import uuid
from typing import Any


RUN_TYPES = ("healthy", "recovery", "retries-disabled", "benchmark")

PRESETS: dict[str, dict[str, Any]] = {
    "healthy": {
        "points": 400_000,
        "clusters": 4,
        "shards": 24,
        "iterations": 8,
        "max_retries": 3,
        "timeout": 240,
    },
    "recovery": {
        "points": 400_000,
        "clusters": 4,
        "shards": 8,
        "iterations": 8,
        "failure_iteration": 2,
        "failure_delay": 15,
        "max_retries": 5,
        "timeout": 300,
    },
    "retries-disabled": {
        "points": 400_000,
        "clusters": 4,
        "shards": 8,
        "iterations": 8,
        "failure_iteration": 2,
        "failure_delay": 15,
        "max_retries": 0,
        "timeout": 300,
    },
    "benchmark": {
        "sizes": [50_000, 200_000, 800_000],
        "clusters": 4,
        "shards": 20,
        "iterations": 8,
        "warmups": 1,
        "repetitions": 5,
        "max_retries": 3,
        "timeout": 240,
    },
}


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def validate_settings(run_type: str, requested: dict[str, Any] | None) -> dict[str, Any]:
    if run_type not in RUN_TYPES:
        raise ValueError(f"Unknown experiment type: {run_type}")
    settings = dict(PRESETS[run_type])
    settings.update(requested or {})

    ranges = {
        "points": (10_000, 2_000_000),
        "clusters": (2, 12),
        "shards": (1, 64),
        "iterations": (1, 50),
        "max_retries": (0, 10),
        "failure_iteration": (1, 50),
        "failure_delay": (5, 90),
        "timeout": (30, 900),
        "warmups": (0, 5),
        "repetitions": (1, 10),
    }
    for key, (minimum, maximum) in ranges.items():
        if key not in settings:
            continue
        try:
            value = int(settings[key])
        except (TypeError, ValueError) as error:
            raise ValueError(f"{key} must be a whole number") from error
        if not minimum <= value <= maximum:
            raise ValueError(f"{key} must be between {minimum} and {maximum}")
        settings[key] = value

    if run_type == "retries-disabled":
        settings["max_retries"] = 0
    if run_type in {"recovery", "retries-disabled"}:
        if settings["failure_iteration"] > settings["iterations"]:
            raise ValueError("failure_iteration cannot exceed iterations")
    if run_type == "benchmark":
        sizes = settings.get("sizes")
        if not isinstance(sizes, list) or not 1 <= len(sizes) <= 5:
            raise ValueError("sizes must contain between one and five dataset sizes")
        normalized_sizes = []
        for size in sizes:
            value = int(size)
            if not 10_000 <= value <= 2_000_000:
                raise ValueError("benchmark sizes must be between 10,000 and 2,000,000")
            normalized_sizes.append(value)
        settings["sizes"] = normalized_sizes
    return settings


@dataclass
class DashboardEvent:
    sequence: int
    type: str
    timestamp: str
    message: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class RunState:
    id: str
    run_type: str
    status: str
    started_at: str
    settings: dict[str, Any]
    events: list[DashboardEvent] = field(default_factory=list)
    logs: list[str] = field(default_factory=list)
    result: dict[str, Any] | None = None
    finished_at: str | None = None
    exit_code: int | None = None
    process: subprocess.Popen[str] | None = field(default=None, repr=False)

    def public(self, include_events: bool = False) -> dict[str, Any]:
        payload = {
            "id": self.id,
            "run_type": self.run_type,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "settings": self.settings,
            "result": self.result,
            "log_count": len(self.logs),
            "logs": self.logs[-600:],
            "exit_code": self.exit_code,
        }
        if include_events:
            payload["events"] = [asdict(event) for event in self.events]
        return payload


class DashboardService:
    """Supervise the proven CLI demos and expose presentation-friendly state."""

    def __init__(self, project_dir: Path) -> None:
        self.project_dir = project_dir
        self.results_dir = project_dir / "results"
        self.dashboard_results_dir = self.results_dir / "dashboard_runs"
        self.dashboard_results_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._runs: dict[str, RunState] = {}
        self._active_id: str | None = None
        self._stop = threading.Event()
        self.demo_mode = os.getenv("RAY_DASHBOARD_DEMO_MODE") == "1"
        self._demo_worker_alive = True
        self._cluster: dict[str, Any] = self._offline_cluster()
        self._last_alive_ips: set[str] = set()
        self._monitor = threading.Thread(target=self._monitor_cluster, daemon=True)
        self._monitor.start()

    def _offline_cluster(self) -> dict[str, Any]:
        head_ip = os.getenv("RAY_HEAD_IP", "10.20.123.149")
        worker_ip = os.getenv("RAY_WORKER_IP", "10.20.143.169")
        return {
            "connected": False,
            "checked_at": now_iso(),
            "alive_count": 0,
            "total_cpus": 0,
            "required_nodes": 2,
            "nodes": [
                {"ip": head_ip, "name": "Mac head", "role": "head", "alive": False, "cpus": 0},
                {"ip": worker_ip, "name": "Windows worker", "role": "worker", "alive": False, "cpus": 0},
            ],
            "message": "Waiting for the Ray head and worker",
        }

    def cluster(self) -> dict[str, Any]:
        with self._lock:
            return json.loads(json.dumps(self._cluster))

    def _monitor_cluster(self) -> None:
        while not self._stop.is_set():
            if self.demo_mode:
                head_ip = os.getenv("RAY_HEAD_IP", "10.20.123.149")
                worker_ip = os.getenv("RAY_WORKER_IP", "10.20.143.169")
                worker_alive = self._demo_worker_alive
                snapshot = {
                    "connected": True,
                    "checked_at": now_iso(),
                    "alive_count": 2 if worker_alive else 1,
                    "total_cpus": 20 if worker_alive else 8,
                    "required_nodes": 2,
                    "nodes": [
                        {"ip": head_ip, "name": "Mac head", "role": "head", "alive": True, "cpus": 8},
                        {"ip": worker_ip, "name": "Windows worker", "role": "worker", "alive": worker_alive, "cpus": 12},
                    ],
                    "message": "Two-node Ray cluster ready" if worker_alive else "Ray cluster is missing a node",
                }
                self._accept_cluster_snapshot(snapshot)
                self._stop.wait(3)
                continue

            try:
                import ray

                if not ray.is_initialized():
                    ray.init(
                        address=os.getenv("RAY_ADDRESS", "auto"),
                        ignore_reinit_error=True,
                        logging_level="ERROR",
                    )
                raw_nodes = ray.nodes()
                head_ip = os.getenv("RAY_HEAD_IP", "10.20.123.149")
                worker_ip = os.getenv("RAY_WORKER_IP", "10.20.143.169")
                nodes = []
                known_ips = set()
                for raw in raw_nodes:
                    ip = str(raw.get("NodeManagerAddress", "unknown"))
                    known_ips.add(ip)
                    resources = raw.get("Resources", {})
                    role = "head" if ip == head_ip else "worker"
                    nodes.append(
                        {
                            "ip": ip,
                            "name": "Mac head" if role == "head" else "Windows worker",
                            "role": role,
                            "alive": bool(raw.get("Alive")),
                            "cpus": int(float(resources.get("CPU", 0))),
                        }
                    )
                for ip, role, name in (
                    (head_ip, "head", "Mac head"),
                    (worker_ip, "worker", "Windows worker"),
                ):
                    if ip not in known_ips:
                        nodes.append({"ip": ip, "name": name, "role": role, "alive": False, "cpus": 0})
                nodes.sort(key=lambda item: 0 if item["role"] == "head" else 1)
                alive = [node for node in nodes if node["alive"]]
                snapshot = {
                    "connected": True,
                    "checked_at": now_iso(),
                    "alive_count": len(alive),
                    "total_cpus": sum(int(node["cpus"]) for node in alive),
                    "required_nodes": 2,
                    "nodes": nodes,
                    "message": "Two-node Ray cluster ready" if len(alive) >= 2 else "Ray cluster is missing a node",
                }
                self._accept_cluster_snapshot(snapshot)
            except Exception as error:  # Ray may not be running yet.
                snapshot = self._offline_cluster()
                snapshot["message"] = f"Ray is not connected: {type(error).__name__}"
                self._accept_cluster_snapshot(snapshot)
            self._stop.wait(4)

    def _accept_cluster_snapshot(self, snapshot: dict[str, Any]) -> None:
        alive_ips = {node["ip"] for node in snapshot["nodes"] if node["alive"]}
        with self._lock:
            lost = self._last_alive_ips - alive_ips
            changed = alive_ips != self._last_alive_ips
            self._cluster = snapshot
            self._last_alive_ips = alive_ips
            active = self._runs.get(self._active_id or "")
            if active and active.status in {"queued", "running", "recovering", "waiting-for-failure"} and changed:
                self._emit_locked(active, "cluster_snapshot", snapshot["message"], snapshot)
                worker_lost = [ip for ip in lost if any(n["ip"] == ip and n["role"] == "worker" for n in snapshot["nodes"])]
                if worker_lost:
                    self._emit_locked(active, "worker_lost", "Windows worker heartbeat lost", {"ips": worker_lost})
                    self._emit_tasks_retrying_locked(active)

    def presets(self) -> dict[str, dict[str, Any]]:
        return json.loads(json.dumps(PRESETS))

    def current(self) -> dict[str, Any] | None:
        with self._lock:
            if not self._active_id:
                return None
            return self._runs[self._active_id].public(include_events=True)

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            if run_id in self._runs:
                return self._runs[run_id].public(include_events=True)
        stored = self.dashboard_results_dir / f"{run_id}.json"
        if stored.exists():
            return json.loads(stored.read_text(encoding="utf-8"))
        return self._history_detail(run_id)

    def events_after(self, run_id: str, sequence: int) -> tuple[list[dict[str, Any]], bool]:
        with self._lock:
            run = self._runs.get(run_id)
            if not run:
                return [], True
            events = [asdict(event) for event in run.events if event.sequence > sequence]
            done = run.status in {"completed", "failed", "aborted"}
            return events, done

    def start_run(self, run_type: str, requested: dict[str, Any] | None = None) -> dict[str, Any]:
        settings = validate_settings(run_type, requested)
        with self._lock:
            if not self.demo_mode and int(self._cluster.get("alive_count", 0)) < 2:
                raise RuntimeError("Start the Mac head and Windows worker before running an experiment")
            if self._active_id:
                active = self._runs[self._active_id]
                if active.status in {"queued", "running", "recovering", "waiting-for-failure"}:
                    raise RuntimeError("Another experiment is already running")
            run_id = f"{run_type}-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:5]}"
            run = RunState(
                id=run_id,
                run_type=run_type,
                status="queued",
                started_at=now_iso(),
                settings=settings,
            )
            self._runs[run_id] = run
            self._active_id = run_id
            self._emit_locked(run, "run_queued", f"{run_type.replace('-', ' ').title()} queued", {"settings": settings})
        target = self._simulate_run if self.demo_mode else self._run_process
        thread = threading.Thread(target=target, args=(run,), daemon=True)
        thread.start()
        return run.public(include_events=True)

    def _simulate_run(self, run: RunState) -> None:
        """Exercise the web state machine during UI QA; never used by normal launches."""

        with self._lock:
            run.status = "running"
            run.logs.append("DASHBOARD QA: experiment process started")
            self._emit_locked(run, "run_started", "Experiment process started")
        time.sleep(0.25)
        with self._lock:
            run.logs.append(
                f"DATASET points={run.settings.get('points', 800_000):,} "
                f"clusters={run.settings.get('clusters', 4)} shards={run.settings.get('shards', 8)}"
            )
            run.logs.append("TASK START iteration=01 shard=00 node=10.20.143.169 attempt=0")
            self._emit_locked(
                run,
                "dataset_ready",
                f"Dataset prepared: {run.settings.get('points', 800_000):,} points across {run.settings.get('shards', 8)} shards",
            )
            self._emit_locked(run, "task_started", "Tasks distributed across both nodes", {"node_ip": "10.20.143.169"})
        if run.run_type in {"recovery", "retries-disabled"}:
            time.sleep(0.35)
            with self._lock:
                run.status = "waiting-for-failure"
                self._emit_locked(run, "failure_phase_ready", "Stop the Windows worker now", {"command": ".\\scripts\\kill_worker.ps1"})
            time.sleep(0.5)
            self._demo_worker_alive = False
            with self._lock:
                run.status = "recovering"
                self._emit_locked(run, "worker_lost", "Windows worker heartbeat lost")
                if run.run_type == "recovery":
                    self._emit_locked(run, "tasks_retrying", f"Retrying {run.settings.get('shards', 8)} tasks on the surviving node", {"count": run.settings.get("shards", 8)})
                else:
                    self._emit_locked(run, "expected_failure", "Retries-disabled run failed as expected")
            time.sleep(15)
            run.result = {
                "recorded_at": now_iso(),
                "configuration": run.settings,
                "correctness": {"max_absolute_centroid_error": 0.0, "relative_inertia_error": 0.0},
                "sequential": {"elapsed_seconds": 0.073},
                "ray": {
                    "elapsed_seconds": 87.575,
                    "failure_wait_seconds": 34.9,
                    "final_inertia": 578190.016,
                    "failure_completion_locations": {os.getenv("RAY_HEAD_IP", "10.20.123.149"): run.settings.get("shards", 8)},
                },
            }
        elif run.run_type == "benchmark":
            with self._lock:
                for points, sequential, distributed in ((50_000, .018, .42), (200_000, .071, .61), (800_000, .293, 1.16)):
                    self._emit_locked(run, "benchmark_measurement", f"Measured {points:,} points", {"points": points, "sequential": sequential, "ray": distributed})
                run.result = {"recorded_at": now_iso(), "records": []}
            time.sleep(1)
        else:
            with self._lock:
                self._emit_locked(run, "iteration_completed", "Iteration 1 completed", {"iteration": 1})
                run.result = {"recorded_at": now_iso(), "configuration": run.settings}
            time.sleep(1)
        with self._lock:
            run.logs.append("PASS: simulated dashboard QA state completed.")
            self._emit_locked(run, "pass", "PASS: simulated dashboard QA state completed.")
        self._finish(run, "completed", 0)
        self._demo_worker_alive = True

    def abort(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            run = self._runs.get(run_id)
            if not run:
                raise KeyError(run_id)
            process = run.process
            if run.status in {"completed", "failed", "aborted"}:
                return run.public(include_events=True)
            run.status = "aborted"
            self._emit_locked(run, "run_aborted", "Experiment aborted by the operator")
        if process and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
        self._finish(run, "aborted", process.returncode if process else 130)
        return run.public(include_events=True)

    def _command(self, run: RunState) -> list[str]:
        s = run.settings
        base = [sys.executable, "-u", "kmeans_demo.py"]
        if run.run_type == "healthy":
            return base + [
                "healthy", "--address", "auto", "--require-nodes", "2",
                "--points", str(s["points"]), "--clusters", str(s["clusters"]),
                "--shards", str(s["shards"]), "--iterations", str(s["iterations"]),
                "--max-retries", str(s["max_retries"]), "--timeout", str(s["timeout"]),
            ]
        if run.run_type in {"recovery", "retries-disabled"}:
            command = base + [
                "failure", "--address", "auto", "--require-nodes", "2",
                "--points", str(s["points"]), "--clusters", str(s["clusters"]),
                "--shards", str(s["shards"]), "--iterations", str(s["iterations"]),
                "--failure-iteration", str(s["failure_iteration"]),
                "--failure-delay", str(s["failure_delay"]),
                "--max-retries", str(s["max_retries"]), "--timeout", str(s["timeout"]),
                "--auto-continue", "0.1",
            ]
            if run.run_type == "retries-disabled":
                command.append("--expect-task-failure")
            return command
        return base + [
            "benchmark", "--address", "auto", "--require-nodes", "2",
            "--sizes", ",".join(str(size) for size in s["sizes"]),
            "--clusters", str(s["clusters"]), "--shards", str(s["shards"]),
            "--iterations", str(s["iterations"]), "--warmups", str(s["warmups"]),
            "--repetitions", str(s["repetitions"]), "--max-retries", str(s["max_retries"]),
            "--timeout", str(s["timeout"]),
        ]

    def _run_process(self, run: RunState) -> None:
        command = self._command(run)
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        env["RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER"] = "1"
        env["RAY_DEFAULT_PYTHON_VERSION_MATCH_LEVEL"] = "minor"
        with self._lock:
            run.status = "running"
            self._emit_locked(run, "run_started", "Experiment process started", {"command": command[2:]})
        try:
            process = subprocess.Popen(
                command,
                cwd=self.project_dir,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
            )
            with self._lock:
                run.process = process
            assert process.stdout is not None
            for raw_line in process.stdout:
                line = raw_line.rstrip()
                if not line:
                    continue
                with self._lock:
                    run.logs.append(line)
                    if len(run.logs) > 2_000:
                        del run.logs[:500]
                    self._parse_line_locked(run, line)
            exit_code = process.wait()
            status = "completed" if exit_code == 0 else "failed"
            self._finish(run, status, exit_code)
        except Exception as error:
            with self._lock:
                run.logs.append(f"Dashboard supervisor error: {type(error).__name__}: {error}")
                self._emit_locked(run, "run_failed", str(error), {"exception": type(error).__name__})
            self._finish(run, "failed", -1)

    def _parse_line_locked(self, run: RunState, line: str) -> None:
        dataset = re.search(r"DATASET points=([\d,]+).*clusters=(\d+).*shards=(\d+)", line)
        if dataset:
            self._emit_locked(
                run,
                "dataset_ready",
                f"Dataset prepared: {dataset.group(1)} points across {dataset.group(3)} shards",
                {"points": int(dataset.group(1).replace(',', '')), "clusters": int(dataset.group(2)), "shards": int(dataset.group(3))},
            )
        task = re.search(r"TASK START iteration=(\d+) shard=(\d+) node=([\d.]+)(?: attempt=(\d+))?", line)
        if task:
            attempt = int(task.group(4) or 0)
            self._emit_locked(
                run,
                "task_retrying" if attempt > 0 else "task_started",
                f"Shard {int(task.group(2)) + 1} running on {task.group(3)}",
                {"iteration": int(task.group(1)), "shard": int(task.group(2)), "node_ip": task.group(3), "attempt": attempt},
            )
            if attempt > 0 and run.status != "recovering":
                run.status = "recovering"
                self._emit_locked(run, "tasks_retrying", f"Retrying {run.settings.get('shards', 0)} tasks on the surviving node", {"count": run.settings.get("shards", 0)})
        iteration = re.search(r"RAY iteration=(\d+).*inertia=([\d.]+).*shift=([\d.]+).*locations=(.*)$", line)
        if iteration:
            self._emit_locked(
                run,
                "iteration_completed",
                f"Iteration {int(iteration.group(1))} completed",
                {"iteration": int(iteration.group(1)), "inertia": float(iteration.group(2)), "shift": float(iteration.group(3)), "locations": iteration.group(4)},
            )
        if "FAILURE PHASE READY" in line:
            run.status = "waiting-for-failure"
            self._emit_locked(run, "failure_phase_ready", "Stop the Windows worker now", {"command": ".\\scripts\\kill_worker.ps1"})
        if "marked dead" in line.lower() or "heartbeat" in line.lower() and "lost" in line.lower():
            run.status = "recovering"
            self._emit_locked(run, "worker_lost", "Windows worker heartbeat lost")
            self._emit_tasks_retrying_locked(run)
        measure = re.search(r"MEASURE points=([\d,]+) repetition=(\d+) sequential=([\d.]+)s ray=([\d.]+)s", line)
        if measure:
            self._emit_locked(
                run,
                "benchmark_measurement",
                f"Measured {measure.group(1)} points, repetition {measure.group(2)}",
                {"points": int(measure.group(1).replace(',', '')), "repetition": int(measure.group(2)), "sequential": float(measure.group(3)), "ray": float(measure.group(4))},
            )
        if line.startswith("EXPECTED FAILURE:"):
            self._emit_locked(run, "expected_failure", "Retries-disabled run failed as expected")
        if line.startswith("PASS:"):
            self._emit_locked(run, "pass", line)
        if "file_system_monitor" in line or re.search(r"\b[WE] \d+ \d+\b", line):
            self._emit_locked(run, "warning", line[:300])

    def _emit_tasks_retrying_locked(self, run: RunState) -> None:
        """Record recovery once, even when Ray cannot report attempt numbers."""

        if run.run_type != "recovery":
            return
        if any(event.type == "tasks_retrying" for event in run.events):
            return
        count = int(run.settings.get("shards", 0))
        self._emit_locked(
            run,
            "tasks_retrying",
            f"Retrying {count} tasks on the surviving node",
            {"count": count},
        )

    def _finish(self, run: RunState, status: str, exit_code: int) -> None:
        with self._lock:
            if run.finished_at is not None:
                return
            if run.status == "aborted":
                status = "aborted"
            run.status = status
            run.exit_code = exit_code
            run.finished_at = now_iso()
            run.result = run.result or self._latest_result_for(run.run_type)
            event_type = "run_completed" if status == "completed" else "run_aborted" if status == "aborted" else "run_failed"
            message = "Experiment completed successfully" if status == "completed" else "Experiment aborted" if status == "aborted" else f"Experiment exited with code {exit_code}"
            self._emit_locked(run, event_type, message, {"exit_code": exit_code})
            # Keep the most recently finished run selected. The frontend uses this
            # record to preserve the final timeline, inspector values, and raw logs
            # until the operator starts a new experiment.
            payload = run.public(include_events=True)
        (self.dashboard_results_dir / f"{run.id}.json").write_text(
            json.dumps(payload, indent=2), encoding="utf-8"
        )

    def _emit_locked(self, run: RunState, event_type: str, message: str, data: dict[str, Any] | None = None) -> None:
        run.events.append(
            DashboardEvent(
                sequence=len(run.events) + 1,
                type=event_type,
                timestamp=now_iso(),
                message=message,
                data=data or {},
            )
        )

    def _latest_result_for(self, run_type: str) -> dict[str, Any] | None:
        names = {
            "healthy": "healthy_latest.json",
            "recovery": "failure_latest.json",
            "retries-disabled": "failure_disabled_latest.json",
            "benchmark": "benchmark_latest.json",
        }
        path = self.results_dir / names[run_type]
        if not path.exists():
            return None
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def history(self) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        if not self.results_dir.exists():
            return records
        for path in sorted(self.results_dir.glob("*.json"), reverse=True):
            if "local_smoke" in path.name:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            recorded = str(payload.get("recorded_at", path.stat().st_mtime))
            run_type = self._infer_type(path.name)
            key = (run_type, recorded)
            if key in seen:
                continue
            seen.add(key)
            records.append(self._normalize_history(path, run_type, payload, recorded))
        for path in sorted(self.dashboard_results_dir.glob("*.json"), reverse=True):
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            records.append(
                {
                    "id": payload.get("id", path.stem),
                    "run_type": payload.get("run_type", "unknown"),
                    "status": payload.get("status", "unknown"),
                    "recorded_at": payload.get("started_at"),
                    "finished_at": payload.get("finished_at"),
                    "summary": self._summary_metrics(payload.get("result")),
                    "source": "dashboard",
                }
            )
        records.sort(key=lambda item: str(item.get("recorded_at", "")), reverse=True)
        return records[:100]

    def _history_detail(self, run_id: str) -> dict[str, Any] | None:
        for item in self.history():
            if item["id"] == run_id and item.get("path"):
                return json.loads(Path(item["path"]).read_text(encoding="utf-8"))
        return None

    @staticmethod
    def _infer_type(filename: str) -> str:
        if filename.startswith("benchmark"):
            return "benchmark"
        if filename.startswith("failure_disabled"):
            return "retries-disabled"
        if filename.startswith("failure"):
            return "recovery"
        if filename.startswith("healthy"):
            return "healthy"
        return "verification"

    def _normalize_history(self, path: Path, run_type: str, payload: dict[str, Any], recorded: str) -> dict[str, Any]:
        return {
            "id": f"file-{path.stem}",
            "run_type": run_type,
            "status": "completed",
            "recorded_at": recorded,
            "summary": self._summary_metrics(payload),
            "path": str(path),
            "source": "result-file",
        }

    @staticmethod
    def _summary_metrics(payload: dict[str, Any] | None) -> dict[str, Any]:
        if not payload:
            return {}
        ray_result = payload.get("ray") or {}
        sequential = payload.get("sequential") or {}
        records = payload.get("records") or []
        summary = {
            "ray_runtime": ray_result.get("elapsed_seconds"),
            "sequential_runtime": sequential.get("elapsed_seconds"),
            "final_inertia": ray_result.get("final_inertia"),
            "recovery_wait": ray_result.get("failure_wait_seconds"),
            "task_locations": ray_result.get("task_locations"),
            "centroid_error": (payload.get("correctness") or {}).get("max_absolute_centroid_error"),
        }
        if records:
            summary["benchmark_records"] = records
            summary["best_speedup"] = max((float(record.get("speedup", 0)) for record in records), default=0)
        return {key: value for key, value in summary.items() if value is not None}
