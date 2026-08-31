from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ray_kmeans.dashboard_service import DashboardService, PRESETS, RunState, validate_settings


class DashboardSettingsTests(unittest.TestCase):
    def test_failure_presets_use_fifteen_second_delay(self) -> None:
        self.assertEqual(PRESETS["recovery"]["failure_delay"], 15)
        self.assertEqual(PRESETS["retries-disabled"]["failure_delay"], 15)

    def test_presets_cover_every_presentation_experiment(self) -> None:
        self.assertEqual(
            set(PRESETS),
            {"healthy", "recovery", "retries-disabled", "benchmark"},
        )

    def test_retries_disabled_cannot_enable_retries(self) -> None:
        settings = validate_settings("retries-disabled", {"max_retries": 9})
        self.assertEqual(settings["max_retries"], 0)

    def test_failure_iteration_must_fit_the_run(self) -> None:
        with self.assertRaisesRegex(ValueError, "cannot exceed"):
            validate_settings("recovery", {"iterations": 3, "failure_iteration": 4})

    def test_benchmark_sizes_are_normalized_and_bounded(self) -> None:
        settings = validate_settings("benchmark", {"sizes": [10_000, "200000"]})
        self.assertEqual(settings["sizes"], [10_000, 200_000])
        with self.assertRaisesRegex(ValueError, "between 10,000"):
            validate_settings("benchmark", {"sizes": [9_999]})

    def test_unsafe_point_count_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "points must be between"):
            validate_settings("healthy", {"points": 9_000_000})

    def test_completed_run_remains_current_for_timeline_and_logs(self) -> None:
        with TemporaryDirectory() as temporary:
            service = DashboardService(Path(temporary))
            service._stop.set()
            run = RunState(
                id="healthy-test",
                run_type="healthy",
                status="running",
                started_at="2026-08-04T04:00:00-02:30",
                settings=dict(PRESETS["healthy"]),
                logs=["PASS: healthy test"],
            )
            service._runs[run.id] = run
            service._active_id = run.id
            service._emit_locked(run, "pass", "Centroids verified")
            service._finish(run, "completed", 0)

            current = service.current()
            self.assertIsNotNone(current)
            assert current is not None
            self.assertEqual(current["status"], "completed")
            self.assertEqual(current["logs"], ["PASS: healthy test"])
            self.assertEqual(current["events"][-1]["type"], "run_completed")

    def test_worker_death_emits_one_retrying_milestone(self) -> None:
        with TemporaryDirectory() as temporary:
            service = DashboardService(Path(temporary))
            service._stop.set()
            run = RunState(
                id="recovery-test",
                run_type="recovery",
                status="waiting-for-failure",
                started_at="2026-08-04T05:00:00-02:30",
                settings=dict(PRESETS["recovery"]),
            )

            service._parse_line_locked(run, "The node has been marked dead")
            service._parse_line_locked(run, "The node has been marked dead")

            event_types = [event.type for event in run.events]
            self.assertIn("tasks_retrying", event_types)
            self.assertEqual(event_types.count("tasks_retrying"), 1)

    def test_expected_failure_output_reaches_disabled_retry_milestone(self) -> None:
        with TemporaryDirectory() as temporary:
            service = DashboardService(Path(temporary))
            service._stop.set()
            run = RunState(
                id="retries-disabled-test",
                run_type="retries-disabled",
                status="recovering",
                started_at="2026-08-04T05:00:00-02:30",
                settings=dict(PRESETS["retries-disabled"]),
            )

            service._parse_line_locked(
                run,
                "EXPECTED FAILURE: RayTaskError: worker node stopped",
            )
            service._parse_line_locked(
                run,
                "PASS: disabling task retries caused the worker loss to fail the run.",
            )

            event_types = [event.type for event in run.events]
            self.assertIn("expected_failure", event_types)
            self.assertIn("pass", event_types)


if __name__ == "__main__":
    unittest.main()
