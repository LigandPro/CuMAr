import os
from concurrent.futures import Future
from dataclasses import replace
from pathlib import Path
import unittest
from unittest.mock import patch
from typing import Callable, TypeVar

from cumar.config import ExecutionConfig, PipelineConfig, RunConfig
from cumar.execution import (
    MP_START_METHOD_ENV_VAR,
    WORKERS_ENV_VAR,
    ordered_bounded_executor_map,
    parallel_batch_records,
    resolve_mp_context,
    resolve_worker_count,
)

PayloadT = TypeVar("PayloadT")
ResultT = TypeVar("ResultT")


class RecordingExecutor:
    """Minimal executor stub that records submitted payloads."""

    def __init__(self) -> None:
        self.submitted: list[object] = []

    def submit(
        self,
        function: Callable[[PayloadT], ResultT],
        payload: PayloadT,
    ) -> Future[ResultT]:
        """Record one payload and return an already-completed future."""

        self.submitted.append(payload)
        future: Future[ResultT] = Future()
        future.set_result(function(payload))
        return future


def _pipeline_config(execution: ExecutionConfig | None = None) -> PipelineConfig:
    return PipelineConfig(
        run=RunConfig(name="test", output_dir=Path("/tmp/cumar-test")),
        execution=execution or ExecutionConfig(progress=False),
    )


def _scale_batch(values: list[int]) -> list[int]:
    return [value * 10 for value in values]


_INITIALIZER_VALUES: list[str] = []


def _record_initializer(value: str) -> None:
    _INITIALIZER_VALUES.append(value)


class ExecutionTests(unittest.TestCase):
    def test_ordered_bounded_executor_map_limits_initial_submission(self) -> None:
        executor = RecordingExecutor()
        mapped = ordered_bounded_executor_map(
            executor,
            lambda value: value * 10,
            range(10),
            max_pending=3,
        )

        self.assertEqual(executor.submitted, [])
        self.assertEqual(next(mapped), 0)
        self.assertEqual(executor.submitted, [0, 1, 2])
        self.assertEqual(next(mapped), 10)
        self.assertEqual(executor.submitted, [0, 1, 2, 3])
        self.assertEqual(list(mapped), [20, 30, 40, 50, 60, 70, 80, 90])

    def test_ordered_bounded_executor_map_rejects_nonpositive_limit(self) -> None:
        executor = RecordingExecutor()

        with self.assertRaisesRegex(ValueError, "max_pending must be positive"):
            list(
                ordered_bounded_executor_map(
                    executor,
                    lambda value: value,
                    range(1),
                    max_pending=0,
                )
            )

    def test_resolve_worker_count_prefers_config(self) -> None:
        config = _pipeline_config(replace(ExecutionConfig(), workers=3))

        with patch.dict(os.environ, {WORKERS_ENV_VAR: "5"}, clear=False):
            self.assertEqual(resolve_worker_count(config), 3)

    def test_resolve_worker_count_uses_cumar_workers_env(self) -> None:
        config = _pipeline_config()

        with patch.dict(os.environ, {WORKERS_ENV_VAR: "5"}, clear=False):
            self.assertEqual(resolve_worker_count(config), 5)

    def test_resolve_worker_count_uses_slurm_env(self) -> None:
        config = _pipeline_config()

        with patch.dict(
            os.environ,
            {WORKERS_ENV_VAR: "bad", "SLURM_CPUS_PER_TASK": "7"},
            clear=False,
        ):
            self.assertEqual(resolve_worker_count(config), 7)

    def test_resolve_worker_count_cpu_fallback_is_positive(self) -> None:
        config = _pipeline_config()

        with patch.dict(
            os.environ,
            {WORKERS_ENV_VAR: "bad", "SLURM_CPUS_PER_TASK": "0"},
            clear=False,
        ):
            self.assertGreaterEqual(resolve_worker_count(config), 1)

    def test_resolve_mp_context_defaults_to_spawn(self) -> None:
        config = _pipeline_config()

        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(resolve_mp_context(config).get_start_method(), "spawn")

    def test_resolve_mp_context_uses_environment_override(self) -> None:
        config = _pipeline_config(replace(ExecutionConfig(), mp_start_method="spawn"))

        with patch.dict(os.environ, {MP_START_METHOD_ENV_VAR: "fork"}, clear=False):
            self.assertEqual(resolve_mp_context(config).get_start_method(), "fork")

    def test_resolve_mp_context_rejects_invalid_method(self) -> None:
        config = _pipeline_config(replace(ExecutionConfig(), mp_start_method="bad"))

        with self.assertRaisesRegex(ValueError, "Unsupported multiprocessing"):
            resolve_mp_context(config)

    def test_parallel_batch_records_runs_sequentially(self) -> None:
        config = _pipeline_config()
        _INITIALIZER_VALUES.clear()

        values = list(
            parallel_batch_records(
                range(5),
                _scale_batch,
                config=config,
                batch_size=2,
                workers=1,
                initializer=_record_initializer,
                initargs=("ready",),
            )
        )

        self.assertEqual(values, [0, 10, 20, 30, 40])
        self.assertEqual(_INITIALIZER_VALUES, ["ready"])


if __name__ == "__main__":
    unittest.main()
