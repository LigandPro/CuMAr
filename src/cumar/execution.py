"""Shared execution helpers for CPU-bound pipeline stages."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable
from concurrent.futures import Future, ProcessPoolExecutor
import multiprocessing as mp
import os
from typing import TypeVar

from cumar.config import PipelineConfig

T = TypeVar("T")
PayloadT = TypeVar("PayloadT")
ResultT = TypeVar("ResultT")

WORKERS_ENV_VAR = "CUMAR_WORKERS"
MP_START_METHOD_ENV_VAR = "CUMAR_MP_START_METHOD"
SUPPORTED_MP_START_METHODS = ("spawn", "forkserver", "fork")


def resolve_worker_count(
    config: PipelineConfig,
    *,
    stage_name: str | None = None,
) -> int:
    """Return the worker count for CPU-bound stages.

    The resolution order is explicit config, environment, Slurm allocation,
    then local CPU affinity/count. ``stage_name`` is reserved for future
    stage-specific worker settings and intentionally unused for now.
    """

    del stage_name
    if config.execution.workers is not None:
        return config.execution.workers

    env_workers = _positive_int_from_env(WORKERS_ENV_VAR)
    if env_workers is not None:
        return env_workers

    slurm_workers = _positive_int_from_env("SLURM_CPUS_PER_TASK")
    if slurm_workers is not None:
        return slurm_workers

    if hasattr(os, "sched_getaffinity"):
        return max(1, len(os.sched_getaffinity(0)) - 1)
    return max(1, (os.cpu_count() or 1) - 1)


def resolve_mp_context(config: PipelineConfig) -> mp.context.BaseContext:
    """Return the configured multiprocessing context."""

    method = os.environ.get(MP_START_METHOD_ENV_VAR, config.execution.mp_start_method)
    method = str(method).strip().lower()
    if method not in SUPPORTED_MP_START_METHODS:
        supported = ", ".join(SUPPORTED_MP_START_METHODS)
        raise ValueError(
            f"Unsupported multiprocessing start method '{method}'. "
            f"Supported: {supported}"
        )
    try:
        return mp.get_context(method)
    except ValueError as error:
        raise ValueError(
            f"Multiprocessing start method '{method}' is not available "
            "on this platform"
        ) from error


def batched(iterable: Iterable[T], size: int) -> Iterable[list[T]]:
    """Yield non-empty batches from an iterable."""

    if size <= 0:
        raise ValueError("Batch size must be positive")
    batch: list[T] = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def ordered_bounded_executor_map(
    executor,
    function: Callable[[PayloadT], ResultT],
    payloads: Iterable[PayloadT],
    *,
    max_pending: int,
) -> Iterable[ResultT]:
    """Map work through an executor without eagerly consuming all payloads."""

    if max_pending <= 0:
        raise ValueError("max_pending must be positive")

    payload_iterator = iter(payloads)
    pending: deque[Future[ResultT]] = deque()

    def submit_next() -> bool:
        try:
            payload = next(payload_iterator)
        except StopIteration:
            return False
        pending.append(executor.submit(function, payload))
        return True

    for _ in range(max_pending):
        if not submit_next():
            break

    while pending:
        future = pending.popleft()
        yield future.result()
        submit_next()


def parallel_batch_records(
    records: Iterable[PayloadT],
    batch_function: Callable[[list[PayloadT]], list[ResultT]],
    *,
    config: PipelineConfig,
    batch_size: int,
    workers: int,
    initializer: Callable[..., None] | None = None,
    initargs: tuple = (),
) -> Iterable[ResultT]:
    """Run an ordered batched transformation sequentially or in a process pool."""

    if workers <= 1:
        if initializer is not None:
            initializer(*initargs)
        for batch in batched(records, batch_size):
            yield from batch_function(batch)
        return

    max_pending_batches = max(1, workers * 2)
    with ProcessPoolExecutor(
        max_workers=workers,
        mp_context=resolve_mp_context(config),
        initializer=initializer,
        initargs=initargs,
    ) as executor:
        mapped_batches = ordered_bounded_executor_map(
            executor,
            batch_function,
            batched(records, batch_size),
            max_pending=max_pending_batches,
        )
        for batch in mapped_batches:
            yield from batch


def _positive_int_from_env(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        return None
    return value if value > 0 else None
