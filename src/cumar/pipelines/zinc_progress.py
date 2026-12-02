"""Parent-owned persistent progress logging for ZINC sampler workers."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Thread
import time
from typing import Any

_EVENT_QUEUE: Any = None
_INTERVAL = 30.0


def initialize_progress(queue: Any, interval: float) -> None:
    """Install the queue in a spawned worker (or the single-process sampler)."""
    global _EVENT_QUEUE, _INTERVAL
    _EVENT_QUEUE = queue
    _INTERVAL = interval


def emit_progress(event: str, **values: Any) -> None:
    """Send a small progress message; workers never write the shared log."""
    if _EVENT_QUEUE is not None:
        _EVENT_QUEUE.put(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "event": event,
                **values,
            }
        )


def progress_interval() -> float:
    return _INTERVAL


class ProgressLog:
    """Consume worker events and atomically publish aggregate progress."""

    def __init__(
        self, directory: Path, queue: Any, estimated_records: int | None
    ) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = directory
        self.queue = queue
        self.estimated_records = estimated_records
        self.started = time.monotonic()
        self.tranches: dict[str, dict[str, Any]] = {}
        self.state: dict[str, Any] = {"status": "starting", "total_tranches": 0}
        self.error: BaseException | None = None
        self.thread = Thread(target=self._consume, name="zinc-progress", daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.queue.put(None)
        self.thread.join()
        if self.error is not None:
            raise RuntimeError("ZINC progress logging failed") from self.error

    def _consume(self) -> None:
        try:
            with (self.directory / "events.jsonl").open("a", buffering=1) as log:
                while (event := self.queue.get()) is not None:
                    self._update(event)
                    log.write(json.dumps(event, sort_keys=True) + "\n")
                    temp = self.directory / ".progress.json.tmp"
                    temp.write_text(
                        json.dumps(self.state, indent=2, sort_keys=True) + "\n"
                    )
                    temp.replace(self.directory / "progress.json")
        except BaseException as error:
            self.error = error
            # Drain so a failed logger cannot deadlock worker shutdown.
            while self.queue.get() is not None:
                pass

    def _update(self, event: dict[str, Any]) -> None:
        kind = event["event"]
        if kind == "run_start":
            self.state.update(
                status="running",
                total_tranches=event["total_tranches"],
                workers=event["workers"],
                pid=event["pid"],
            )
        elif kind == "run_complete":
            self.state["status"] = "complete"
        elif kind == "run_failed":
            self.state.update(status="failed", error=event["error"])
        name = event.get("tranche")
        if name is not None:
            self.tranches[name] = {**self.tranches.get(name, {}), **event}
        scanned = sum(item.get("scanned", 0) for item in self.tranches.values())
        resumed = sum(
            item.get("scanned", 0)
            for item in self.tranches.values()
            if item["event"] == "tranche_resumed"
        )
        selected: dict[str, int] = {}
        for item in self.tranches.values():
            for subset, count in item.get("selected", {}).items():
                selected[subset] = selected.get(subset, 0) + count
        seconds = time.monotonic() - self.started
        rate = (scanned - resumed) / max(seconds, 1e-9)
        estimate = self.estimated_records
        self.state.update(
            updated_at=event["timestamp"],
            elapsed_seconds=seconds,
            scanned=scanned,
            selected=selected,
            records_per_second=rate,
            completed_tranches=sum(
                item["event"] in ("tranche_complete", "tranche_resumed")
                for item in self.tranches.values()
            ),
            active_tranches={
                name: item
                for name, item in self.tranches.items()
                if item["event"] in ("tranche_start", "tranche_progress")
            },
            estimated_total_records=estimate,
            estimated_remaining_seconds=(
                max(0, estimate - scanned) / rate
                if estimate is not None and rate > 0
                else None
            ),
        )
