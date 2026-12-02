"""Dataset manifest contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path


@dataclass(frozen=True)
class DatasetManifest:
    """Manifest describing a generated dataset artifact set."""

    name: str
    output_dir: Path
    files: dict[str, Path] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)
    config_path: Path | None = None


def write_manifest(manifest: DatasetManifest, path: str | Path) -> Path:
    """Write a dataset manifest to disk."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "name": manifest.name,
        "output_dir": str(manifest.output_dir),
        "files": {name: str(file_path) for name, file_path in manifest.files.items()},
        "counts": manifest.counts,
        "config_path": str(manifest.config_path) if manifest.config_path else None,
    }
    output_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return output_path
