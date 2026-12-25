from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path


def config_file(directory: Path, *services: Mapping[str, object], **options: object) -> Path:
    path = directory / "supervisor.json"
    path.write_text(json.dumps({"services": services, **options}), encoding="utf-8")
    return path


def cli_env() -> dict[str, str]:
    return {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}


def cli(
    directory: Path, *args: str, stdin: str = "", expected: int = 0
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        [sys.executable, "-m", "idle_aware_supervisor", *args],
        cwd=directory,
        capture_output=True,
        text=True,
        input=stdin,
        env=cli_env(),
        timeout=8,
        check=False,
    )
    assert proc.returncode == expected, (proc.stderr, proc.stdout)
    return proc
