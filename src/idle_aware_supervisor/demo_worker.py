"""Example worker for the configuration written by init."""

from __future__ import annotations

import os
import time
from itertools import cycle
from pathlib import Path

from .supervisor import write_signal


def main() -> None:
    path = Path(os.environ["SUPERVISOR_HEARTBEAT_FILE"])
    for state, detail, delay in cycle(
        (("working", "processing item", 2), ("waiting", "queue empty", 8))
    ):
        write_signal(
            path,
            {
                "timestamp": time.time(),
                "state": state,
                "detail": detail,
                "pid": os.getpid(),
                "run_id": os.environ["SUPERVISOR_RUN_ID"],
            },
        )
        time.sleep(delay)


if __name__ == "__main__":
    main()
