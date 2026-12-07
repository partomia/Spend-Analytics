"""The sub-ledger CAI jobs' log in the project (the run's console log is not readable with an API
v2 key): artifacts/subledger/logs/<app>-<utc>.log, read over the API v2 files endpoint while the
job runs. Each record is flushed as written; a heartbeat thread adds the process's resident memory
and the engine's cgroup memory every `every_s` seconds; an uncaught exception's traceback goes
in too. Only on CAI (CDSW_PROJECT_ID set): local runs and tests keep their own logging.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger("subledger.job")

CGROUP_FILES = ("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes")


def on_cai() -> bool:
    return bool(os.environ.get("CDSW_PROJECT_ID"))


def _gb(n: float | None) -> str:
    return "-" if n is None else f"{n / 2**30:.2f} GB"


def memory() -> dict[str, float | None]:
    """Bytes: rss and its peak (this process), cgroup (the engine container, all processes)."""
    rss = peak = None
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) * 1024
            elif line.startswith("VmHWM:"):
                peak = int(line.split()[1]) * 1024
    except OSError:
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    cg = None
    for f in CGROUP_FILES:
        try:
            cg = int(Path(f).read_text().strip())
            break
        except (OSError, ValueError):
            continue
    return {"rss": rss, "peak": peak, "cgroup": cg}


def memory_line() -> str:
    m = memory()
    return f"memory rss {_gb(m['rss'])} peak {_gb(m['peak'])} engine {_gb(m['cgroup'])}"


def start(app: str, every_s: int = 60) -> Path | None:
    """On CAI: the project log file, the memory heartbeat and the traceback hook. Returns the path."""
    if not on_cai():
        return None
    from subledger import config
    folder = config.ROOT / "artifacts" / "subledger" / "logs"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{app}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.log"
    handler = logging.FileHandler(path)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(min(root.level or logging.INFO, logging.INFO))
    previous = sys.excepthook

    def hook(kind, value, tb):
        logger.error("uncaught %s: %s; %s", kind.__name__, value, memory_line())
        with path.open("a") as fh:
            fh.write("".join(traceback.format_exception(kind, value, tb)))
        previous(kind, value, tb)

    sys.excepthook = hook

    def beat():
        while True:
            logger.info(memory_line())
            time.sleep(every_s)

    threading.Thread(target=beat, name="memory-heartbeat", daemon=True).start()
    return path
