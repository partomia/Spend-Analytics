"""The sub-ledger CAI jobs' log in the project (the run's console log is not readable with an API
v2 key): artifacts/subledger/logs/<app>-<utc>.log, read over the API v2 files endpoint while the
job runs. Each record is flushed as written; a heartbeat thread adds the process's resident memory
and the engine's cgroup memory every `every_s` seconds; an uncaught exception's traceback goes
in too. Only on CAI (CDSW_PROJECT_ID set): local runs and tests keep their own logging.

The API v2 key can list the project files but not download them, so run() is the jobs' entry point:
unbuffered stdout, faulthandler, and a traceback printed to stdout and recorded in subl_ref.job_errors
through Impala, where it can be read.
"""

from __future__ import annotations

import faulthandler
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


def record_error(app: str, exc: BaseException, tb: str, gold=None) -> bool:
    """One row in subl_ref.job_errors through Impala (or the given Gold). Never raises: a failure to
    record is printed, and the job still fails with its own error."""
    try:
        import pandas as pd

        from subledger import gold_reader
        g = gold or gold_reader.ImpalaGold()
        g.ensure("job_errors")
        g._insert("job_errors", pd.DataFrame([{
            "error_ts": datetime.now(timezone.utc).replace(tzinfo=None), "app": app,
            "job_run_id": os.environ.get("CDSW_JOB_RUN_ID") or os.environ.get("JOB_RUN_ID"),
            "engine_id": os.environ.get("CDSW_ENGINE_ID"),
            "as_of": os.environ.get("SUBL_AS_OF"), "run_id": os.environ.get("SUBL_RUN_ID"),
            "error_type": type(exc).__name__, "message": str(exc)[:2000], "traceback": tb[-30000:],
            "memory": memory_line(), "python": sys.version.split()[0]}]))
        print(f"{app}: traceback recorded in subl_ref.job_errors", flush=True)
        return True
    except Exception as e:  # noqa: BLE001 - the job's own error is the one to surface
        print(f"{app}: could not record the error in subl_ref.job_errors: {type(e).__name__}: {e}", flush=True)
        return False


def runtime_unchanged() -> None:
    """R46, in a project that sets PIP_CONSTRAINT: a job never runs on changed runtime packages (a shadowing
    numpy 2 would train a champion the runtime cannot unpickle). RuntimeError naming them."""
    path = os.environ.get("PIP_CONSTRAINT")
    if not (on_cai() and path and Path(path).is_file()):
        return
    from ci import runtime_constraints
    problems = runtime_constraints.verify(runtime_constraints.read(Path(path)))
    if problems:
        raise RuntimeError(f"R46: runtime packages changed ({'; '.join(problems)}): run subl-sync-code, which "
                           "removes their user-site copies")


def run(app: str, fn, *args, **kwargs):
    """A CAI job's entry point: unbuffered output (python -u), faulthandler (a hard crash dumps every
    thread's stack to stdout), the project log (start), and a top-level handler that prints the
    traceback to stdout and, on CAI, records it in subl_ref.job_errors before the job fails."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(line_buffering=True, write_through=True)
        except (AttributeError, ValueError):
            pass
    os.environ["PYTHONUNBUFFERED"] = "1"
    try:
        faulthandler.enable(file=sys.__stdout__, all_threads=True)
    except (AttributeError, ValueError, OSError):   # no file descriptor (a captured stdout)
        pass
    start(app)
    print(f"{app}: started, python {sys.version.split()[0]}, {memory_line()}", flush=True)
    try:
        runtime_unchanged()
        out = fn(*args, **kwargs)
    except BaseException as e:
        if isinstance(e, SystemExit) and e.code in (None, 0):
            raise
        tb = traceback.format_exc()
        print(tb, flush=True)
        if on_cai():
            record_error(app, e, tb)
        raise
    print(f"{app}: finished, {memory_line()}", flush=True)
    return out
