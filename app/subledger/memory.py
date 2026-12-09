"""The app container's memory from its cgroup files (v2, else v1) and this process's RSS from /proc.
Standard library only; every value is None where the file is missing (a laptop) or says "no limit"."""

from __future__ import annotations

from pathlib import Path

CGROUP = Path("/sys/fs/cgroup")
PROC_STATUS = Path("/proc/self/status")
NO_LIMIT = 1 << 60   # cgroup v1 writes "no limit" as a page-rounded 2**63 - 1
V2 = ("memory.current", "memory.max", "memory.peak")
V1 = ("memory.usage_in_bytes", "memory.limit_in_bytes", "memory.max_usage_in_bytes")


def _bytes(p: Path) -> int | None:
    try:
        n = int(p.read_text().strip())
    except (OSError, ValueError):   # missing, or v2's "max"
        return None
    return None if n >= NO_LIMIT else n


def _proc(field: str, status: Path) -> int | None:
    try:
        for line in status.read_text().splitlines():
            if line.startswith(f"{field}:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def container_memory(root: Path | None = None, status: Path | None = None) -> dict:
    """used / limit / peak in bytes for the container (cgroup, page cache included) and rss / rss_peak
    for this process."""
    root, status = root or CGROUP, status or PROC_STATUS
    if (root / V2[0]).exists():
        version, files = "v2", [root / f for f in V2]
    elif (root / "memory" / V1[0]).exists():
        version, files = "v1", [root / "memory" / f for f in V1]
    else:
        version, files = None, []
    used, limit, peak = (_bytes(f) for f in files) if files else (None, None, None)
    return {"cgroup": version, "used": used, "limit": limit, "peak": peak,
            "rss": _proc("VmRSS", status), "rss_peak": _proc("VmHWM", status)}
