"""Free the demo databases' redo history during a load: Oracle (ARCHIVELOG mode) archives every change,
and MySQL's binary log records every inserted row, both on the same root disk as the data.
Demo databases only: this gives up point-in-time recovery.

    .venv/bin/python federation/purge_logs.py            # once
    .venv/bin/python federation/purge_logs.py --every 120 --while-pid 123 456
"""

from __future__ import annotations

import argparse
import os
import sys
import time

import ec2


def purge() -> str:
    o = ec2.ssh(f"sudo docker exec -i {ec2.env('FED_ORACLE_CONTAINER')} bash -c 'rman target / log=/tmp/purge.log "
                f"> /dev/null; grep -c \"deleted archived log\" /tmp/purge.log'",
                "DELETE NOPROMPT ARCHIVELOG ALL;\nEXIT;\n", timeout=600)
    m = ec2.mysql("PURGE BINARY LOGS BEFORE NOW();")
    free = ec2.ssh("df -h / | tail -1").stdout.split()
    return (f"oracle archived logs deleted: {o.stdout.strip() or o.returncode}; mysql binlog purge rc "
            f"{m.returncode}; disk {free[3]} free ({free[4]} used)")


def alive(pids: list[int]) -> bool:
    for p in pids:
        try:
            os.kill(p, 0)
            return True
        except OSError:
            pass
    return False


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--every", type=int)
    p.add_argument("--while-pid", type=int, nargs="*", default=[])
    a = p.parse_args(argv)
    while True:
        print(time.strftime("%H:%M:%S"), purge(), flush=True)
        if not a.every or (a.while_pid and not alive(a.while_pid)):
            return 0
        time.sleep(a.every)


if __name__ == "__main__":
    sys.exit(main())
