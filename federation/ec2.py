"""The federation demo's EC2 host: shell, MySQL and Oracle in Docker, reached over ssh.

Settings come from .env (FED_*). Passwords never go on a command line: the first stdin line is
read into a variable by the remote shell's `read` builtin, then passed to docker exec by name
(MYSQL_PWD for mysql), or sent as a CONNECT line to `sqlplus -s /nolog`.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name) or default
    if v is None:
        raise KeyError(f"{name} is not set in .env")
    return v


def ssh(command: str, stdin: str = "", timeout: int = 600) -> subprocess.CompletedProcess:
    key = os.path.expanduser(env("FED_EC2_KEY"))
    target = f"{env('FED_EC2_USER')}@{env('FED_EC2_HOST')}"
    return subprocess.run(["ssh", "-i", key, "-o", "StrictHostKeyChecking=accept-new", "-o", "BatchMode=yes",
                           "-o", "ConnectTimeout=20", target, command],
                          input=stdin, capture_output=True, text=True, timeout=timeout)


def mysql(sql: str, database: str = "", timeout: int = 600, extra: str = "") -> subprocess.CompletedProcess:
    """SQL on stdin to the MySQL container as the root user; tab-separated output."""
    c = env("FED_MYSQL_CONTAINER")
    cmd = ("IFS= read -r MYSQL_PWD; export MYSQL_PWD; "
           f"sudo --preserve-env=MYSQL_PWD docker exec -i -e MYSQL_PWD {c} "
           f"mysql -u{env('FED_MYSQL_ROOT_USER')} --batch {extra} {database}")
    return ssh(cmd, env("FED_MYSQL_ROOT_PASSWORD") + "\n" + sql, timeout)


def sqlplus(sql: str, user: str | None = None, password: str | None = None,
            timeout: int = 600) -> subprocess.CompletedProcess:
    """SQL*Plus script on stdin, connected to FED_ORACLE_CONNECT (the PDB service)."""
    user = user or env("FED_ORACLE_ADMIN_USER")
    password = password or env("FED_ORACLE_SYSTEM_PASSWORD")
    script = (f'CONNECT {user}/"{password}"@{env("FED_ORACLE_CONNECT")}\n'
              "WHENEVER SQLERROR EXIT SQL.SQLCODE\nSET PAGESIZE 1000 LINESIZE 200 FEEDBACK ON HEADING ON\n"
              f"{sql}\nEXIT\n")
    return ssh(f"sudo docker exec -i {env('FED_ORACLE_CONTAINER')} sqlplus -s /nolog", script, timeout)


def grants(path: Path = Path(__file__).with_name("grants.sql")) -> int:
    """Apply grants.sql: the statements under `-- [mysql]` as root, under `-- [oracle]` as system."""
    parts, cur = {"mysql": [], "oracle": []}, None
    for line in path.read_text().splitlines():
        if line.strip() in ("-- [mysql]", "-- [oracle]"):
            cur = line.strip()[4:-1]
        elif cur and line.strip() and not line.lstrip().startswith("--"):
            parts[cur].append(line)
    rc = show(mysql("\n".join(parts["mysql"]) + "\nSHOW GRANTS FOR 'trino'@'%';"))
    return rc or show(sqlplus("\n".join(parts["oracle"]) + "\nSELECT privilege FROM dba_sys_privs "
                              "WHERE grantee = 'TRINO_DEMO' ORDER BY 1;"))


def show(p: subprocess.CompletedProcess) -> int:
    print(p.stdout.rstrip())
    if p.stderr.strip():
        print(p.stderr.rstrip(), file=sys.stderr)
    return p.returncode
