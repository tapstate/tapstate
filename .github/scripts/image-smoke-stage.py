#!/usr/bin/env python3
"""Run and stop one AMD64 image-smoke stage in an isolated POSIX session."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def run_stage(directory, command):
    os.setsid()
    # Keep the supervisor alive long enough to record the command's actual wait status.
    signal.signal(signal.SIGTERM, lambda *_: None)
    if (directory / "cancel").exists():
        return 0
    try:
        status = subprocess.run(command, check=False).returncode
    except OSError as error:
        print(f"Could not start image smoke stage: {error}", file=sys.stderr)
        status = 127 if isinstance(error, FileNotFoundError) else 126
    # A positive exit of 137 or 143 differs from a child killed by a signal.
    pending = directory / "status.tmp"
    pending.write_text(f"{status}\n")
    pending.replace(directory / "status")
    return status if status >= 0 else 128 - status


def session_groups(session):
    groups = set()
    try:
        rows = subprocess.check_output(["ps", "-e", "-o", "pid="], text=True)
        for pid in map(int, rows.split()):
            try:
                if os.getsid(pid) == session:
                    groups.add(os.getpgid(pid))
            except ProcessLookupError:
                continue
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"Could not read image smoke stage process groups: {error}", file=sys.stderr)
        if owns_session(session):
            groups.add(session)
    return groups


def owns_session(pid):
    try:
        return os.getsid(pid) == pid
    except ProcessLookupError:
        return False


def signal_groups(groups, signum):
    for group in groups:
        try:
            os.killpg(group, signum)
        except ProcessLookupError:
            continue


def stop_stage(directory, session):
    # If setsid has not run, the cancel marker prevents the command from starting.
    if not owns_session(session):
        return
    groups = session_groups(session)
    if (directory / "status").exists():
        return
    (directory / "signalled").touch()
    signal_groups(groups, signal.SIGTERM)
    time.sleep(1)
    # A stage can start another group during TERM delivery (for example GNU timeout).
    # Rediscover groups by session even if their original parent already exited.
    signal_groups(session_groups(session), signal.SIGKILL)


if __name__ == "__main__":
    action, directory, *arguments = sys.argv[1:]
    if action == "run":
        sys.exit(run_stage(Path(directory), arguments))
    stop_stage(Path(directory), int(arguments[0]))
