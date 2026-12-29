"""Run one producer phase within the runner's shared monotonic deadline."""

import argparse
import os
import signal
import subprocess
import sys
import time


class Interrupted(Exception):
    def __init__(self, signo):
        self.signo = signo


def interrupt(signo, _frame):
    raise Interrupted(signo)


def signal_group(process, signo):
    try:
        os.killpg(process.pid, signo)
    except ProcessLookupError:
        pass


def stop_group(process):
    signal_group(process, signal.SIGTERM)
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass
    finally:
        # The leader can exit on TERM while a child is still handling that signal.
        signal_group(process, signal.SIGKILL)
        process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('prepare', 'build'))
    parser.add_argument('deadline_ns', type=int)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error('expected a producer command')

    remaining = args.deadline_ns - time.clock_gettime_ns(time.CLOCK_MONOTONIC)
    if remaining <= 0:
        print(f'Connector producer deadline reached before {args.phase}.', file=sys.stderr)
        return 124

    # Install handlers before creating the process group but deliver any signal
    # received during spawn only after we know the group ID for cleanup.
    process = None
    received = None

    def handle(signo, frame):
        nonlocal received
        if received is not None:
            return
        received = signo
        if process is not None:
            interrupt(signo, frame)

    for signo in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signo, handle)

    try:
        process = subprocess.Popen(args.command, start_new_session=True)
        if received is not None:
            raise Interrupted(received)
        remaining = max(0, args.deadline_ns - time.clock_gettime_ns(time.CLOCK_MONOTONIC))
        status = process.wait(timeout=remaining / 1_000_000_000)
        # wait(0) can report a process that already exited during spawn.
        if status == 0 and time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= args.deadline_ns:
            raise subprocess.TimeoutExpired(args.command, 0)
        return status if status >= 0 else 128 - status
    except subprocess.TimeoutExpired:
        received = signal.SIGTERM
        stop_group(process)
        print(f'Connector producer deadline reached during {args.phase}.', file=sys.stderr)
        return 124
    except Interrupted as error:
        stop_group(process)
        print(f'Connector producer interrupted during {args.phase}.', file=sys.stderr)
        return 128 + error.signo


if __name__ == '__main__':
    sys.exit(main())
