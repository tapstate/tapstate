"""Run a cancellable producer phase with its assigned budget."""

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
    parser.add_argument('phase', choices=('prepare', 'build', 'key', 'seal'))
    parser.add_argument('budget', help='monotonic deadline in nanoseconds, or job for key and seal')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error('expected a producer command')

    deadline_ns = None
    if args.phase in ('prepare', 'build'):
        try:
            deadline_ns = int(args.budget)
        except ValueError:
            parser.error('prepare and build require a monotonic deadline in nanoseconds')
        if time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= deadline_ns:
            print(f'Connector producer deadline reached before {args.phase}.', file=sys.stderr)
            return 124
    elif args.budget != 'job':
        parser.error('key and seal require the job budget')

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
        try:
            process = subprocess.Popen(args.command, start_new_session=True)
        except OSError as error:
            if received is not None:
                raise Interrupted(received)
            reason = error.strerror or 'operating system error'
            print(f'Connector producer could not start during {args.phase}: {reason}.', file=sys.stderr)
            return 127 if isinstance(error, FileNotFoundError) else 126
        if received is not None:
            raise Interrupted(received)
        timeout = None
        if deadline_ns is not None:
            remaining = max(0, deadline_ns - time.clock_gettime_ns(time.CLOCK_MONOTONIC))
            timeout = remaining / 1_000_000_000
        status = process.wait(timeout=timeout)
        # wait(0) can report a process that already exited during spawn.
        if status == 0 and deadline_ns is not None and time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= deadline_ns:
            raise subprocess.TimeoutExpired(args.command, 0)
        return status if status >= 0 else 128 - status
    except subprocess.TimeoutExpired:
        received = signal.SIGTERM
        stop_group(process)
        print(f'Connector producer deadline reached during {args.phase}.', file=sys.stderr)
        return 124
    except Interrupted as error:
        if process is not None:
            stop_group(process)
        print(f'Connector producer interrupted during {args.phase}.', file=sys.stderr)
        return 128 + error.signo


if __name__ == '__main__':
    sys.exit(main())
