"""Run a cancellable producer phase with its assigned budget."""

import argparse
import os
import signal
import subprocess
import sys
import time


# Bound cancellation detection without throwing from a signal handler.
WAIT_POLL_SECONDS = 0.1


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
    elif args.budget != 'job':
        parser.error('key and seal require the job budget')

    received = None

    def handle(signo, _frame):
        nonlocal received
        if received is None:
            received = signo

    for signo in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signo, handle)

    process = None
    launch_error = None
    launch_expired = deadline_ns is not None and time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= deadline_ns
    try:
        if received is None and not launch_expired:
            process = subprocess.Popen(args.command, start_new_session=True)
    except OSError as error:
        launch_error = error

    status = None
    if process is not None:
        while received is None:
            timeout = WAIT_POLL_SECONDS
            if deadline_ns is not None:
                remaining = max(0, deadline_ns - time.clock_gettime_ns(time.CLOCK_MONOTONIC))
                timeout = min(timeout, remaining / 1_000_000_000)
            try:
                status = process.wait(timeout=timeout)
                break
            except subprocess.TimeoutExpired:
                if deadline_ns is not None and time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= deadline_ns:
                    break

    # A successful child can already have exited when a slow launch crosses the cutoff.
    expired = status is None or (
        status == 0 and deadline_ns is not None and time.clock_gettime_ns(time.CLOCK_MONOTONIC) >= deadline_ns
    )
    # Select the result before cleanup. Further signals cannot interrupt it or change the result.
    signo = received
    if signo is not None:
        if process is not None:
            stop_group(process)
        print(f'Connector producer interrupted during {args.phase}.', file=sys.stderr)
        return 128 + signo
    if launch_expired:
        print(f'Connector producer deadline reached before {args.phase}.', file=sys.stderr)
        return 124
    if launch_error is not None:
        reason = launch_error.strerror or 'operating system error'
        print(f'Connector producer could not start during {args.phase}: {reason}.', file=sys.stderr)
        return 127 if isinstance(launch_error, FileNotFoundError) else 126
    if expired:
        stop_group(process)
        print(f'Connector producer deadline reached during {args.phase}.', file=sys.stderr)
        return 124
    return status if status >= 0 else 128 - status


if __name__ == '__main__':
    sys.exit(main())
