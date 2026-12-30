"""Run a cancellable producer phase with its assigned budget."""

import argparse
import errno
import os
import signal
import subprocess
import sys
import time


# Bound cancellation detection without throwing from a signal handler.
WAIT_POLL_SECONDS = 0.1
WAIT_FLAGS = os.WEXITED | os.WNOHANG | os.WNOWAIT


if hasattr(os, 'waitid'):
    def observed_exit(pid):
        info = os.waitid(os.P_PID, pid, WAIT_FLAGS)
        if info is not None:
            return info.si_status if info.si_code == os.CLD_EXITED else -info.si_status
elif sys.platform == 'darwin':
    # CPython on macOS omits os.waitid. Darwin still exposes the POSIX call.
    import ctypes

    class DarwinSiginfo(ctypes.Structure):
        _fields_ = [
            ('signo', ctypes.c_int), ('error', ctypes.c_int), ('code', ctypes.c_int),
            ('pid', ctypes.c_int), ('uid', ctypes.c_uint), ('status', ctypes.c_int),
            ('address', ctypes.c_void_p), ('value', ctypes.c_void_p), ('band', ctypes.c_long),
            ('reserved', ctypes.c_ulong * 7),
        ]

    waitid = ctypes.CDLL(None, use_errno=True).waitid
    waitid.argtypes = (ctypes.c_int, ctypes.c_uint, ctypes.POINTER(DarwinSiginfo), ctypes.c_int)
    waitid.restype = ctypes.c_int

    def observed_exit(pid):
        info = DarwinSiginfo()
        if waitid(os.P_PID, pid, ctypes.byref(info), WAIT_FLAGS) == -1:
            error = ctypes.get_errno()
            if error != errno.EINTR:
                raise OSError(error, os.strerror(error))
        elif info.pid:
            return info.status if info.code == os.CLD_EXITED else -info.status
else:
    raise RuntimeError('Connector producer requires waitid with WNOWAIT.')


def signal_group(process, signo):
    try:
        os.killpg(process.pid, signo)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return True


def stop_group(process):
    # Keep the leader waitable so the kernel cannot reuse its PID before the last group signal.
    signal_group(process, signal.SIGTERM)
    deadline = time.monotonic() + 5
    while observed_exit(process.pid) is None and time.monotonic() < deadline:
        time.sleep(WAIT_POLL_SECONDS)
    # Descendants can still be handling TERM when the leader exits.
    signalled = signal_group(process, signal.SIGKILL)
    if signalled or observed_exit(process.pid) is not None:
        process.wait()
    else:
        print('Could not signal the connector producer process group during cleanup.', file=sys.stderr)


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
            status = observed_exit(process.pid)
            if status is not None:
                break
            timeout = WAIT_POLL_SECONDS
            if deadline_ns is not None:
                remaining = deadline_ns - time.clock_gettime_ns(time.CLOCK_MONOTONIC)
                if remaining <= 0:
                    break
                timeout = min(timeout, remaining / 1_000_000_000)
            time.sleep(timeout)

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
    if status:
        stop_group(process)
    else:
        process.wait()
    return status if status >= 0 else 128 - status


if __name__ == '__main__':
    sys.exit(main())
