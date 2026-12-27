#!/usr/bin/env python3
"""Wait for an authenticated SQL result, retaining the last real failure."""
import argparse
import subprocess
import sys
import time


def wait_sql(command, expected, timeout, interval=1):
    deadline = time.monotonic() + timeout
    last = "no SQL probe completed"
    while time.monotonic() < deadline:
        try:
            result = subprocess.run(command, capture_output=True, text=True,
                                    timeout=min(10, deadline - time.monotonic()))
            if result.returncode == 0 and result.stdout.strip() == expected:
                return
            last = (f"exit {result.returncode}: stdout={result.stdout.strip()!r} "
                    f"stderr={result.stderr.strip()!r}")
        except subprocess.TimeoutExpired as error:
            last = f"SQL probe timed out: stdout={error.stdout!r} stderr={error.stderr!r}"
        except OSError as error:
            last = f"SQL probe could not execute: {error}"
        time.sleep(min(interval, max(0, deadline - time.monotonic())))
    raise RuntimeError(f"SQL readiness timeout after {timeout}s; last probe: {last}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--expected", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    if args.timeout <= 0 or not command:
        parser.error("positive timeout and a SQL command are required")
    try:
        wait_sql(command, args.expected, args.timeout)
    except RuntimeError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
