#!/usr/bin/env python3
"""parallel - Run commands in parallel with output control.

One file. Zero deps. Parallelize anything.

Usage:
  parallel.py "cmd1" "cmd2" "cmd3"          → run all in parallel
  parallel.py -j 4 "cmd1" ... "cmd10"       → max 4 concurrent
  parallel.py --fail-fast "cmd1" "cmd2"     → stop on first failure
  parallel.py --quiet "cmd1" "cmd2"         → suppress output
  echo -e "cmd1\\ncmd2" | parallel.py -      → commands from stdin
"""

import argparse
import subprocess
import sys
import threading
import time


def run_cmd(cmd: str, idx: int, results: list, lock: threading.Lock,
            quiet: bool = False, prefix: bool = True):
    start = time.monotonic()
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=300)
        elapsed = time.monotonic() - start
        with lock:
            results[idx] = {"cmd": cmd, "rc": r.returncode, "time": elapsed,
                           "stdout": r.stdout, "stderr": r.stderr}
            if not quiet:
                tag = f"[{idx+1}]" if prefix else ""
                if r.stdout.strip():
                    for line in r.stdout.strip().split("\n"):
                        print(f"  {tag} {line}")
                if r.stderr.strip() and r.returncode != 0:
                    for line in r.stderr.strip().split("\n"):
                        print(f"  {tag} ⚠ {line}", file=sys.stderr)
    except subprocess.TimeoutExpired:
        elapsed = time.monotonic() - start
        with lock:
            results[idx] = {"cmd": cmd, "rc": 124, "time": elapsed, "stdout": "", "stderr": "timeout"}


def main():
    p = argparse.ArgumentParser(description="Run commands in parallel")
    p.add_argument("commands", nargs="*")
    p.add_argument("-j", "--jobs", type=int, default=0, help="Max concurrent (0=unlimited)")
    p.add_argument("--fail-fast", action="store_true")
    p.add_argument("-q", "--quiet", action="store_true")
    p.add_argument("--no-prefix", action="store_true")
    args = p.parse_args()

    commands = list(args.commands)
    if not commands or commands == ["-"]:
        commands = [l.strip() for l in sys.stdin if l.strip()]
    if not commands:
        p.print_help()
        return 1

    results = [None] * len(commands)
    lock = threading.Lock()
    max_jobs = args.jobs or len(commands)
    start = time.monotonic()

    semaphore = threading.Semaphore(max_jobs)
    threads = []
    failed = threading.Event()

    def worker(cmd, idx):
        semaphore.acquire()
        try:
            if args.fail_fast and failed.is_set():
                with lock:
                    results[idx] = {"cmd": cmd, "rc": -1, "time": 0, "stdout": "", "stderr": "skipped"}
                return
            run_cmd(cmd, idx, results, lock, args.quiet, not args.no_prefix)
            if results[idx] and results[idx]["rc"] != 0:
                failed.set()
        finally:
            semaphore.release()

    for i, cmd in enumerate(commands):
        t = threading.Thread(target=worker, args=(cmd, i))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    total = time.monotonic() - start
    succeeded = sum(1 for r in results if r and r["rc"] == 0)
    failed_n = sum(1 for r in results if r and r["rc"] != 0 and r["rc"] != -1)
    skipped = sum(1 for r in results if r and r["rc"] == -1)

    if not args.quiet:
        print(f"\n  ✅ {succeeded} succeeded, ❌ {failed_n} failed", end="")
        if skipped:
            print(f", ⏭ {skipped} skipped", end="")
        print(f" ({total:.1f}s total)")

    return 1 if failed_n else 0


if __name__ == "__main__":
    sys.exit(main())
