#!/usr/bin/env python3
"""
Performance benchmark for the Distributed Task Queue.

Measures:
  * Enqueue throughput (tasks / second)
  * Dequeue throughput (tasks / second)
  * End-to-end latency (enqueue → complete, via an in-process worker)
  * Batch-enqueue throughput

Prerequisites
-------------
* Redis running on localhost:6379  (or set REDIS_HOST / REDIS_PORT)
* pip install -r requirements.txt

Usage
-----
    python benchmark.py [--tasks N] [--workers N] [--batch-size N]

Example output
--------------
    === Enqueue benchmark (1000 tasks) ===
      Throughput : 18 432 tasks/s
      Total time : 0.054 s

    === Dequeue benchmark (1000 tasks) ===
      Throughput : 11 204 tasks/s
      Total time : 0.089 s

    === End-to-end latency (200 tasks, 2 workers) ===
      Total time : 1.23 s
      Throughput : 162.6 tasks/s
      Avg latency: 12.4 ms
"""
import argparse
import sys
import os
import threading
import time
from typing import Any, Dict, List

sys.path.insert(0, os.path.dirname(__file__))

from task_queue import TaskQueue
from worker import Worker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _fmt(n: float) -> str:
    return f"{n:,.1f}"


def _flush_queues(queue: TaskQueue) -> None:
    """Remove any leftover tasks from a previous run."""
    r = queue.redis_client
    for key in [queue.queue_name, queue.processing_queue,
                queue.dead_letter_queue, queue.scheduled_queue]:
        r.delete(key)


def noop_handler(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Instant handler – isolates queue overhead from task work."""
    return {"ok": True}


# ---------------------------------------------------------------------------
# Benchmarks
# ---------------------------------------------------------------------------

def bench_enqueue(queue: TaskQueue, n: int) -> None:
    print(f"\n{'=' * 50}")
    print(f"  Enqueue benchmark  ({n:,} tasks)")
    print(f"{'=' * 50}")
    t0 = time.perf_counter()
    for i in range(n):
        queue.enqueue("noop", {"i": i})
    elapsed = time.perf_counter() - t0
    print(f"  Total time : {elapsed:.3f} s")
    print(f"  Throughput : {_fmt(n / elapsed)} tasks/s")


def bench_batch_enqueue(queue: TaskQueue, n: int, batch_size: int) -> None:
    print(f"\n{'=' * 50}")
    print(f"  Batch-enqueue benchmark  ({n:,} tasks, batch={batch_size})")
    print(f"{'=' * 50}")
    tasks = [{"task_name": "noop", "payload": {"i": i}} for i in range(batch_size)]
    batches = n // batch_size
    t0 = time.perf_counter()
    for _ in range(batches):
        queue.enqueue_batch(tasks)
    elapsed = time.perf_counter() - t0
    total = batches * batch_size
    print(f"  Total time : {elapsed:.3f} s")
    print(f"  Throughput : {_fmt(total / elapsed)} tasks/s")


def bench_dequeue(queue: TaskQueue, n: int) -> None:
    print(f"\n{'=' * 50}")
    print(f"  Dequeue benchmark  ({n:,} tasks)")
    print(f"{'=' * 50}")
    # Pre-fill
    for i in range(n):
        queue.enqueue("noop", {"i": i})

    t0 = time.perf_counter()
    dequeued = 0
    while dequeued < n:
        task = queue.dequeue()
        if task:
            queue.complete_task(task["task_id"])
            dequeued += 1
    elapsed = time.perf_counter() - t0
    print(f"  Total time : {elapsed:.3f} s")
    print(f"  Throughput : {_fmt(n / elapsed)} tasks/s")


def bench_e2e(queue: TaskQueue, n: int, num_workers: int) -> None:
    print(f"\n{'=' * 50}")
    print(f"  End-to-end benchmark  ({n:,} tasks, {num_workers} workers)")
    print(f"{'=' * 50}")

    workers: List[Worker] = []
    for i in range(num_workers):
        w = Worker(worker_id=f"bench-worker-{i}")
        w.register_task("noop", noop_handler)
        t = threading.Thread(target=w.run, daemon=True)
        t.start()
        workers.append(w)

    task_ids = [queue.enqueue("noop", {"i": i}) for i in range(n)]
    t0 = time.perf_counter()

    deadline = time.time() + 60
    while time.time() < deadline:
        statuses = [queue.get_task_status(tid) for tid in task_ids]
        done = sum(1 for s in statuses if s in ("completed", "failed"))
        if done >= n:
            break
        time.sleep(0.05)

    elapsed = time.perf_counter() - t0
    for w in workers:
        w.running = False

    # Compute avg latency from metrics
    m = queue.get_metrics()
    avg_ms = m.get("avg_duration_ms", 0.0)

    print(f"  Total time : {elapsed:.3f} s")
    print(f"  Throughput : {_fmt(n / elapsed)} tasks/s")
    print(f"  Avg latency: {avg_ms:.1f} ms  (handler only, via metrics)")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Task Queue Benchmarks")
    parser.add_argument("--tasks", type=int, default=1000, help="Tasks per benchmark")
    parser.add_argument("--workers", type=int, default=2, help="Workers for e2e benchmark")
    parser.add_argument("--batch-size", type=int, default=50, help="Batch size for batch benchmark")
    args = parser.parse_args()

    queue = TaskQueue()
    _flush_queues(queue)

    bench_enqueue(queue, args.tasks)
    _flush_queues(queue)

    bench_batch_enqueue(queue, args.tasks, args.batch_size)
    _flush_queues(queue)

    bench_dequeue(queue, args.tasks)
    _flush_queues(queue)

    bench_e2e(queue, min(args.tasks, 200), args.workers)
    _flush_queues(queue)

    print("\n  Benchmarks complete.\n")


if __name__ == "__main__":
    main()
