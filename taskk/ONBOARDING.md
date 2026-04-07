# 📘 Project Onboarding Guide — Distributed Task Queue
### For someone who has never seen this project before

---

## Table of Contents

1. [What Is This Project?](#1-what-is-this-project)
2. [The Problem It Solves](#2-the-problem-it-solves)
3. [The Big Picture — How It Works](#3-the-big-picture--how-it-works)
4. [Core Concepts You Must Know First](#4-core-concepts-you-must-know-first)
5. [Every File Explained](#5-every-file-explained)
6. [How a Task Travels Through the System](#6-how-a-task-travels-through-the-system)
7. [Redis — The Heart of Everything](#7-redis--the-heart-of-everything)
8. [The Worker — Step by Step](#8-the-worker--step-by-step)
9. [What Happens When a Task Fails](#9-what-happens-when-a-task-fails)
10. [Priority, Delays, and Scheduling](#10-priority-delays-and-scheduling)
11. [Idempotency — Preventing Duplicate Work](#11-idempotency--preventing-duplicate-work)
12. [Metrics and Monitoring](#12-metrics-and-monitoring)
13. [The Benchmark — How Performance Is Measured](#13-the-benchmark--how-performance-is-measured)
14. [Running the Project Locally](#14-running-the-project-locally)
15. [Glossary](#15-glossary)

---

## 1. What Is This Project?

This project is a **Distributed Task Queue** — a system that lets your application hand off slow, heavy, or background work to separate worker processes, so your main app stays fast and responsive.

Think of it like a **restaurant kitchen**:
- The **waiter** (your app) takes the customer's order and writes it on a ticket.
- The **ticket rail** (Redis queue) holds all the pending orders.
- The **cooks** (workers) pick up tickets from the rail, cook the food, and mark the order done.
- The **waiter** can come back later and tell the customer their food is ready.

The waiter never cooks. The kitchen runs independently. This is exactly how a task queue works.

---

## 2. The Problem It Solves

Imagine you run a web app. A user clicks "Send me a report". Generating that report takes 30 seconds.

**Without a task queue:**
```
User clicks button
    ↓
Your server starts generating the report
    ↓  (30 seconds pass — user is stuck waiting)
Report done → response sent
```
Your server is frozen for 30 seconds. Other users get slow responses. If 10 users click at the same time, your server crashes.

**With a task queue:**
```
User clicks button
    ↓
Your server creates a task: "generate_report for user_123"
    ↓  (takes 1 millisecond)
Response sent immediately: "Your report is being prepared!"
    ↓
Meanwhile, a background worker picks up the task
    ↓
Worker generates the report (30 seconds, but user doesn't wait)
    ↓
Worker stores the result. User gets notified.
```

The server responds in 1ms. Workers do the heavy lifting in the background. This is the core value of a task queue.

**Other real use cases:**

| Slow Operation | Why Queue It |
|---|---|
| Sending emails | SMTP servers can be slow or fail |
| Resizing images | CPU-intensive, can take seconds |
| Calling external APIs | Network calls can hang |
| Generating PDFs/reports | Heavy computation |
| Syncing data to another system | Can be retried if it fails |

---

## 3. The Big Picture — How It Works

```
┌─────────────────────────────────────────────────────────────────┐
│                     DISTRIBUTED TASK QUEUE                       │
│                                                                  │
│  ┌──────────────┐    ┌──────────────────┐    ┌───────────────┐  │
│  │   Producer   │    │      REDIS       │    │    Workers    │  │
│  │  (your app)  │───▶│  (the queue)     │───▶│  (executors)  │  │
│  └──────────────┘    └──────────────────┘    └───────────────┘  │
│                              │                        │          │
│                              ▼                        ▼          │
│                      ┌──────────────┐       ┌───────────────┐   │
│                      │  Dead-Letter │       │    Results    │   │
│                      │    Queue     │       │    Storage    │   │
│                      └──────────────┘       └───────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

Three actors:
1. **Producer** — any code that calls `queue.enqueue(...)`. Creates tasks and puts them in Redis.
2. **Redis** — the message broker. Holds all tasks safely until a worker is ready. Acts as shared memory between all processes.
3. **Workers** — independent Python processes that pull tasks from Redis, execute them, and store results.

They are **completely decoupled**. The producer doesn't know which worker will run the task. The worker doesn't know who created the task. Redis is the only shared component.

---

## 4. Core Concepts You Must Know First

### What is Redis?
Redis is an in-memory database that stores data as key-value pairs. It's extremely fast (microsecond reads/writes) and supports special data structures like **Sorted Sets (ZSET)** which are perfect for queues.

### What is a Sorted Set (ZSET)?
A sorted set is like a list, but every item has a **score** (a number). Redis always keeps the set sorted by score. You can pop the item with the lowest score atomically. This is how priority queues work.

```
ZADD my_queue  -10  "task-A"    ← priority 10, score = -10
ZADD my_queue   -5  "task-B"    ← priority 5,  score = -5
ZADD my_queue    0  "task-C"    ← priority 0,  score = 0

ZPOPMIN my_queue  →  "task-A"  (lowest score = highest priority)
```

### What is a Pipeline?
Instead of sending 5 Redis commands one by one (5 round trips), a pipeline batches them all into 1 round trip. Much faster for bulk operations.

### What is a Lua Script?
Redis can run small programs written in Lua directly inside Redis. The entire script runs atomically — no other command can run in between. This eliminates race conditions when multiple workers compete for the same task.

### What is a Race Condition?
If two workers both check "is there a task?" at the same moment and both get "yes", they might both start processing the same task. A Lua script prevents this — only one worker can pop a task at a time.

---

## 5. Every File Explained

```
taskk/
│
├── config.py          ← All settings in one place. Redis host, retries, timeouts, etc.
│                        Override any setting with an environment variable.
│
├── redis_client.py    ← Creates and manages the Redis connection.
│                        Uses a connection pool so workers share connections efficiently.
│                        Has a health check function to verify Redis is reachable.
│
├── logger.py          ← Sets up logging for the whole project.
│                        Supports text format (human-readable) and JSON format
│                        (for log aggregators like ELK/Splunk).
│                        Optionally writes to a rotating log file.
│
├── task_queue.py      ← THE CORE ENGINE. This is where all queue logic lives:
│                        - enqueue() puts tasks into Redis
│                        - dequeue() atomically pops the next task (Lua script)
│                        - complete_task() marks tasks done
│                        - fail_task() handles failures
│                        - requeue_task() schedules retries
│                        - get_metrics() returns performance counters
│
├── worker.py          ← THE EXECUTOR. Runs an infinite loop:
│                        1. Call dequeue() → get a task
│                        2. Find the registered handler function
│                        3. Run handler in a thread with a timeout
│                        4. Call complete_task() or fail_task()
│                        Also runs a heartbeat thread in the background.
│
├── tasks.py           ← TASK DEFINITIONS. Where you write what each task actually does.
│                        send_email_task(), process_image_task(), etc.
│                        Each function receives a payload dict and returns a result dict.
│
├── run_worker.py      ← ENTRY POINT to start a worker process.
│                        Usage: python run_worker.py worker-1
│
├── enqueue_tasks.py   ← SAMPLE PRODUCER. Shows how to enqueue tasks from your app.
│
├── demo.py            ← FULL DEMO. Starts 2 workers in threads, enqueues various tasks,
│                        waits for completion, prints a results summary. Run this first!
│
├── benchmark.py       ← PERFORMANCE TESTS. Measures throughput, latency, concurrency
│                        scaling, and failure recovery. Gives you real numbers.
│
├── cli.py             ← COMMAND-LINE TOOL. Manage the queue from your terminal.
│
├── dashboard.py       ← WEB UI. Flask app that shows queue stats in a browser.
│
├── .env.example       ← CONFIGURATION REFERENCE. Copy to .env and edit.
│
├── Dockerfile         ← CONTAINER DEFINITION. Multi-stage build, non-root user.
│
├── docker-compose.yml ← FULL STACK DEPLOYMENT. One command starts everything.
│
└── tests/
    ├── conftest.py         ← Makes all modules importable during tests.
    ├── test_task_queue.py  ← 30+ tests for TaskQueue, no real Redis needed.
    └── test_worker.py      ← 30+ tests for Worker, fully mocked.
```

---

## 6. How a Task Travels Through the System

### Step 1 — Producer calls enqueue()

```python
queue = TaskQueue()
task_id = queue.enqueue("send_email", {"to": "alice@example.com"}, priority=5)
```

Inside `enqueue()`:
```
1. Idempotency check → GET taskq:idem:{key} → nil (not a duplicate)
2. task_id = uuid4()  e.g. "a3f7c1b2-..."
3. Build task_data dict with id, name, payload, priority, retry_count=0, status=pending
4. Open Redis Pipeline (batches all writes into 1 round trip)
5. HSET taskq:task:{id}  →  stores full task_data as a Redis Hash
6. ZADD taskq:pending  score=-5  member=task_id  (score = -priority)
7. SETEX taskq:idem:{key}  86400  task_id
8. PIPELINE EXEC  →  all 3 commands sent in one network call
9. INCR taskq:metrics:enqueued
10. Return task_id
```

### Step 2 — Worker polls with Lua atomic dequeue

The Lua script does 4 things in one uninterruptible operation:
```
1. ZRANGEBYSCORE taskq:scheduled  -inf  <now>  → find tasks ready to run
2. ZADD each into taskq:pending + ZREM from taskq:scheduled
3. ZPOPMIN taskq:pending  → pop highest-priority task
4. Return task_id
```

Why atomic? If Worker-1 and Worker-2 both call `dequeue()` simultaneously, Redis runs one Lua script at a time. Worker-1 gets task-A, Worker-2 gets task-B. Without Lua, both could get task-A and execute it twice.

### Step 3 — Handler executes in a thread with timeout

```python
result = ThreadPoolExecutor.submit(handler, payload).result(timeout=300)
duration_ms = monotonic()*1000 - start_ms
```

### Step 4 — Completion writes to Redis

```
ZREM  taskq:processing  task_id      ← no longer in progress
HSET  taskq:task:{id}  status=completed
SETEX taskq:result:{id}  86400  JSON  ← result stored for 24h
INCR  taskq:metrics:completed
INCRBYFLOAT taskq:metrics:duration_ms_total  +duration_ms
```

### Step 5 — Producer reads the result

```python
result = queue.get_result(task_id)
# {"task_id": "...", "result": {"status": "sent"}, "success": True, "timestamp": ...}
```

---

## 7. Redis — The Heart of Everything

| Redis Key | Type | What's Stored | Why |
|---|---|---|---|
| `taskq:pending` | ZSET | task_ids scored by `-priority` | ZPOPMIN gives highest priority first |
| `taskq:scheduled` | ZSET | task_ids scored by `execute_at` | Lua promotes them when time arrives |
| `taskq:processing` | ZSET | task_ids scored by `start_time` | Know which tasks are running |
| `taskq:dead_letter` | ZSET | task_ids scored by `fail_time` | Preserve failed tasks |
| `taskq:task:{id}` | HASH | Full metadata + status + priority | Fast field-level updates |
| `taskq:result:{id}` | STRING | JSON result, TTL 24h | Producer reads this |
| `taskq:workers` | HASH | worker_id → JSON heartbeat | Dashboard knows who's alive |
| `taskq:metrics:*` | STRING | Integer/float counters | Throughput and success rate |
| `taskq:idem:{key}` | STRING | Original task_id, TTL 24h | Prevent duplicates |

---

## 8. The Worker — Step by Step

**Two threads run simultaneously in every worker:**

**Thread 1 — Main Loop:**
```
while running:
  task = queue.dequeue()
  if task:  _execute_task(task)
  else:     sleep(1 second)
```

**Thread 2 — Heartbeat (every 10 seconds):**
```
HSET taskq:workers  worker-id  JSON{id, timestamp, status, current_task, stats}
EXPIRE taskq:workers  30 seconds
```
If the worker dies, the heartbeat stops. After 30s the key expires → shown as DEAD in CLI/dashboard.

**Why JSON heartbeats (not `str(dict)`):**
`str({"key": "val"})` produces single-quoted Python syntax — not valid JSON. `json.dumps()` is safe, standard, and readable by any language or monitoring tool.

---

## 9. What Happens When a Task Fails

```
Attempt 1 → Exception raised
  retry_count (0) < MAX_RETRIES (3)? YES
  delay = 2^(0+1) = 2 seconds → ZADD taskq:scheduled

Attempt 2 → Exception raised
  retry_count (1) < MAX_RETRIES (3)? YES
  delay = 2^(1+1) = 4 seconds → ZADD taskq:scheduled

Attempt 3 → Exception raised
  retry_count (2) < MAX_RETRIES (3)? YES
  delay = 2^(2+1) = 8 seconds → ZADD taskq:scheduled

Attempt 4 → Exception raised
  retry_count (3) < MAX_RETRIES (3)? NO
  → ZADD taskq:dead_letter  (task preserved, not lost)
```

**Timeout** → skips retries, goes straight to DLQ (a task that hung once will hang again).
**Unknown handler** → goes straight to DLQ (retrying would always fail).

The Dead-Letter Queue (DLQ) is a hospital for broken tasks. Nothing is deleted. You can inspect, manually retry, or clear them via the CLI.

---

## 10. Priority, Delays, and Scheduling

**Priority:** score in Redis = `-priority`. ZPOPMIN pops lowest score, so priority 10 (score -10) is always popped before priority 5 (score -5).

**Delayed tasks:** go into `taskq:scheduled` with score = `now + delay_seconds`. On every `dequeue()` call, the Lua script checks if any scheduled tasks are ready and moves them to `taskq:pending`.

---

## 11. Idempotency — Preventing Duplicate Work

```python
task_id = queue.enqueue("charge_customer", payload, idempotency_key="charge-123")

# Second call with same key — returns original task_id, no new task created
task_id = queue.enqueue("charge_customer", payload, idempotency_key="charge-123")
```

Works by storing `SETEX taskq:idem:{key}  86400  task_id`. On every enqueue, we check this key first. If it exists, we return the original task_id immediately. The window expires after 24 hours (configurable).

---

## 12. Metrics and Monitoring

**Redis counters** (survive worker restarts):
```
INCR taskq:metrics:enqueued          → total tasks created
INCR taskq:metrics:completed         → total tasks succeeded
INCR taskq:metrics:failed            → total tasks in DLQ
INCRBYFLOAT taskq:metrics:duration_ms_total  → total handler time
```

**Computed on read:**
```
success_rate = completed / (completed + failed) * 100
avg_duration = duration_ms_total / completed
```

**CLI commands:**
```bash
python cli.py status     # queue counts
python cli.py metrics    # success rate, avg latency
python cli.py workers    # live workers with stats
```

---

## 13. The Benchmark — How Performance Is Measured

| Benchmark | What It Measures | How |
|---|---|---|
| `bench_enqueue` | Redis write throughput | `time N enqueues / elapsed` |
| `bench_dequeue` | Redis read throughput | `time N dequeue+complete / elapsed` |
| `bench_concurrency_scaling` | Parallelism benefit | Same 200 tasks with 1, 2, 4 workers. Prints speedup table |
| `bench_true_e2e_latency` | Full pipeline delay | `result["timestamp"] - enqueue_time` per task. Reports Min/P50/P95/Max |
| `bench_failure_recovery` | Retry mechanism | 30% tasks fail on first attempt. Reports `completed / total * 100` |

**Key distinction — two different latency numbers:**
- `avg_duration_ms` in metrics = handler execution time only
- True E2E latency = everything: Redis write + poll interval + handler + Redis result write

---

## 14. Running the Project Locally

```bash
# Install Redis (if not installed)
# Mac: brew install redis && brew services start redis
# Ubuntu: sudo apt install redis-server && sudo service redis start
# Windows: use Docker: docker run -p 6379:6379 redis:7-alpine

cd taskk
pip install -r requirements.txt

# Quickest: run the demo (no separate terminals needed)
python demo.py

# Or manually:
python run_worker.py worker-A    # Terminal 1
python run_worker.py worker-B    # Terminal 2
python enqueue_tasks.py          # Terminal 3
python dashboard.py              # Terminal 4 → http://localhost:5000
python cli.py status             # Terminal 5

# Benchmarks
python benchmark.py

# Tests (no Redis needed)
python -m pytest tests/ -v

# Docker (one command for everything)
docker compose up -d
```

---

## 15. Glossary

| Term | Plain English Meaning |
|---|---|
| **Task** | A unit of work with a name and payload. Like an order ticket. |
| **Queue** | A line of tasks waiting to be processed. |
| **Producer** | Code that creates tasks and puts them in the queue. |
| **Worker** | A process that takes tasks from the queue and executes them. |
| **Handler** | The Python function that does the actual work for a task type. |
| **Payload** | Data passed to a handler. A dict like `{"to": "alice@example.com"}`. |
| **Task ID** | A unique UUID per task. Use it to check status or get result. |
| **Priority** | Higher number = processed sooner. |
| **Delay** | Schedule a task to run in the future. |
| **Retry** | Automatically re-run a failed task after waiting. |
| **Backoff** | Wait longer between each retry (2s, 4s, 8s…). Avoids overwhelming a broken service. |
| **Dead-Letter Queue** | Where tasks go after too many failures. Preserved, not deleted. |
| **Idempotency** | Ensuring the same task isn't created or run twice accidentally. |
| **Heartbeat** | Signal workers send every 10s: "I'm alive." Stops when worker dies. |
| **Pipeline** | Multiple Redis commands batched into one network round trip. |
| **Atomic** | An operation that cannot be interrupted. All-or-nothing. |
| **Lua Script** | Code running inside Redis atomically. Prevents race conditions. |
| **Race Condition** | Two processes interfering because they act at the same time. |
| **Throughput** | Tasks processed per second. |
| **Latency** | Time from creating a task to getting its result. |
| **P95 Latency** | 95% of tasks complete faster than this number. |
| **TTL** | Time To Live. How long before a Redis key auto-expires. |
| **ZSET** | Redis Sorted Set. Items with numeric scores, kept sorted automatically. |
| **ZPOPMIN** | Redis command: remove and return the item with the lowest score. |
| **DLQ** | Dead-Letter Queue (abbreviated). |
| **ACK** | Acknowledge — telling the queue "I finished this task successfully." |

---

*After reading this guide you should be able to understand every file in the codebase, trace a task from creation to completion, explain why each design decision was made, and know what every benchmark number means.*
