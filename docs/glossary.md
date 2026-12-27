# Technical Glossary — Distributed Job Scheduling & Execution Platform

This glossary explains the core distributed systems and backend engineering terms used across `PROJECT_BLUEPRINT.md` and `docs/requirements.md`. Each term includes a beginner-friendly definition, how it applies to this project, and a common pitfall to avoid.

---

## Core Required Terminology

### 1. Distributed Systems
- **Plain-English Definition:** A system made of multiple independent computers or processes that communicate over a network and coordinate to act like one reliable application.
- **In This Project:** The API server, Scheduler/Outbox Relay, Kafka brokers, PostgreSQL, Redis, and Worker nodes are separate processes that can run on different machines and fail independently.
- **Common Pitfall:** Assuming the network is always fast and reliable, or that two services always see the exact same clock and state at the exact same instant.

### 2. Job Scheduling
- **Plain-English Definition:** The process of deciding *when* a task should run (immediately, at a future timestamp, or repeatedly on a schedule) and triggering it at the right time.
- **In This Project:** Our **Scheduler** polls PostgreSQL for jobs where `nextRunAt <= now()` and claims them atomically.
- **Common Pitfall:** Confusing *scheduling* (deciding when a job is due) with *dispatching/execution* (sending and running the job right now). Also, Kafka is **not** our delayed scheduler.

### 3. Message Broker
- **Plain-English Definition:** An intermediary system that receives messages (events/tasks) from producers and reliably delivers them to consumers asynchronously, decoupling the sender from the receiver.
- **In This Project:** **Apache Kafka** acts as the message broker carrying job-dispatch events, status events, and dead-letter events between the Scheduler/Relay and Workers.
- **Common Pitfall:** Treating a message broker as a permanent relational database for querying complex job state or cancelling future scheduled jobs.

### 4. Kafka Topic
- **Plain-English Definition:** A named category or feed in Kafka where producers publish related events and consumers subscribe to read them (similar to a folder or log stream).
- **In This Project:** Logical streams such as job dispatch events, job status/audit events, and dead-letter queue (DLQ) events.
- **Common Pitfall:** Putting unrelated event types with completely different processing speeds or retention needs into a single topic without clear contracts.

### 5. Kafka Partition
- **Plain-English Definition:** A single ordered, append-only log slice inside a Kafka topic. Splitting a topic into multiple partitions allows Kafka to store and process messages in parallel.
- **In This Project:** Multiple partitions allow multiple worker instances to consume ready-to-run job dispatch events concurrently. Ordering is guaranteed only **within a single partition**, not across the entire topic.
- **Common Pitfall:** Picking a poor partition key (like one constant value), which sends every message to a single partition and creates a bottleneck.

### 6. Consumer Group
- **Plain-English Definition:** A group of consumer instances sharing the same group ID that cooperate to read a Kafka topic; each partition is assigned to only one consumer in the group at a time.
- **In This Project:** Multiple **Worker** replicas join the same consumer group to share job execution load horizontally. Adding more workers up to the partition count increases parallelism.
- **Common Pitfall:** Deploying 10 workers on a topic with only 3 partitions — 7 workers will sit idle because Kafka assigns at most one consumer per partition per group.

### 7. Distributed Worker
- **Plain-English Definition:** One of many independent background processes that pull tasks from a queue/broker, execute the work, and report outcomes back to the central source of truth.
- **In This Project:** Stateless Node.js + TypeScript worker processes that consume Kafka dispatch events, verify job state/leases in PostgreSQL, run registered handlers, send heartbeats, and report results.
- **Common Pitfall:** Assuming a worker cannot die mid-task or accidentally running two competing handlers because a worker paused and lost its lease.

### 8. Idempotency
- **Plain-English Definition:** A property where performing the same operation once or multiple times produces the exact same end result without unwanted duplicate effects.
- **In This Project:** Applied in two places: (1) API job creation uses a unique `idempotencyKey` so HTTP retries don't create duplicate jobs; (2) workers check job state and unique attempt/fencing constraints so duplicate Kafka messages don't re-run a `COMPLETED` or `CANCELLED` job.
- **Common Pitfall:** Assuming "Kafka didn't crash, so each message will only arrive once." Network retries always create duplicates in real distributed systems.

### 9. At-Least-Once Delivery
- **Plain-English Definition:** A delivery guarantee meaning every message will be delivered one or more times — never silently lost — though duplicates may occasionally occur after failures or retries.
- **In This Project:** The Outbox Relay + Kafka + Worker consumer pipeline guarantees **at-least-once delivery**, paired with idempotency checks to stay safe under duplicates.
- **Common Pitfall:** Claiming "exactly-once execution" for arbitrary external side effects (like sending an email or calling a third-party API) without an end-to-end idempotent protocol on both sides.

### 10. Dead Letter Queue (DLQ)
- **Plain-English Definition:** A special storage/topic holding messages or jobs that repeatedly failed processing and cannot succeed automatically, so they stop blocking healthy work and can be inspected later.
- **In This Project:** Jobs that exhaust `maxAttempts` or hit non-retryable/poison-pill errors transition to `DEAD_LETTERED` in PostgreSQL and are routed to a dedicated Kafka DLQ topic for operator review and optional manual replay.
- **Common Pitfall:** Deleting failed jobs silently or leaving them retrying forever, which hides bugs and wastes CPU/network capacity.

### 11. Retry Policy
- **Plain-English Definition:** A defined set of rules controlling whether, how many times, and how long to wait before trying a failed job again.
- **In This Project:** Bounded `maxAttempts`, transient vs. permanent error classification, and **exponential backoff with jitter** (waiting progressively longer with a small random offset to avoid overwhelming a recovering dependency).
- **Common Pitfall:** Using tight, immediate, infinite retries — this causes "retry storms" that can turn a brief outage into a full system collapse.

### 12. Distributed Locking
- **Plain-English Definition:** A coordination mechanism that ensures only one process across multiple machines holds exclusive access to a shared resource or task at a given time.
- **In This Project:** Primary safety comes from PostgreSQL transactional row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`) and lease columns with fencing tokens; Redis may be used for lightweight, short-lived coordination where durability is not required.
- **Common Pitfall:** Relying solely on a naive Redis `SET NX` lock for critical correctness without handling lock expiration/clock skew — if a lock expires while the holder is still paused, two processes can act at once.

### 13. Race Condition
- **Plain-English Definition:** A bug where the final result depends on the unpredictable timing or interleaving of two or more concurrent operations.
- **In This Project:** Examples include two schedulers claiming the same due job at once, a user cancelling a job at the exact millisecond a worker starts it, or a slow worker overwriting a newer retry attempt.
- **Common Pitfall:** Checking a row's status in application memory (`if (job.status === 'SCHEDULED')`) and then issuing a blind `UPDATE` without a `WHERE status = 'SCHEDULED'` guard or transaction lock.

### 14. Horizontal Scaling
- **Plain-English Definition:** Adding more server/process instances side by side ("scaling out") rather than just buying a bigger single machine ("scaling up").
- **In This Project:** Running multiple stateless API, Scheduler, and Worker containers behind Kubernetes Deployments/HPAs so load is shared across instances.
- **Common Pitfall:** Storing sessions, locks, or scheduled timers in local process memory, which breaks the moment you run a second replica.

### 15. Transactional Outbox
- **Plain-English Definition:** A reliability pattern where instead of updating a database and publishing a message broker event in two separate steps, you save the event into an `outbox` table inside the **same database transaction**. A separate relay reads unpublished rows and forwards them to the broker.
- **In This Project:** When the Scheduler claims a due job, it updates the job to `QUEUED` and inserts a dispatch event into the PostgreSQL outbox table atomically. The Outbox Relay then publishes to Kafka and marks the row published.
- **Common Pitfall:** Doing `await db.update(...)` followed by `await kafka.send(...)` — if the process crashes right between those two lines, the job is stuck in `QUEUED` forever with no Kafka message ever sent.

### 16. Worker Heartbeat
- **Plain-English Definition:** A small periodic "I am still alive" signal sent by a running worker process so the platform knows it has not crashed or hung.
- **In This Project:** Workers send regular heartbeats (updating liveness visibility and renewing active job leases). If heartbeats stop and a lease expires, the recovery sweeper assumes the worker failed and recovers its in-flight jobs.
- **Common Pitfall:** Only sending heartbeats from a separate timer while the main event loop or job execution is completely deadlocked (or setting heartbeat/lease timeouts too tight, causing false failovers during brief network blips).

### 17. Fault Tolerance
- **Plain-English Definition:** A system's ability to keep operating safely and recover automatically when individual components crash, slow down, or disconnect.
- **In This Project:** Achieved through durable PostgreSQL storage, transactional outbox, at-least-once Kafka delivery, bounded retries, lease expiration recovery, DLQ isolation, graceful shutdown, and Redis degradation handling.
- **Common Pitfall:** Confusing *high availability* (staying online right now) with *fault tolerance* (surviving and recovering cleanly from partial failures without data loss).

---

## Supplementary Related Terms

### Lease & Fencing Token
- A **lease** grants a worker temporary ownership of a job until `leaseExpiresAt`. A **fencing token** is a monotonically increasing number incremented on each new claim; PostgreSQL rejects writes from any older worker presenting a stale token, stopping "zombie workers" from corrupting newer attempts.

### Dual-Write Problem
- The failure mode caused by trying to update two independent systems (e.g., PostgreSQL and Kafka) without a shared atomic transaction. Solved here by the **Transactional Outbox** pattern.

### Poison-Pill Message
- A malformed or consistently fatal job payload that crashes or permanently fails workers on every attempt. Isolated by bounded retries and routed to the **Dead Letter Queue (DLQ)**.

### Backpressure
- Deliberately slowing down incoming work (e.g., pausing Kafka polling or rate-limiting API requests) when downstream workers or PostgreSQL are near capacity, instead of letting memory or queues grow unbounded until the system crashes.

### Correlation ID
- A unique identifier created when a request enters the API and propagated across PostgreSQL rows, Kafka message headers, worker logs, and Socket.IO updates so engineers can trace one job's entire asynchronous journey.
