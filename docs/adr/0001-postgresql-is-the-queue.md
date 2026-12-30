# 1. PostgreSQL is the queue

**Context.** Accepting an event and queueing its deliveries must succeed or fail together. With a separate broker that takes an outbox table and a relay process, because a database commit and a broker publish cannot be atomic.

**Decision.** The `deliveries` table is the queue. Workers claim rows with `FOR UPDATE SKIP LOCKED`. A partial index covers unfinished rows only.

**Consequences.**

- An event and its deliveries are committed in one transaction. There is no window in which one exists without the other.
- There is one system to run, back up and monitor, and the queue can be inspected with SQL.
- Every state change is a row update, so throughput is bounded by the database and updates create work for autovacuum.
- New work is noticed by the instance that accepted it at once, and by other instances at their next poll (500 ms by default). `LISTEN/NOTIFY` could shorten that if it ever matters.

**Revisit when** the queue needs more than a few thousand deliveries per second, or when a second consumer needs the same event stream.
