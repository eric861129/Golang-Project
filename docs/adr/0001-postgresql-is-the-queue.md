# 1. PostgreSQL is the queue

**Context.** Accepting an event and queueing its deliveries must succeed or fail together. With a separate broker that takes an outbox table and a relay process, because a database commit and a broker publish cannot be atomic.

**Decision.** The `deliveries` table is the queue. Workers claim rows with `FOR UPDATE SKIP LOCKED`. A partial index on `(endpoint_id, next_attempt_at)` keeps one sorted queue per endpoint and covers unfinished rows only.

**Why one queue per endpoint?** The first version had a single queue ordered by due time. With a backlog of 100,000 deliveries for one endpoint and 200 other endpoints waiting, all 48 rows of a claim went to the backlog, although that endpoint could take one. The rest was written back and claimed again. Reading at most `capacity` rows per endpoint fixes both the starvation and the wasted writes.

**Consequences.**

- An event and its deliveries are committed in one transaction. There is no window in which one exists without the other.
- There is one system to run, back up and monitor, and the queue can be inspected with SQL.
- Every state change is a row update, so throughput is bounded by the database and updates create work for autovacuum.
- New work is noticed by the instance that accepted it at once, and by other instances at their next poll (500 ms by default). `LISTEN/NOTIFY` could shorten that if it ever matters.

**Revisit when** the queue needs more than a few thousand deliveries per second, or when a second consumer needs the same event stream.
