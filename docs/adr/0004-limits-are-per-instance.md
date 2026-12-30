# 4. Rate limits and circuit breakers are local to an instance

**Context.** Each endpoint has a rate limit, a concurrency limit and a circuit breaker. Several instances could share that state through Redis or PostgreSQL.

**Decision.** Keep the state in memory.

**Consequences.**

- Checks cost nothing and cannot fail.
- With N instances an endpoint can see up to N times its configured rate, and each instance has to discover a dead endpoint on its own.
- After a restart all circuits are closed, so a dead endpoint receives a few extra requests.

These errors are bounded and protect nothing critical: a receiver that is really overloaded answers `429`, and that is honoured through the shared queue. Shared state would add a dependency to the hot path to fix a small inaccuracy.

**Revisit when** a customer needs an exact contractual rate limit.
