# Architecture

Hookrelay accepts events from a producer and delivers each one to every subscribed endpoint, at least once.

## Packages

```mermaid
flowchart LR
    producer([Producer]) -->|POST /v1/events| httpapi

    subgraph process[hookrelay process]
        httpapi --> relay[relay<br/>use cases]
        relay -->|wake| dispatch[dispatch<br/>workers, limits, breaker]
        dispatch --> httpsender
        httpsender --> safehttp[safehttp<br/>SSRF guard]
    end

    relay --> postgres[(PostgreSQL)]
    dispatch --> postgres
    safehttp -->|signed POST| receiver([Receiver])
```

| Package | Responsibility |
| --- | --- |
| `webhook` | Signs and verifies messages. The only public package: receivers import it. |
| `internal/domain` | Types, delivery states and the retry policy. No I/O. |
| `internal/relay` | Use cases behind the API, input validation. |
| `internal/dispatch` | Claims work, limits concurrency, shuts down gracefully. |
| `internal/httpsender` | One HTTP attempt and what its result means. |
| `internal/safehttp` | HTTP client that only reaches public addresses. |
| `internal/breaker` | Circuit breaker per endpoint. |
| `internal/postgres` | Storage and the queue. |
| `internal/httpapi` | Routes, authentication, error format. |
| `internal/app` | Wiring and life cycle. |

`relay` and `dispatch` define the interfaces they need, and `postgres` satisfies them. Neither knows about PostgreSQL. The linter enforces this (`depguard` in `.golangci.yml`).

## Life of a delivery

```mermaid
stateDiagram-v2
    [*] --> pending: event published
    pending --> delivering: claimed with a lease
    delivering --> succeeded: 2xx
    delivering --> pending: failed, retry later
    delivering --> pending: endpoint busy, throttled or cut off
    delivering --> delivering: lease ran out, claimed again
    delivering --> dead: attempts used up, 410, blocked address or expired
    succeeded --> pending: replay
    dead --> pending: replay
```

1. **Publish.** One transaction stores the event and a delivery per subscriber. The API answers `202` after the commit.
2. **Claim.** The dispatcher claims as many due deliveries as it has free workers, never more, and per endpoint only as many as that endpoint can take right now. The backlog of one endpoint therefore cannot fill a claim and hide the others.
3. **Admit.** Each endpoint has a concurrency limit, a rate limit and a circuit breaker. They determine the capacity used in step 2. A delivery that is refused anyway, for example the first ones for an endpoint with a very low rate limit, returns to the queue without losing an attempt.
4. **Send.** The payload is signed and sent byte for byte as it was received.
5. **Record.** One statement stores the attempt and the next state, guarded by the fencing token.

## What happens when something fails

| Failure | Result |
| --- | --- |
| The process is killed | Its deliveries return when their lease runs out. Receivers may see duplicates. |
| `SIGTERM` | No new claims. Running requests get `DRAIN_TIMEOUT` to finish, the rest return to the queue immediately. |
| The database is down | Publishing fails with `500`, so the producer retries. `/readyz` fails, `/healthz` does not. |
| The producer gets no response | It repeats the request with the same `Idempotency-Key`. The event is stored once. |
| An endpoint is down | Retries back off exponentially with jitter. The circuit opens after repeated failures. |
| An endpoint is slow | It can occupy at most `ENDPOINT_CONCURRENCY` workers. |
| Two workers hold the same delivery | Only the result of the latest claim is accepted. |
| A stored secret cannot be decrypted | Only the deliveries of that endpoint fail. Nothing is sent unsigned. |

## Known limits

- A claim looks at every active endpoint once. That takes about 1 ms for 1,000 endpoints, independent of the backlog, but it grows with the number of endpoints.
- No ordering guarantee, by design ([ADR 2](adr/0002-leases-and-fencing-tokens.md)).
- Limits and breakers are per instance ([ADR 4](adr/0004-limits-are-per-instance.md)).
- One set of API keys, no tenants.
- A secret cannot be rotated without registering the endpoint again.
- Finished deliveries are kept forever. A production setup needs a retention job or partitions.
