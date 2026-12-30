# Hookrelay

[![CI](https://github.com/eric861129/Golang-Project/actions/workflows/ci.yml/badge.svg)](https://github.com/eric861129/Golang-Project/actions/workflows/ci.yml)

A webhook delivery service in Go. It accepts an event once and delivers it, signed, to every subscriber, at least once, even if the process is killed halfway.

[繁體中文](README.zh-TW.md) · [Architecture](docs/architecture.md) · [Decisions](docs/adr) · [API](api/openapi.yaml) · [How AI was used](docs/ai-collaboration.md)

## Why this repository exists

I am a C#/.NET developer, and I had no Go experience when this project started. It is an experiment in the open: how far can someone get in an unfamiliar language by directing an AI agent, when the result has to be proven instead of just looking good?

The code was written by Claude Code. [How AI was used](docs/ai-collaboration.md) says who decided what, what the AI got wrong, how that was found, and what is still unproven.

## What it does

- **No lost events.** An event and its deliveries are stored in one transaction, and `202` is only sent after the commit. A test kills the process while it works and checks that every accepted event arrives.
- **Safe retries.** Exponential backoff with jitter, `Retry-After`, a time limit, and replay for deliveries that were given up.
- **One bad endpoint does not hurt the others.** Each endpoint has its own concurrency limit, rate limit and circuit breaker.
- **Safe to run several instances.** Work is claimed with `SKIP LOCKED` and a lease. Fencing tokens reject results that arrive too late.
- **Signed messages** following [Standard Webhooks](https://www.standardwebhooks.com), with a small Go package for receivers.
- **SSRF protection** that checks the resolved address at connect time, so DNS rebinding does not get around it.
- **Graceful shutdown.** Running requests may finish, and the rest goes back to the queue without losing an attempt.
- **Operations.** Prometheus metrics, health checks, structured logs, and a container image without a shell that does not run as root.

## Try it

You need Docker.

```sh
docker compose up --build --wait
AUTH='Authorization: Bearer local-development-key'

# Subscribe the demo receiver, then publish an event
curl -s localhost:8080/v1/endpoints -H "$AUTH" -d '{"url":"http://receiver:8090"}'
curl -s localhost:8080/v1/events -H "$AUTH" -H 'Idempotency-Key: order-42' \
  -d '{"type":"invoice.paid","payload":{"invoice":42}}'

docker compose logs receiver
curl -s localhost:8080/v1/deliveries -H "$AUTH"
```

A receiver written in Go verifies messages like this:

```go
err := webhook.Verify(r.Header, secret, time.Now(), webhook.DefaultTolerance, body)
```

## Evidence

Every push runs these checks on GitHub Actions. The numbers come from [this run](https://github.com/eric861129/Golang-Project/actions/runs/52693396907); the summary of each run shows its own.

| Claim | Evidence |
| --- | --- |
| Accepted events survive a crash | The process was killed after 151 accepted events. All 300 arrived, with 308 requests. The 8 duplicates are what at-least-once means. |
| It holds together under load | 20,000 of 20,000 deliveries, no duplicates, no bad signatures |
| It copes with failures | The receiver rejected 10% of the requests, and 8,000 of 8,000 deliveries still arrived |
| No data races found | All tests run with the race detector, in random order, against a real PostgreSQL |
| The tests cover the code | 88% of the statements in `internal` and `webhook` |
| The instructions above work | CI runs them |

Light load, one event at a time: 2.7 ms from publishing to arrival (median), 6.2 ms at the 99th percentile. Under full load the latency is seconds, because events are published faster than they can be delivered and wait in the queue.

**Measured, not assumed.** The load test exposed a flaw in the first design of the queue. Three versions were then measured [in turns on one machine](https://github.com/eric861129/Golang-Project/actions/runs/52692963597), three rounds each. Deliveries per second, median and range:

| Version | One endpoint | Four endpoints | Wasted claims, one endpoint |
| --- | ---: | ---: | ---: |
| First design | 446 (421–551) | 2,288 (1,949–3,122) | 9,463–16,761 |
| Claims respect capacity | 978 (967–1,052) | 1,740 (1,689–4,221) | 0 |
| Larger connection pool | 1,131 (1,013–1,138) | 5,069 (1,855–5,217) | 0 |

With one endpoint the first change made the relay 1.9 to 2.3 times as fast in every round. It is then close to the rate limit of 1,000 per second that the test sets for an endpoint, so more was not measurable. With four endpoints the rounds differ so much on a shared CI machine that they prove nothing, neither for the larger pool nor against the first change.

## Where to look first

| If you want to judge | Read |
| --- | --- |
| Concurrency and shutdown | [`internal/dispatch/dispatcher.go`](internal/dispatch/dispatcher.go) |
| The queue | [`internal/postgres/queue.go`](internal/postgres/queue.go) |
| Tests that control time | [`internal/dispatch/dispatcher_test.go`](internal/dispatch/dispatcher_test.go) |
| The crash test | [`cmd/hookrelay/main_test.go`](cmd/hookrelay/main_test.go) |
| Trade-offs | [`docs/adr`](docs/adr) |

## Development

```sh
go vet ./...
HOOKRELAY_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres go test ./...
```

The tests create and drop their own databases on that server. Without the variable the integration tests are skipped. All settings are listed in [`.env.example`](.env.example).

[MIT License](LICENSE)
