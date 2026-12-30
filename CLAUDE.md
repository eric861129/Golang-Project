# Working on Hookrelay

Webhook delivery service in Go with PostgreSQL. Read `docs/architecture.md` first and `docs/adr/` before changing a design decision.

## Check your work

```sh
gofmt -l .                 # must print nothing
go vet ./...
go test -shuffle=on ./...  # add -race where cgo is available
```

Integration tests need a server on which they may create databases:
`HOOKRELAY_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres`.
Without it they are skipped. Do not report a change to `internal/postgres` or `internal/dispatch` as tested when they were.

## Rules that the tests rely on

- `internal/domain` does no I/O. `internal/relay` and `internal/dispatch` must not import `internal/postgres`. The linter checks both.
- Every statement that ends a claim is guarded by `claim_seq`. A statement without that guard is a bug.
- Scheduling uses the database clock. Pass durations to the store, not times.
- The payload is signed and sent byte for byte. Never decode and re-encode it.
- Remote input (response bodies, error texts) goes through `storable` before it is saved.
- Never log or return a secret, a payload, or the query string of an endpoint URL.
- Tests that involve time use `testing/synctest`, not `time.Sleep` in real time. The exceptions are the PostgreSQL lease tests, because the database has its own clock.

## Style

- Standard library first. A new dependency needs a line in `docs/adr/0005-few-dependencies.md`.
- Interfaces are declared by the package that uses them.
- Comments explain why, not what.
- When behaviour changes, update `api/openapi.yaml` and `docs/architecture.md` in the same commit.
