# 5. Few dependencies

**Decision.** Use the standard library for routing (`net/http` patterns), logging (`log/slog`), encryption and tests. Wire dependencies by hand in `internal/app`. Direct dependencies are limited to:

| Module | Why it is not written here |
| --- | --- |
| `jackc/pgx` | The PostgreSQL driver |
| `prometheus/client_golang` | The reference implementation of the metrics format |
| `golang.org/x/time/rate` | A well tested token bucket |
| `golang.org/x/sync/errgroup` | Running components that stop together |
| `google/uuid` | Time ordered UUIDs |

There is no web framework, ORM, DI container, mocking library or assertion library.

**Consequences.** SQL is written by hand, which this project wants: the claim query is its most important line of code. Migrations are forward-only SQL files applied by about 40 lines of Go. A schema that needs rollbacks or branching migrations should switch to a dedicated tool.
