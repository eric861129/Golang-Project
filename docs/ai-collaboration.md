# How AI was used

[繁體中文](ai-collaboration.zh-TW.md)

This project was built by directing an AI agent, Claude Code with the model Claude Opus 5.6, on 30 December 2026. This page exists so that a reader can judge the method and not only the result.

## Who did what

| | Person | AI |
| --- | --- | --- |
| Goal | Set it: show what AI-directed work can achieve in a language I had not used | |
| Subject | Chose the webhook service from three proposals | Proposed the options with their trade-offs |
| Architecture and decisions | | Wrote the design and the [decision records](adr) |
| Code, tests, documents | | Wrote all of them |
| Where to compile and test | Decided | Reported what blocked it and what each option costs |
| Publishing | Approved it | Committed and pushed |

I did not write any Go in this repository. Read it as evidence of directing, delegating and verifying, not as evidence of years of Go.

## How the result is checked

Code from an AI looks right whether it is or not. So nothing here rests on its appearance:

1. **An outside reference.** The signature is tested against the vector published by Standard Webhooks. Its expected value was also computed separately with Node.js, so that the Go code is not its own judge.
2. **Properties, not examples.** Fuzz tests state what must hold for any input: a message that was not signed is never accepted, and a retry is never immediate and never later than the cap.
3. **The real thing.** Storage is tested against a real PostgreSQL, including eight workers that compete for the same rows. Nothing is mocked there.
4. **Simulated time.** Retries, leases and shutdown run in `testing/synctest`, so an hour of retries takes milliseconds and does not depend on the speed of the machine.
5. **Destruction.** One test starts the real program, kills it while it is working, starts it again and compares what was accepted with what arrived.
6. **A machine that is not mine.** GitHub Actions runs all of it with the race detector, a linter that also enforces the dependency rule, a vulnerability scan and a load test.

## What the AI got wrong

The code compiled at the first attempt and the first complete test run was green. That says little: the most serious defect was found after that, by measuring.

| Mistake | How it was found | Result |
| --- | --- | --- |
| **The queue starved healthy endpoints.** A claim took the oldest rows, whoever they belonged to. With a backlog for one endpoint, workers claimed rows that could not be sent and wrote them back, 17,494 times for 10,000 deliveries. | A doubt while re-reading the code, confirmed by the load test and by an experiment in PostgreSQL | Claims now respect the free capacity of each endpoint: no wasted claims ([ADR 1](adr/0001-postgresql-is-the-queue.md)) |
| **The fix had a race.** It only woke the dispatcher when an endpoint had been full. If two requests ended together, that endpoint could sit idle until the next poll. | Reading the new code again before the commit. The tests are not guaranteed to catch it | The dispatcher wakes up after every request |
| **The database pool had the default size**, 4 connections for 64 workers on a small machine. | Looking for the next limit after the load test, then checking the source of the driver | Its own setting, 24 by default |
| **A wrong conclusion was close.** After the fix, throughput more than doubled, but so did a scenario that the fix hardly touches. The second CI machine was simply faster. | The number looked too good | A [workflow](../.github/workflows/compare.yml) that measures revisions in turns on one machine |
| **CI hid information.** A lint finding stopped the job before the tests, and a path filter skipped the very first push. | The first runs | Independent jobs |

## What is not proven

- The service has never run in production, and nobody but the AI has reviewed the whole code.
- The load test runs the relay, the database and the receiver on one shared CI machine. It shows that the system holds together, not how fast it can be.
- Several instances are covered by tests of the queue, but not by a test with several complete processes under load.
