# 2. At-least-once delivery with leases and fencing tokens

**Context.** A process can die after sending a request and before saving the result. The relay cannot know whether the receiver got the message, so it must choose between possibly losing it and possibly sending it twice.

**Decision.** Deliver at least once.

- A claim moves `next_attempt_at` to the end of a lease. If the worker dies, the row becomes due again by itself. There is no heartbeat and no cleanup job.
- Every claim increments `claim_seq`. Saving a result requires the number that was current when the work was claimed, so a worker that was paused past its lease cannot overwrite the result of its successor.
- The configuration is rejected at startup unless the lease is longer than the send timeout plus the time allowed for saving.
- All attempts carry the same `Webhook-Id`, so receivers can drop duplicates.

**Consequences.** Receivers must be idempotent, as with every webhook provider. After a crash, the interrupted deliveries wait for the rest of their lease (60 s by default). Delivery order is not guaranteed: a failed delivery is overtaken while it waits for its retry.
