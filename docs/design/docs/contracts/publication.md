# Publication and backpressure

```mermaid
flowchart LR
    A["Claim 0 and 1"] --> B["Publish 1"]
    B --> C["Cursor stays at −1"]
    C --> D["Publish 0"]
    D --> E["Cursor advances to 1"]
```

The ring size must be a positive power of two. A factory creates each slot once.
Sequence `n` uses index `n & (size - 1)`. Only the slot index wraps. The sequence
identifies which generation is visible to a reader.

## Claims and batches

`Next(ctx)` waits for capacity. `TryNext` reports `ErrInsufficientCapacity`
immediately. Their `N` variants accept `1 ≤ n ≤ size` and return the inclusive
high sequence. For a batch of four ending at 11, populate slots 8 through 11 and
call `PublishRange(8, 11)`. Every successful claim needs a publication.

`PublishEvent` runs a translator on a claimed slot. Its deferred publication
also runs when translation panics. Consumers may see fields left from a prior
generation. Validate input first and initialize every field that matters.

## When may a producer wrap?

For the default multi-producer mode, `high - size` must be at most the lowest
of the contiguous publication cursor and all registered gates. In the two-slot
example above, claiming 2 would overwrite 0. The claim waits even without
consumers until 0 is published. With a consumer still at −1 it also waits for
that consumer to reach 0.

Use `WithProducerType(ProducerTypeSingle)` only for a single writer that
publishes in claim order. The single-writer path relies on that ordering.

## Low-level integration

A barrier reads the lower of publication and upstream progress. A gate protects
a consumer's slots from overwrite. Register it before publishing with
`AddGatingSequences`. After reading, store progress and call `SignalAll`.
Remove the gate when the consumer has stopped using the ring. Managed
[processors](processing.md) perform these steps.

`wait.NewBlockingStrategy` sleeps on a condition variable. `NewBusySpinStrategy`
yields and polls. After either signals progress, the caller rechecks availability.
Custom strategies must wake on alerts and respect context cancellation.
