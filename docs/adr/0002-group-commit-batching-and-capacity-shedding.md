# ADR 0002: Group-Commit Batching, Backpressure, and Capacity Shedding

## Context

`src/broker.ts` batches concurrent `push`, `claim`, `heartbeat`, and `complete` requests into a single conditional R2 write, while running inside Cloudflare Workers' 128 MB isolate memory ceiling and enforcing `MAX_QUEUE_BYTES` and `MAX_REQUEST_BYTES`.

## Decisions

### 1. Type-erased `PendingCommand` closures for heterogeneous batching

Each mutation kind produces its own result type. `PendingCommand.prepare(now)` captures a mutation and its caller's typed `Deferred` in a closure. `planBatch` gives that closure a typed function for applying the mutation. The closure returns the effect that resolves the `Deferred`, so the batch can hold a single array of delivery effects. The broker runs those effects after it settles the commit.

### 2. Atomic batch drain and loop termination

In `flushLoop`, draining `pending` and clearing `idle` happen in a single `Ref.modify` step. When `pending` is empty, `idle` becomes `undefined` atomically, guaranteeing that any command enqueued after the last batch always starts a new flush loop instead of stranding without an active worker fiber.

### 3. Generate one `JobId` per `push` across attempts

`Broker.push` allocates `ids.newJobId()` once outside the `(now) => ...` mutation closure so the replays that shed work and the commit retries always refer to the same job identifier.

### 4. Bound in-memory waiting payloads and stream request bodies

- `enqueue` rejects new commands with `Overloaded` (`503`) once `pending.length >= maxPendingMutations` or, for a push, `pending.length > 0 && pendingBytes + bytes > maxQueueBytes`. Claims, heartbeats, and completions carry no payload, so an oversized push that is already waiting does not turn them away. Payloads beyond `MAX_QUEUE_BYTES` cannot fit in one commit anyway, and capping them prevents a burst of large pushes from exhausting isolate memory.
- `readJson` in `src/index.ts` reads `request.body` through `Stream.fromReadableStream` and fails as soon as received bytes exceed `MAX_REQUEST_BYTES`; failing the stream cancels the underlying reader so an oversized request body is never buffered to completion.

### 5. Shedding priority under `MAX_QUEUE_BYTES`

`MAX_QUEUE_BYTES` limits the admission of new jobs and extra leases. It never fails a batch. A lease makes a job larger, so if the cap could fail a claim, a queue filled with pending jobs could never be claimed, completed, or shrunk again.

`planBatch` in `src/model.ts` measures the serialized write, including its commit id. When the write exceeds `MAX_QUEUE_BYTES`, the planner sheds state in priority order:

1. **Oldest completed jobs first.** `draft.completed` is kept append-only in completion order, so slicing from the front drops the oldest retained completions. Completed entries only record finished work for best-effort idempotency, whereas a queue full of completed records must still accept and lease live work.
2. **New pushes in arrival order, preserving smaller pushes that fit.** Each newly added push is kept while remaining byte room permits it, so a single oversized push is refused with `507 queue_full` without blocking smaller pushes behind it in the same batch.
3. **Newly granted leases, last granted first.** The batch keeps its first `n` grants, for the largest `n` that fits, so each claim still returns the earliest claimable jobs. The limit counts grants across the whole batch, so a claim with a short worker id cannot overtake an earlier claim whose lease did not fit.

Heartbeats and completions are never shed, even when the stored file is already over the cap.

**One lease may exceed the cap.** If no lease on the queue would be live after the batch, the planner keeps the first grant whatever its size. That guarantees progress at the cap, after an operator lowers it, and for files stored by a broker that could not claim from them. While another lease is live, a claim may return no jobs: the live lease either completes, which frees space, or expires, which permits the next grant.

### 6. Fixed number of replays when shedding

Each replay costs a pass over the queue and a serialization of the whole file, so the planner must not shed one job per replay. It replays a batch at most twice after the first attempt:

- The first replay refuses every push. Its size gives the room left for pushes, and its claims show how many more jobs each could have leased.
- If that replay fits, the second admits pushes in arrival order while they fit the room. A claim later in the batch may lease a pushed job, so a push that will be leased is charged for the lease as well. `admitWithin` matches pushes to the unfilled claims behind them in FIFO order.
- If it does not fit, no push can be kept, and the second replay limits the number of grants. `affordableGrants` finds the limit from the sizes of the granted jobs alone.

Replays reuse the lease tokens already generated, so a grant has the same size in each. `planBatch` measures every replay instead of trusting the estimate. It can only be wrong if mutations in one batch have different times or refer to a lease granted in the same batch, which the broker never does. In that case the planner refuses all pushes or lowers the grant limit again.

## Consequences

- Mixed mutation batches stay strongly typed without runtime tags on `Deferred` channels.
- Memory consumption in both the Worker and Durable Object stays bounded under burst traffic.
- Completion idempotency is best-effort under storage pressure, while live queue operations remain available.
- The stored file can exceed `MAX_QUEUE_BYTES` by about one lease, or by however much an operator lowered the cap. Parallelism on such a queue falls to one lease until it drains below the cap.
