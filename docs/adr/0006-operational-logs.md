# ADR 0006: What the Broker Logs, and How Often

## Context

`wrangler.jsonc` samples every log. A busy queue commits about once a second, and an overloaded one can refuse thousands of requests a second. Payloads, lease tokens, and idempotency keys must never reach a log.

## Decisions

### 1. Log per batch, never per request

`src/broker.ts` writes at most one `commit_succeeded`, `commit_shed`, and `mutations_refused` line per batch. Every batch answers at least one request, and Workers Logs already stores an invocation for that request in the Worker and another in the Durable Object. The broker therefore adds a bounded share to what is already stored, about 86,400 `commit_succeeded` lines a day for a queue that never rests.

A batch that stores nothing, such as a claim on an empty queue, writes no line unless it shed work. Polling an idle queue is silent.

### 2. Count refusals and report them with the next batch

Logging each `503` would cost the most when the broker has the least to spare. `enqueue` only counts a refusal. `flushLoop` logs the total when it drains the batch that was in the way. A refusal needs a waiting mutation, so a drain always follows.

### 3. Levels say whether someone should act

`INFO` is a stored commit. Its `evicted` field counts the completed jobs dropped early to make room, which a healthy queue can do on every commit once they fill the cap. `WARN` is work that was delayed or given up: a retry, shed pushes or leases, or refusals. `ERROR` is a batch whose callers got a `5xx`.

### 4. The fields of each event are typed

`log` in `src/log.ts` takes an event name and that event's fields. They are numbers, literals, and `QueueName`, which a payload or another branded string is not assignable to. Lint bans Effect's own log functions everywhere else.

The `error` fields are plain strings, so every message that can reach them has to be free of job contents. `invariantViolation` names job ids for that reason, and `parseQueueFile` drops the schema error, which can quote the stored file.

## Consequences

- A lost compare-and-set is visible in production as `commit_retried` with `reason: "lost_compare_and_set"`. Cloudflare routes a queue to one Durable Object, so repeated ones mean that something else writes the bucket.
- Refusals in an instance that is evicted before its next batch are not reported.
