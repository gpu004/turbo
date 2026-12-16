# turbo

`turbo` is a distributed job queue that stores each queue as one JSON object in Cloudflare R2.

Clients talk to a Worker. The Worker routes every operation for a named queue to the same Durable Object broker. The broker batches concurrent pushes, claims, heartbeats, and completions into one conditional R2 write. It replies only after R2 accepts that write.

R2 is the durable record. Durable Objects coordinate access, but the broker can restart and reconstruct the queue from `queues/<name>/queue.json`.

## What it guarantees

- FIFO claims among jobs that are ready to run
- at-least-once execution through expiring leases
- fencing tokens, so an old worker cannot heartbeat or complete a reassigned job
- idempotent pushes when the client supplies an `Idempotency-Key`, while the job is queued and for `COMPLETED_RETENTION_SECONDS` after it completes
- lease tokens returned only to the worker that holds the lease
- conditional R2 writes, so an unexpected second writer cannot silently overwrite the queue
- one broker per queue, which avoids a global Durable Object bottleneck

Each group commit rewrites the whole queue. Completed jobs are kept in it until their retention ends, so they count toward `MAX_QUEUE_BYTES`. The cap limits new jobs and extra leases. It never fails a commit or stops a queue from draining. When a commit would exceed the cap, the broker sheds work in this order and commits the rest of the batch:

1. It drops the oldest completed jobs, which makes idempotency after completion best-effort.
2. It refuses pushes that do not fit with `507`, in arrival order, and keeps smaller ones that do fit.
3. It grants fewer leases, so a claim returns fewer jobs than it could have.

Heartbeats and completions always go through. The broker also grants one lease over the cap when the queue would otherwise have no live lease, so jobs can always be claimed and completed. The stored object can therefore exceed the cap by about one lease, and a queue stored above a lowered cap keeps working until it has drained below it.

Keep queue metadata below the default 8 MiB cap. Job payloads should reference large data rather than contain it. The cap leaves room for the source object, the updated copy, and serialized JSON within Cloudflare's 128 MB isolate limit.

R2 accepts about one write per second to the same key, so the broker writes a queue at most once per `QUEUE_COMMIT_INTERVAL_MS`. Requests that arrive while it waits join the next commit. A request can therefore take up to about one interval longer than its own R2 write. The broker retries a commit after a retryable R2 error (`429` and transient server errors) with jittered backoff. Each write carries a commit id, so a write that R2 applied but reported as failed is recognised on reload and not applied twice, provided no other broker wrote the queue in between.

## Run it locally

```sh
npm ci
npm run check
npm test
npm run dev
```

Wrangler simulates both R2 and Durable Objects locally.

The Worker and the broker are written with [Effect](https://effect.website). Schemas validate every request and every stored queue. R2, the clock, and id generation are services, so `test/broker.test.ts` runs the commit protocol against an in-memory store.

`npm run lint` uses [Cloudflare's Oxlint preset](https://github.com/cloudflare/oxlint-config) and its type-aware backend. `oxlint.config.ts` keeps the existing brace, array, numeric literal, and type-import formatting conventions. It disables the React hooks rule because the Worker uses Effect's `use` API, and allows unsafe type assertions only in the router and RPC modules. Every type assertion except `as const` needs a `SAFETY:` comment.

The project rules in `tools/oxlint/turbo` each confine one operation, such as reading the clock or parsing JSON, to the module that owns it. `npm run lint:rules` tests them against the fixtures in `tools/oxlint/turbo/fixtures` and tests that the settings in `oxlint.config.ts` take effect.

Inline lint-disable comments are not allowed. `npm run lint:rules` finds them by running Oxlint with every rule off and reporting unused directives, which no directive can hide. `@ts-ignore` and `@ts-nocheck` are banned, and `@ts-expect-error` is allowed only in `test/types.test.ts`.

`npm run format` formats files with Oxfmt. `npm run format:check` checks formatting without changing files. `npm run check` generates the Worker types from `wrangler.jsonc`, then runs linting, the lint-rule tests, formatting checks, a Wrangler dry run, and TypeScript checking.

`npm run verify:tla` model-checks the broker's commit protocol in `spec/QueueBroker.tla` with TLC. It needs Java and downloads `tla2tools.jar` into `.cache/`. It also checks that the spec fails when the R2 compare-and-set is removed.

## API

Create a job. The response is `201` with the job, or `200` with `"duplicate": true` when the idempotency key is already in use. For a key whose job is still queued the body has the `job`. For one whose job has completed it has `jobId` and `completedAt` instead. A push that does not fit within `MAX_QUEUE_BYTES` gets `507` with code `queue_full`.

```sh
curl -i http://localhost:8787/queues/indexing/jobs \
  -H 'content-type: application/json' \
  -H 'idempotency-key: namespace-42/wal-9001' \
  --data '{"payload":{"namespace":"42","walSequence":9001}}'
```

Claim up to ten jobs:

```sh
curl -s http://localhost:8787/queues/indexing/claims \
  -H 'content-type: application/json' \
  --data '{"workerId":"indexer-7","maxJobs":10}'
```

A claim returns the earliest claimable jobs. `jobs` can hold fewer than `maxJobs`, and can be empty while jobs are waiting if the queue is at `MAX_QUEUE_BYTES` and another lease is live. Claim again later.

Each job in the claim response contains a token at `lease.token`. Only claim and heartbeat responses include it. Send that token as `leaseToken` with heartbeats and completion calls:

```sh
curl -s http://localhost:8787/queues/indexing/jobs/JOB_ID/heartbeat \
  -H 'content-type: application/json' \
  --data '{"leaseToken":"LEASE_TOKEN"}'

curl -s http://localhost:8787/queues/indexing/jobs/JOB_ID/complete \
  -H 'content-type: application/json' \
  --data '{"leaseToken":"LEASE_TOKEN"}'
```

A stale or mismatched lease token gets `409`, and a job that is not queued gets `404` with code `job_not_found`. Completing a job again with the token that completed it returns `200` with `"alreadyCompleted": true` while the completion is retained, and `404` after that.

Inspect the durable queue state. Lease tokens are removed from the response, and `completed` lists the retained completions:

```sh
curl -s http://localhost:8787/queues/indexing
```

`GET /health` does not touch R2. It only confirms that the Worker is running.

Any mutation can get `503` with a `Retry-After` header. The code is `overloaded` when `MAX_PENDING_MUTATIONS` requests are already waiting for the next commit, or when a push would take the payloads waiting with it above `MAX_QUEUE_BYTES`, and `storage_unavailable` when R2 still fails after five attempts. A `storage_unavailable` mutation may still have been committed, so retry pushes with the same idempotency key.

## Deploy

Create the bucket once, then deploy:

```sh
npx wrangler r2 bucket create turbo-queues
npm run deploy
```

Put the API behind Cloudflare Access or a private service binding before using it with production jobs. Neither the source nor the Wrangler configuration includes a shared secret.

## Configuration

The defaults live in `wrangler.jsonc`:

| Variable | Default | Purpose |
| --- | ---: | --- |
| `QUEUE_BATCH_WINDOW_MS` | `5` | Time the broker waits to collect the first commit batch |
| `QUEUE_LEASE_SECONDS` | `60` | Time before another worker may reclaim a job. Raised to at least two commit intervals, so a heartbeat sent right after a claim lands in time |
| `QUEUE_COMMIT_INTERVAL_MS` | `1000` | Minimum time between the starts of two R2 writes for one queue |
| `MAX_PENDING_MUTATIONS` | `10000` | Requests waiting for a commit before new ones get `503` |
| `COMPLETED_RETENTION_SECONDS` | `3600` | How long a completed job's idempotency key and lease token are kept |
| `MAX_QUEUE_BYTES` | `8388608` | Serialized queue object size above which new jobs and extra leases are refused |
| `MAX_REQUEST_BYTES` | `262144` | Maximum JSON request body size |

Each named queue uses its own Durable Object and R2 key. Split work across queue names when one broker reaches its request-rate limit.

## License

[MIT](LICENSE).
