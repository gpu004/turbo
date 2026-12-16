# ADR 0007: How `npm run drive` Runs and Observes the Worker

## Context

The Vitest suites run inside the Workers runtime and call the Worker in process. Reproducing a reported bug needs the Worker behind HTTP, with its logs and its R2 traffic recorded, and without touching the developer's `.wrangler` state.

## Decisions

### 1. Use Wrangler's `createTestHarness`

It bundles and runs the Worker from a Wrangler config on a free port with empty storage, and hands Node the logs and bindings. Spawning `wrangler dev` would need log scraping, a port search, and a second process on the same SQLite files to read R2.

The harness root is a temporary directory, so a developer's `.dev.vars` is not loaded. `TMPDIR` points there too, so removing one directory removes everything. The removal is synchronous and runs on `exit`, because the runtime's own signal handler calls `process.exit` before any asynchronous cleanup could finish.

### 2. Trace R2 from inside the Worker

`tools/drive/worker.ts` re-exports `src/index.ts` unchanged and replaces `get` and `put` on the bucket binding. `r2.jsonl` is therefore independent of what the broker says about itself in `worker.jsonl`. A fault to inject is stored as an object in the same bucket, which the wrapper takes before each call.

### 3. The second writer is a second broker

`lost-race` calls the Durable Object under another name for the same queue. That is the case `spec/QueueBroker.tla` models, with two instances holding snapshots, and it needs no hand-written queue file.

## Consequences

- Each traced call reads the fault object first, so R2 calls take a few milliseconds longer than under `wrangler dev`.
- Cleanup covers a pass, a failure, `SIGINT`, `SIGTERM`, and `SIGHUP`. A `SIGKILL` leaves the temporary directory behind.
