# Stored v1 queue files

Each file is a `queue.json` as a version 1 broker stored it in R2. Brokers must be able to read these files for as long as version 1 is supported.

Never edit or delete a file here, and never generate one from the current code. If `test/stored-format.test.ts` fails, the code can no longer read queues that are already stored, so fix the code. Add a new file when the format gains an optional field.

| File | State |
| --- | --- |
| `pending.json` | Two waiting jobs, one with an idempotency key |
| `leased.json` | `pending.json` after a claim of one job |
| `completed.json` | `leased.json` after that job completed |
| `before-commit-id.json` | `leased.json` as a broker wrote it before `commitId` and `completed` existed |
| `unknown-fields.json` | A file from a newer broker, with an unknown field in every object |
