import { Effect, Schema } from "effect";
import { describe, expect, it } from "vitest";
import {
  CommitId,
  IdempotencyKey,
  Instant,
  JobId,
  JsonText,
  LeaseToken,
  QueueName,
  WorkerId,
  type JsonValue,
} from "../src/domain";
import { parseQueueFile, planBatch, type QueueMutation } from "../src/model";
import beforeCommitId from "./fixtures/queue-v1/before-commit-id.json";
import completed from "./fixtures/queue-v1/completed.json";
import leased from "./fixtures/queue-v1/leased.json";
import pending from "./fixtures/queue-v1/pending.json";
import unknownFields from "./fixtures/queue-v1/unknown-fields.json";

const CLAIMED_AT = Instant.make("2026-08-31T12:01:00.000Z");

const LATER = Instant.make("2026-08-31T12:01:30.000Z");

const LATER_EXPIRY = "2026-08-31T12:02:30.000Z";

const job = { jobId: JobId.make("job-1"), leaseToken: LeaseToken.make("lease-1") };

const complete: QueueMutation = { kind: "complete", ...job, retainSeconds: 3_600, now: LATER };

describe("stored v1 queue files", () => {
  it("writes a claim as v1 stores it", () => {
    const claimed = commit(pending, "commit-3", "lease-1", [claim(CLAIMED_AT)]);

    expect(claimed.stored).toEqual(leased);
  });

  it.each([
    ["current", leased],
    ["older", beforeCommitId],
  ])("completes a job leased in a %s file and writes it as v1 stores it", (_age, file) => {
    expect(commit(file, "commit-4", "unused", [complete]).stored).toEqual(completed);
  });

  it.each([
    ["pending", pending, { job: { id: "job-1" } }],
    ["leased", leased, { job: { id: "job-1" } }],
    ["older leased", beforeCommitId, { job: { id: "job-1" } }],
    ["completed", completed, { jobId: "job-1", completedAt: LATER }],
  ])("finds the idempotency key of a %s job", (_state, file, original) => {
    const push: QueueMutation = {
      kind: "push",
      id: JobId.make("job-3"),
      idempotencyKey: IdempotencyKey.make("key-1"),
      payload: null,
      now: LATER,
    };

    expect(commit(file, "unused", "unused", [push])).toMatchObject({
      results: [{ ok: true, duplicate: true, ...original }],
      stored: undefined,
    });
  });

  it("recognises a repeat completion", () => {
    expect(commit(completed, "unused", "unused", [complete]).results).toMatchObject([
      { ok: true, alreadyCompleted: true },
    ]);
  });

  it("keeps unknown fields in every object it rewrites", () => {
    const heartbeat: QueueMutation = { kind: "heartbeat", ...job, leaseSeconds: 60, now: LATER };
    const { stored } = commit(unknownFields, "commit-7", "lease-2", [heartbeat, claim(LATER)]);
    const [first, second] = unknownFields.jobs;
    const renewed = { heartbeatAt: LATER, expiresAt: LATER_EXPIRY };

    expect(stored).toEqual({
      ...unknownFields,
      revision: 7,
      updatedAt: LATER,
      commitId: "commit-7",
      jobs: [
        { ...first, lease: { ...first?.lease, ...renewed } },
        {
          ...second,
          state: "leased",
          attempts: 1,
          lease: { token: "lease-2", workerId: "worker-1", ...renewed },
        },
      ],
    });
  });
});

function claim(now: Instant): QueueMutation {
  return {
    kind: "claim",
    workerId: WorkerId.make("worker-1"),
    maxJobs: 1,
    leaseSeconds: 60,
    now,
  };
}

function commit(
  file: JsonValue,
  commitId: string,
  leaseToken: string,
  mutations: readonly QueueMutation[],
) {
  const plan = Effect.runSync(
    parseQueueFile(JSON.stringify(file), QueueName.make("v1")).pipe(
      Effect.flatMap((source) =>
        planBatch(
          source,
          mutations.map((mutation) => (apply) => apply(mutation)),
          () => LeaseToken.make(leaseToken),
          8 * 1024 * 1024,
          CommitId.make(commitId),
        ),
      ),
    ),
  );

  return {
    results: plan.results,
    stored: plan.changed ? Schema.decodeSync(JsonText)(plan.body) : undefined,
  };
}
