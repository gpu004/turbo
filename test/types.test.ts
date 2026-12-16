import { Effect, Schema } from "effect";
import { describe, expectTypeOf, it } from "vitest";
import {
  CommitId,
  IdempotencyKey,
  Instant,
  JobId,
  LeaseToken,
  QueueName,
  WorkerId,
} from "../src/domain";
import { log } from "../src/log";
import {
  emptyQueue,
  planBatch,
  publicJob,
  storedStruct,
  type BatchMutation,
  type CompletedJob,
  type LeasedJob,
  type MutationOf,
  type PublicCompletedJob,
  type PublicJob,
  type QueueJob,
} from "../src/model";
import { route } from "../src/router";

const now = Instant.make("2026-08-31T12:00:00.000Z");

const jobId = JobId.make("job-1");

const token = LeaseToken.make("lease-1");

const heartbeat: MutationOf<"heartbeat"> = {
  kind: "heartbeat",
  jobId,
  leaseToken: token,
  leaseSeconds: 60,
  now,
};

const complete: MutationOf<"complete"> = {
  kind: "complete",
  jobId,
  leaseToken: token,
  retainSeconds: 60,
  now,
};

const leased: LeasedJob = {
  id: jobId,
  payload: null,
  enqueuedAt: now,
  attempts: 1,
  state: "leased",
  lease: { token, workerId: WorkerId.make("w"), heartbeatAt: now, expiresAt: now },
};

function checkMutationTypes(mutation: BatchMutation<void>): void {
  Effect.runSync(
    planBatch(
      emptyQueue(QueueName.make("q"), now),
      [mutation],
      () => token,
      1024,
      CommitId.make("types"),
    ),
  );
}

describe("compile-time guarantees", () => {
  it("rejects unvalidated or swapped identifiers", () =>
    checkMutationTypes((apply) => {
      // @ts-expect-error a raw string is not a JobId
      apply({ ...complete, jobId: "job-1" });

      // @ts-expect-error a LeaseToken is not a JobId
      apply({ ...complete, jobId: token });

      // @ts-expect-error a JobId is not a LeaseToken
      apply({ ...complete, leaseToken: jobId });

      // @ts-expect-error a raw string is not an Instant
      apply({ ...complete, now: "yesterday" });

      apply(complete);
    }));

  it("rejects mutations missing fields for their kind", () =>
    checkMutationTypes((apply) => {
      const { leaseSeconds: _leaseSeconds, ...incomplete } = heartbeat;

      // @ts-expect-error heartbeat needs leaseSeconds
      apply(incomplete);

      apply(heartbeat);
    }));

  it("ties each mutation kind to its own result type", () =>
    checkMutationTypes((apply) => {
      const result = apply({
        kind: "claim",
        workerId: WorkerId.make("w"),
        maxJobs: 1,
        leaseSeconds: 60,
        now,
      });

      expectTypeOf(result.kind).toEqualTypeOf<"claim">();
      expectTypeOf(result.jobs).toEqualTypeOf<readonly LeasedJob[]>();
    }));

  it("makes a lease-less leased job and job mutation unrepresentable", () => {
    const { lease: _lease, ...withoutLease } = leased;

    // @ts-expect-error a leased job must carry a lease
    const leaseless: QueueJob = withoutLease;

    const job: QueueJob = leased;

    expectTypeOf(job.attempts).toEqualTypeOf<number>();

    // @ts-expect-error jobs are immutable values
    job.attempts = 1;

    expectTypeOf(leaseless).toEqualTypeOf<QueueJob>();
  });

  it("keeps a lease token out of a job shown to anyone but its holder", () => {
    const { token: _token, ...publicLease } = leased.lease;

    const redacted: PublicJob = { ...leased, lease: publicLease };

    // @ts-expect-error a leased job still carries its token
    const leaked: PublicJob = { ...leased, lease: leased.lease };

    expectTypeOf(redacted).toExtend<PublicJob>();
    expectTypeOf(leaked).toEqualTypeOf<PublicJob>();
    expectTypeOf(publicJob(leased)).toEqualTypeOf<PublicJob>();
  });

  it("keeps a lease token out of a completed job shown to anyone but its holder", () => {
    const completed: CompletedJob = {
      jobId,
      leaseToken: token,
      completedAt: now,
      expiresAt: now,
    };

    const { leaseToken: _leaseToken, ...redacted } = completed;

    const shown: PublicCompletedJob = redacted;

    // @ts-expect-error a completed job still carries its token
    const leaked: PublicCompletedJob = completed;

    expectTypeOf(leaked).toEqualTypeOf(shown);
  });

  it("refuses a stored object that would drop unknown fields, wherever it is nested", () => {
    const open = storedStruct({ known: Schema.String });
    const closed = Schema.Struct({ known: Schema.String });

    storedStruct({
      one: open,
      optional: Schema.optionalKey(Schema.Array(Schema.Union([open, Schema.Null]))),
      record: Schema.Record(Schema.String, open),
    });

    storedStruct({
      // @ts-expect-error the field is a plain struct
      one: closed,
      // @ts-expect-error the items are plain structs
      optional: Schema.optionalKey(Schema.Array(Schema.Union([open, closed]))),
      // @ts-expect-error the values are plain structs
      record: Schema.Record(Schema.String, closed),
    });
  });

  it("refuses to log a payload, a lease token, or an idempotency key", () => {
    const queue = QueueName.make("q");

    log("mutations_refused", { queue, refused: 1 });

    // @ts-expect-error a lease token is not a queue name
    log("mutations_refused", { queue: token, refused: 1 });

    // @ts-expect-error an idempotency key is not a queue name
    log("mutations_refused", { queue: IdempotencyKey.make("key"), refused: 1 });

    // @ts-expect-error the event has no such field
    log("mutations_refused", { queue, refused: 1, payload: leased.payload });
  });

  it("only exposes route params the pattern captures", () => {
    route("GET", "/queues/:queue", (_context: null, params) => {
      expectTypeOf(params.queue).toEqualTypeOf<string>();

      // @ts-expect-error the pattern has no :jobId
      void params.jobId;

      return Effect.succeed(new Response());
    });
  });
});
