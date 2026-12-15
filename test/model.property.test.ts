import { Effect } from "effect";
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import {
  addSeconds,
  CommitId,
  IdempotencyKey,
  Instant,
  isAtOrAfter,
  JobId,
  LeaseToken,
  QueueName,
  WorkerId,
} from "../src/domain";
import {
  emptyQueue,
  invariantViolation,
  planBatch,
  publicQueueFile,
  serializedBytes,
  type LeasedJob,
  type MutationOf,
  type MutationResult,
  type QueueFile,
  type QueueJob,
  type QueueMutation,
} from "../src/model";

const BASE = Instant.make("2026-08-31T12:00:00.000Z");

const LEASE_SECONDS = 30;

const RETAIN_SECONDS = 40;

const UNLIMITED = 8 * 1024 * 1024;

const MAX_REPLAYS = 3;

const QUEUE = QueueName.make("property");

const COMMIT_ID = CommitId.make("property-commit");

const GHOST_JOB = JobId.make("ghost-job");

const FORGED_TOKEN = LeaseToken.make("forged-token");

type Intent =
  | { kind: "push"; key: number | null; advance: number }
  | { kind: "claim"; worker: number; maxJobs: number; advance: number }
  | { kind: "heartbeat" | "complete"; job: number; token: number; advance: number };

const intentArbitrary: fc.Arbitrary<Intent> = fc.oneof(
  fc.record({
    kind: fc.constant("push" as const),
    key: fc.option(fc.nat(3)),
    advance: fc.nat(20),
  }),
  fc.record({
    kind: fc.constant("claim" as const),
    worker: fc.nat(2),
    maxJobs: fc.integer({ min: 1, max: 3 }),
    advance: fc.nat(20),
  }),
  fc.record({
    kind: fc.constantFrom("heartbeat" as const, "complete" as const),
    job: fc.nat(),
    token: fc.nat(),
    advance: fc.nat(20),
  }),
);

const workloadArbitrary = fc.array(intentArbitrary, { minLength: 1, maxLength: 40 });

type CappedIntent =
  | { kind: "push"; key: number | null; payload: string }
  | { kind: "claim"; worker: WorkerId; maxJobs: number }
  | { kind: "heartbeat" | "complete"; lease: number; forged: boolean };

const workerArbitrary = fc
  .string({
    unit: fc.constantFrom("w", "-", "é", "漢", "😀", '"', "\\", "\n", "\u0001", "\ud800"),
    minLength: 1,
    maxLength: 200,
  })
  .map((worker) => WorkerId.make(worker.slice(0, 200)));

const cappedPushArbitrary = fc.record({
  kind: fc.constant("push" as const),
  key: fc.option(fc.nat(5)),
  payload: fc.oneof(
    fc.string({ maxLength: 20 }),
    fc.integer({ min: 0, max: 700 }).map((length) => "é".repeat(length)),
  ),
});

const cappedClaimArbitrary = fc.record({
  kind: fc.constant("claim" as const),
  worker: workerArbitrary,
  maxJobs: fc.oneof(fc.integer({ min: 1, max: 4 }), fc.integer({ min: 1, max: 100 })),
});

const cappedIntentArbitrary: fc.Arbitrary<CappedIntent> = fc.oneof(
  cappedPushArbitrary,
  cappedClaimArbitrary,
  fc.record({
    kind: fc.constantFrom("heartbeat" as const, "complete" as const),
    lease: fc.nat(),
    forged: fc.boolean(),
  }),
);

const cappedBatchArbitrary = fc.record({
  advance: fc.nat(LEASE_SECONDS + 5),
  intents: fc.array(cappedIntentArbitrary, { minLength: 1, maxLength: 12 }),
});

const cappedWorkloadArbitrary = fc.record({
  stored: fc.array(cappedBatchArbitrary, { maxLength: 4 }),
  maxBytes: fc.integer({ min: 400, max: 4_096 }),
  batches: fc.array(cappedBatchArbitrary, { minLength: 1, maxLength: 12 }),
});

interface Commit {
  before: QueueFile;
  mutations: QueueMutation[];
  results: readonly MutationResult[];
  after: QueueFile;
  changed: boolean;
  bytes: number;
  maxBytes: number;
  replays: number;
  now: Instant;
}

interface Step {
  before: QueueFile;
  mutation: QueueMutation;
  result: MutationResult;
  after: QueueFile;
}

interface Run {
  mutations: QueueMutation[];
  steps: Step[];
}

describe("queue model properties", () => {
  it("keeps queue invariants after every mutation", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        for (const step of runSequentially(intents).steps) checkInvariants(step);
      }),
    );
  });

  it("accepts heartbeat and complete exactly when the token holds a live lease", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        for (const step of runSequentially(intents).steps) checkFencing(step);
      }),
    );
  });

  it("claims the earliest claimable jobs, up to maxJobs", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        for (const step of runSequentially(intents).steps) checkFifoClaim(step);
      }),
    );
  });

  it("loses no job: only a successful complete removes one", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        for (const step of runSequentially(intents).steps) checkConservation(step);
      }),
    );
  });

  it("enqueues a key again only once its job has completed and the retention has passed", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        checkIdempotency(runSequentially(intents).steps);
      }),
    );
  });

  it("returns lease tokens only from claims and heartbeats", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        const leaked = runSequentially(intents).steps.flatMap(({ after, result }) =>
          result.kind === "claim" || result.kind === "heartbeat"
            ? [JSON.stringify(publicQueueFile(after))]
            : [JSON.stringify(result), JSON.stringify(publicQueueFile(after))],
        );

        for (const text of leaked) expect(text).not.toMatch(/token-\d/);
      }),
    );
  });

  it("gives the same results as one group commit and as one mutation at a time", () => {
    fc.assert(
      fc.property(workloadArbitrary, (intents) => {
        const sequential = runSequentially(intents);

        const batch = runBatch(emptyQueue(QUEUE, BASE), sequential.mutations, tokenSource());

        const last = sequential.steps.at(-1)?.after;

        expect(batch.results).toEqual(sequential.steps.map((step) => step.result));
        expect(batch.file.jobs).toEqual(last?.jobs);
        expect(batch.file.completed).toEqual(last?.completed);
        expect(batch.file.revision).toBe(batch.changed ? 1 : 0);
      }),
    );
  });
});

describe("queue model properties under MAX_QUEUE_BYTES", () => {
  it("keeps invariants, FIFO order, and fencing, and reports exactly what it writes", () => {
    fc.assert(
      fc.property(cappedWorkloadArbitrary, (workload) => {
        for (const commit of runCapped(workload)) {
          expect(invariantViolation(commit.after.jobs, commit.after.completed)).toBeUndefined();
          checkReplies(commit);
        }
      }),
    );
  });

  it("leaves a live lease whenever a claim found a claimable job", () => {
    fc.assert(
      fc.property(cappedWorkloadArbitrary, cappedClaimArbitrary, (workload, intent) => {
        const commits = runCapped(workload);

        for (const commit of commits) {
          if (checkReplies(commit).found) expect(liveLeases(commit)).not.toEqual([]);
        }

        const last = commits.at(-1);

        if (!last) throw new Error("a workload has at least one batch");

        const now = addSeconds(last.now, LEASE_SECONDS);
        const claim = toCappedMutation(intent, "late", now, last.after);
        const plan = runBatch(last.after, [claim], tokenSource("late"), last.maxBytes);
        const [result] = plan.results;

        if (result?.kind !== "claim") throw new Error("expected a claim result");

        expect(result.jobs.length > 0).toBe(last.after.jobs.length > 0);
      }),
    );
  });

  it("exceeds the cap only for heartbeats, completions, and a lone lease", () => {
    fc.assert(
      fc.property(cappedWorkloadArbitrary, (workload) => {
        for (const commit of runCapped(workload)) checkSize(commit);
      }),
    );
  });

  it("sheds no more than it must, completed jobs first, then pushes, then leases", () => {
    fc.assert(
      fc.property(cappedWorkloadArbitrary, (workload) => {
        for (const commit of runCapped(workload)) checkShedding(commit);
      }),
    );
  });

  it("replays a batch a fixed number of times, however much it sheds", () => {
    fc.assert(
      fc.property(
        cappedWorkloadArbitrary,
        fc.array(fc.oneof(cappedPushArbitrary, cappedClaimArbitrary), {
          minLength: 30,
          maxLength: 60,
        }),
        ({ batches, ...workload }, intents) => {
          const crowded = { ...workload, batches: [...batches, { advance: 0, intents }] };

          for (const { replays } of runCapped(crowded)) {
            expect(replays).toBeLessThanOrEqual(MAX_REPLAYS);
          }
        },
      ),
    );
  });

  it("drains every job from a queue filled to the cap, or stored above it", () => {
    fc.assert(
      fc.property(
        fc.array(cappedPushArbitrary, { minLength: 1, maxLength: 60 }),
        cappedClaimArbitrary,
        fc.integer({ min: 400, max: 4_096 }),
        fc.boolean(),
        (pushes, claimIntent, maxBytes, lowered) => {
          const newLeaseToken = tokenSource();
          let file = emptyQueue(QUEUE, BASE);

          for (const [index, intent] of pushes.entries()) {
            const push = toCappedMutation({ ...intent, key: null }, String(index), BASE, file);
            file = runBatch(file, [push], newLeaseToken, lowered ? UNLIMITED : maxBytes).file;
          }

          const queued = file.jobs.map((job) => job.id);
          const drained: JobId[] = [];

          while (file.jobs.length > 0) {
            const claim = toCappedMutation(claimIntent, "drain", BASE, file);
            const claimed = runBatch(file, [claim], newLeaseToken, maxBytes);
            const [result] = claimed.results;

            if (result?.kind !== "claim") throw new Error("expected a claim result");

            expect(result.jobs).not.toEqual([]);
            file = claimed.file;

            for (const job of result.jobs) {
              const completed = runBatch(
                file,
                [
                  {
                    kind: "complete",
                    jobId: job.id,
                    leaseToken: job.lease.token,
                    retainSeconds: RETAIN_SECONDS,
                    now: BASE,
                  },
                ],
                newLeaseToken,
                maxBytes,
              );

              expect(completed.results).toMatchObject([{ ok: true, alreadyCompleted: false }]);
              drained.push(job.id);
              file = completed.file;
            }
          }

          expect(drained).toEqual(queued);
        },
      ),
    );
  });
});

function runCapped({
  stored,
  maxBytes,
  batches,
}: {
  stored: readonly { advance: number; intents: readonly CappedIntent[] }[];
  maxBytes: number;
  batches: readonly { advance: number; intents: readonly CappedIntent[] }[];
}): Commit[] {
  const newLeaseToken = tokenSource();
  const commits: Commit[] = [];
  let before = emptyQueue(QUEUE, BASE);
  let now = BASE;

  for (const [batchIndex, { advance, intents }] of [...stored, ...batches].entries()) {
    now = addSeconds(now, advance);

    const limit = batchIndex < stored.length ? UNLIMITED : maxBytes;
    let calls = 0;

    const mutations = intents.map((intent, index) =>
      toCappedMutation(intent, `${batchIndex}-${index}`, now, before),
    );

    const plan = Effect.runSync(
      planBatch(
        before,
        mutations.map((mutation) => (apply): MutationResult => {
          calls += 1;

          return apply(mutation);
        }),
        newLeaseToken,
        limit,
        COMMIT_ID,
      ),
    );

    if (plan.changed) expect(plan.body).toBe(JSON.stringify(plan.file));
    else expect(plan.file).toBe(before);

    commits.push({
      before,
      mutations,
      results: plan.results,
      after: plan.file,
      changed: plan.changed,
      bytes: serializedBytes(plan.file),
      maxBytes: limit,
      replays: calls / mutations.length,
      now,
    });
    before = plan.file;
  }

  return commits;
}

function toCappedMutation(
  intent: CappedIntent,
  id: string,
  now: Instant,
  file: QueueFile,
): QueueMutation {
  if (intent.kind === "push") {
    return {
      kind: "push",
      id: JobId.make(`job-${id}`),
      idempotencyKey: intent.key === null ? undefined : IdempotencyKey.make(`key-${intent.key}`),
      payload: intent.payload,
      now,
    };
  }

  if (intent.kind === "claim") {
    return {
      kind: "claim",
      workerId: intent.worker,
      maxJobs: intent.maxJobs,
      leaseSeconds: LEASE_SECONDS,
      now,
    };
  }

  const leased = file.jobs.filter((job) => job.state === "leased");
  const target = leased[intent.lease % leased.length];
  const jobId = target?.id ?? GHOST_JOB;
  const leaseToken = intent.forged ? FORGED_TOKEN : (target?.lease.token ?? FORGED_TOKEN);

  return intent.kind === "heartbeat"
    ? { kind: "heartbeat", jobId, leaseToken, leaseSeconds: LEASE_SECONDS, now }
    : { kind: "complete", jobId, leaseToken, retainSeconds: RETAIN_SECONDS, now };
}

interface Replies {
  accepted: JobId[];
  refused: MutationOf<"push">[];
  claimed: LeasedJob[];
  extended: JobId[];
  completed: JobId[];
  withheld: { job: JobId; workerId: WorkerId } | undefined;
  found: boolean;
}

function checkReplies({ before, mutations, results, after, now }: Commit): Replies {
  const replies: Replies = {
    accepted: [],
    refused: [],
    claimed: [],
    extended: [],
    completed: [],
    withheld: undefined,
    found: false,
  };

  const reported = new Map(before.jobs.map((job) => [job.id, job]));
  const claimable = before.jobs.flatMap((job) => (isClaimable(job, now) ? [job.id] : []));

  const held = new Map(
    before.jobs.flatMap((job) =>
      job.state === "leased" && !isClaimable(job, now) ? [[job.id, job.lease.token] as const] : [],
    ),
  );

  expect(results).toHaveLength(mutations.length);

  for (const [index, mutation] of mutations.entries()) {
    const result = results[index];

    if (mutation.kind === "push" && result?.kind === "push") {
      if (!result.ok) replies.refused.push(mutation);
      else if (!result.duplicate && result.job.state === "pending") {
        reported.set(result.job.id, result.job);
        claimable.push(result.job.id);
        replies.accepted.push(result.job.id);
      }
    } else if (mutation.kind === "claim" && result?.kind === "claim") {
      const wanted = claimable.slice(0, mutation.maxJobs);
      const granted = claimable.splice(0, result.jobs.length);
      const next = wanted[result.jobs.length];

      expect(result.ok).toBe(true);
      expect(result.jobs.length).toBeLessThanOrEqual(mutation.maxJobs);
      expect(result.jobs.map((job) => job.id)).toEqual(granted);
      expect(result.jobs.every((job) => job.lease.workerId === mutation.workerId)).toBe(true);
      replies.claimed.push(...result.jobs);

      for (const job of result.jobs) reported.set(job.id, job);

      replies.found ||= wanted.length > 0;

      if (next !== undefined) replies.withheld ??= { job: next, workerId: mutation.workerId };
    } else if (mutation.kind === "heartbeat" && result?.kind === "heartbeat") {
      const live = held.get(mutation.jobId) === mutation.leaseToken;

      expect(result.ok).toBe(live && !replies.completed.includes(mutation.jobId));

      if (result.ok) {
        expect(result.job.lease.heartbeatAt).toBe(now);
        reported.set(result.job.id, result.job);
        replies.extended.push(result.job.id);
      }
    } else if (mutation.kind === "complete" && result?.kind === "complete") {
      if (held.get(mutation.jobId) === mutation.leaseToken) expect(result.ok).toBe(true);

      if (result.ok && !result.alreadyCompleted) {
        expect(held.get(mutation.jobId)).toBe(mutation.leaseToken);
        reported.delete(result.jobId);
        replies.completed.push(result.jobId);
      }
    } else throw new Error("a result answers a different kind of mutation");
  }

  expect(after.jobs).toEqual([...reported.values()]);

  return replies;
}

function liveLeases({ after, now }: Commit): JobId[] {
  return after.jobs.flatMap((job) => (isClaimable(job, now) ? [] : [job.id]));
}

function checkSize(commit: Commit): void {
  if (!commit.changed || commit.bytes <= commit.maxBytes) return;

  const { accepted, claimed, extended, completed } = checkReplies(commit);

  expect(accepted).toEqual([]);
  expect(commit.after.completed).toBeUndefined();

  if (claimed.length > 0) expect(liveLeases(commit)).toEqual(claimed.map((job) => job.id));

  if (claimed.length === 0) expect(extended.length + completed.length).toBeGreaterThan(0);

  expect(claimed.length).toBeLessThanOrEqual(1);
}

function checkShedding(commit: Commit): void {
  const { before, mutations, after, changed, maxBytes, now } = commit;
  const { accepted, refused, withheld } = checkReplies(commit);

  if (changed && (refused.length > 0 || withheld)) expect(after.completed).toBeUndefined();

  const { completed: _completed, ...rest } = after;

  const bytesWith = (jobs: readonly QueueJob[]): number =>
    serializedBytes({
      ...rest,
      revision: before.revision + 1,
      updatedAt: now,
      commitId: COMMIT_ID,
      jobs,
    });

  if (withheld) {
    expect(accepted).toEqual([]);

    const oneMore = after.jobs.map((job) =>
      job.id === withheld.job ? lease(job, withheld.workerId, now) : job,
    );

    expect(bytesWith(oneMore)).toBeGreaterThan(maxBytes);
  }

  if (mutations.some((mutation) => mutation.kind === "claim")) return;

  for (const { id, payload, idempotencyKey } of refused) {
    const job: QueueJob = { id, payload, enqueuedAt: now, attempts: 0, state: "pending" };
    const keyed = idempotencyKey === undefined ? job : { ...job, idempotencyKey };

    expect(bytesWith([...after.jobs, keyed])).toBeGreaterThan(maxBytes);
  }
}

function lease(job: QueueJob, workerId: WorkerId, now: Instant): LeasedJob {
  return {
    ...job,
    state: "leased",
    attempts: job.attempts + 1,
    lease: {
      token: tokenSource()(),
      workerId,
      heartbeatAt: now,
      expiresAt: addSeconds(now, LEASE_SECONDS),
    },
  };
}

function runSequentially(intents: readonly Intent[]): Run {
  const newLeaseToken = tokenSource();
  const jobIds: JobId[] = [GHOST_JOB];
  const tokens: LeaseToken[] = [FORGED_TOKEN];
  const mutations: QueueMutation[] = [];
  const steps: Step[] = [];
  let file = emptyQueue(QUEUE, BASE);
  let now = BASE;

  for (const [index, intent] of intents.entries()) {
    now = addSeconds(now, intent.advance);

    const mutation = toMutation(intent, index, now, jobIds, tokens);
    const applied = runBatch(file, [mutation], newLeaseToken);
    const result = applied.results[0];

    if (!result) throw new Error("planBatch returned no result for a single mutation");

    if (result.kind === "push" && result.ok && !result.duplicate) jobIds.push(result.job.id);

    if (result.kind === "claim") tokens.push(...result.jobs.map((job) => job.lease.token));

    mutations.push(mutation);
    steps.push({ before: file, mutation, result, after: applied.file });
    file = applied.file;
  }

  return { mutations, steps };
}

function runBatch(
  file: QueueFile,
  mutations: readonly QueueMutation[],
  newLeaseToken: () => LeaseToken,
  maxBytes = UNLIMITED,
) {
  return Effect.runSync(
    planBatch(
      file,
      mutations.map((mutation) => (apply) => apply(mutation)),
      newLeaseToken,
      maxBytes,
      COMMIT_ID,
    ),
  );
}

function toMutation(
  intent: Intent,
  index: number,
  now: Instant,
  jobIds: readonly JobId[],
  tokens: readonly LeaseToken[],
): QueueMutation {
  switch (intent.kind) {
    case "push":
      return {
        kind: "push",
        id: JobId.make(`job-${index}`),
        idempotencyKey: intent.key === null ? undefined : IdempotencyKey.make(`key-${intent.key}`),
        payload: { index },
        now,
      };

    case "claim":
      return {
        kind: "claim",
        workerId: WorkerId.make(`worker-${intent.worker}`),
        maxJobs: intent.maxJobs,
        leaseSeconds: LEASE_SECONDS,
        now,
      };

    case "heartbeat":
    case "complete": {
      const jobId = jobIds[intent.job % jobIds.length] ?? GHOST_JOB;
      const leaseToken = tokens[intent.token % tokens.length] ?? FORGED_TOKEN;

      return intent.kind === "heartbeat"
        ? { kind: "heartbeat", jobId, leaseToken, leaseSeconds: LEASE_SECONDS, now }
        : { kind: "complete", jobId, leaseToken, retainSeconds: RETAIN_SECONDS, now };
    }
  }
}

function checkInvariants({ before, after }: Step): void {
  const ids = after.jobs.map((job) => job.id);

  const liveTokens = after.jobs.flatMap((job) => (job.state === "leased" ? [job.lease.token] : []));

  const keys = after.jobs.flatMap((job) =>
    job.idempotencyKey === undefined ? [] : [job.idempotencyKey],
  );

  expect(new Set(ids).size).toBe(ids.length);
  expect(new Set(liveTokens).size).toBe(liveTokens.length);
  expect(new Set(keys).size).toBe(keys.length);

  for (const job of after.jobs) {
    if (job.state === "pending") expect(job.attempts).toBe(0);
    else expect(job.attempts).toBeGreaterThanOrEqual(1);
  }

  expect([before.revision, before.revision + 1]).toContain(after.revision);

  if (JSON.stringify(before.jobs) !== JSON.stringify(after.jobs)) {
    expect(after.revision).toBe(before.revision + 1);
  }
}

function checkFencing({ before, mutation, result }: Step): void {
  if (mutation.kind !== "heartbeat" && mutation.kind !== "complete") return;

  const job = before.jobs.find((candidate) => candidate.id === mutation.jobId);

  const live =
    job?.state === "leased" &&
    job.lease.token === mutation.leaseToken &&
    !isAtOrAfter(mutation.now, job.lease.expiresAt);

  if (!job && mutation.kind === "complete") {
    const completed = before.completed?.find(
      (candidate) =>
        candidate.jobId === mutation.jobId && !isAtOrAfter(mutation.now, candidate.expiresAt),
    );

    expect(result.ok).toBe(completed?.leaseToken === mutation.leaseToken);
    expect(result).toMatchObject(
      result.ok
        ? { alreadyCompleted: true }
        : { code: completed ? "lease_mismatch" : "job_not_found" },
    );

    return;
  }

  expect(result.ok).toBe(live);
}

function checkFifoClaim({ before, mutation, result }: Step): void {
  if (mutation.kind !== "claim" || result.kind !== "claim") return;

  const claimable = before.jobs.flatMap((job) => (isClaimable(job, mutation.now) ? [job.id] : []));

  expect(result.jobs.map((job) => job.id)).toEqual(claimable.slice(0, mutation.maxJobs));
}

function checkConservation({ before, mutation, result, after }: Step): void {
  const expected = before.jobs.map((job) => job.id);

  if (result.kind === "push" && result.ok && !result.duplicate) expected.push(result.job.id);

  if (result.kind === "complete" && result.ok && !result.alreadyCompleted) {
    expected.splice(expected.indexOf(result.jobId), 1);
  }

  expect(after.jobs.map((job) => job.id)).toEqual(expected);
  expect(mutation.kind === "complete" || after.jobs.length >= before.jobs.length).toBe(true);
}

function checkIdempotency(steps: readonly Step[]): void {
  const history = new Map<string, { jobId: JobId; completedAt: Instant | undefined }>();

  for (const { mutation, result } of steps) {
    if (mutation.kind === "complete" && result.kind === "complete" && result.ok) {
      for (const entry of history.values()) {
        if (entry.jobId === result.jobId && !entry.completedAt) entry.completedAt = mutation.now;
      }
    }

    if (mutation.kind !== "push" || result.kind !== "push" || !mutation.idempotencyKey) continue;

    const previous = history.get(mutation.idempotencyKey);

    const retained =
      previous !== undefined &&
      (previous.completedAt === undefined ||
        !isAtOrAfter(mutation.now, addSeconds(previous.completedAt, RETAIN_SECONDS)));

    expect(result).toMatchObject({ ok: true, duplicate: retained });

    if (retained) {
      const jobId = "job" in result ? result.job.id : "jobId" in result ? result.jobId : undefined;

      expect(jobId).toBe(previous.jobId);
    } else if (result.ok && "job" in result) {
      history.set(mutation.idempotencyKey, { jobId: result.job.id, completedAt: undefined });
    }
  }
}

function isClaimable(job: QueueJob, now: Instant): boolean {
  return job.state === "pending" || isAtOrAfter(now, job.lease.expiresAt);
}

function tokenSource(prefix = "token"): () => LeaseToken {
  let issued = 0;

  return () => {
    issued += 1;

    return LeaseToken.make(`${prefix}-${String(issued).padStart(6, "0")}`);
  };
}
