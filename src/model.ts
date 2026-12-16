import { Data, Effect, Schema } from "effect";
import {
  addSeconds,
  CommitId,
  IdempotencyKey,
  Instant,
  isAtOrAfter,
  JobId,
  JsonText,
  JsonValue,
  LeaseToken,
  QueueName,
  WorkerId,
} from "./domain";

export interface Lease {
  readonly token: LeaseToken;
  readonly workerId: WorkerId;
  readonly heartbeatAt: Instant;
  readonly expiresAt: Instant;
}

interface JobFields {
  readonly id: JobId;
  readonly payload: JsonValue;
  readonly idempotencyKey?: IdempotencyKey;
  readonly enqueuedAt: Instant;
  readonly attempts: number;
}

export interface PendingJob extends JobFields {
  readonly state: "pending";
}

export interface LeasedJob extends JobFields {
  readonly state: "leased";
  readonly lease: Lease;
}

export type QueueJob = PendingJob | LeasedJob;

export interface PublicLease {
  readonly workerId: WorkerId;
  readonly heartbeatAt: Instant;
  readonly expiresAt: Instant;
  readonly token?: never;
}

export type PublicJob = PendingJob | (Omit<LeasedJob, "lease"> & { readonly lease: PublicLease });

export interface CompletedJob {
  readonly jobId: JobId;
  readonly leaseToken: LeaseToken;
  readonly idempotencyKey?: IdempotencyKey;
  readonly completedAt: Instant;
  readonly expiresAt: Instant;
}

export type PublicCompletedJob = Omit<CompletedJob, "leaseToken"> & { readonly leaseToken?: never };

export interface QueueFile {
  readonly version: 1;
  readonly queue: QueueName;
  readonly broker: {
    readonly kind: "durable-object";
    readonly name: QueueName;
  };
  readonly revision: number;
  readonly updatedAt: Instant;
  readonly commitId?: CommitId;
  readonly jobs: readonly QueueJob[];
  readonly completed?: readonly CompletedJob[];
}

export interface PublicQueueFile extends Omit<QueueFile, "jobs" | "completed"> {
  readonly jobs: readonly PublicJob[];
  readonly completed?: readonly PublicCompletedJob[];
}

type ClosedObject<T> = [JsonValue] extends [T]
  ? never
  : T extends string | number | boolean | null | undefined
    ? never
    : T extends readonly (infer Item)[]
      ? ClosedObject<Item>
      : string extends keyof T
        ? ClosedObject<T[string & keyof T]>
        : T;

type OpenFields<Fields extends Schema.Struct.Fields> = {
  readonly [K in keyof Fields]: [ClosedObject<Fields[K]["Type"]>] extends [never]
    ? unknown
    : "Build this object with storedStruct, or its unknown fields are lost on a rewrite";
};

export function storedStruct<const Fields extends Schema.Struct.Fields>(
  fields: Fields & OpenFields<Fields>,
) {
  return Schema.StructWithRest(Schema.Struct<Fields>(fields), [
    Schema.Record(Schema.String, JsonValue),
  ]);
}

const LeaseSchema = storedStruct({
  token: LeaseToken,
  workerId: WorkerId,
  heartbeatAt: Instant,
  expiresAt: Instant,
});

const jobFields = {
  id: JobId,
  payload: JsonValue,
  idempotencyKey: Schema.optionalKey(IdempotencyKey),
  enqueuedAt: Instant,
  attempts: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
};

const QueueJobSchema = Schema.Union([
  storedStruct({ ...jobFields, state: Schema.Literal("pending") }),
  storedStruct({ ...jobFields, state: Schema.Literal("leased"), lease: LeaseSchema }),
]);

const CompletedJobSchema = storedStruct({
  jobId: JobId,
  leaseToken: LeaseToken,
  idempotencyKey: Schema.optionalKey(IdempotencyKey),
  completedAt: Instant,
  expiresAt: Instant,
});

const QueueFileSchema: Schema.Decoder<QueueFile> = storedStruct({
  version: Schema.Literal(1),
  queue: QueueName,
  broker: storedStruct({
    kind: Schema.Literal("durable-object"),
    name: QueueName,
  }),
  revision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  updatedAt: Instant,
  commitId: Schema.optionalKey(CommitId),
  jobs: Schema.Array(QueueJobSchema),
  completed: Schema.optionalKey(Schema.Array(CompletedJobSchema)),
}).check(
  Schema.makeFilter((file) => invariantViolation(file.jobs, supersede(file.jobs, file.completed))),
);

const QueueIdentitySchema = Schema.Struct({ version: Schema.Literal(1), queue: Schema.String });

export class MalformedQueueFile extends Data.TaggedError("MalformedQueueFile")<{
  readonly queue: QueueName;
  readonly message: string;
}> {}

export class IncompatibleQueueFile extends Data.TaggedError("IncompatibleQueueFile")<{
  readonly queue: QueueName;
  readonly message: string;
}> {}

export type QueueFileError = MalformedQueueFile | IncompatibleQueueFile;

export class InvariantViolation extends Data.TaggedError("InvariantViolation")<{
  readonly queue: QueueName;
  readonly message: string;
}> {}

export function invariantViolation(
  jobs: readonly QueueJob[],
  completed: readonly CompletedJob[] = [],
): string | undefined {
  const ids = new Set<JobId>();
  const keys = new Map<IdempotencyKey, JobId>();
  const tokens = new Set<LeaseToken>();

  for (const job of jobs) {
    if (ids.has(job.id)) return `job ${job.id} appears twice`;
    ids.add(job.id);

    if (job.idempotencyKey !== undefined) {
      const holder = keys.get(job.idempotencyKey);

      if (holder) return `jobs ${holder} and ${job.id} have the same idempotency key`;
      keys.set(job.idempotencyKey, job.id);
    }

    if (job.state === "pending") {
      if (job.attempts !== 0) return `pending job ${job.id} has ${job.attempts} attempts`;
      continue;
    }

    if (job.attempts < 1) return `leased job ${job.id} has no attempts`;

    if (isAtOrAfter(job.lease.heartbeatAt, job.lease.expiresAt)) {
      return `lease on job ${job.id} expires before its last heartbeat`;
    }

    if (tokens.has(job.lease.token)) return `lease token on job ${job.id} is used by two jobs`;
    tokens.add(job.lease.token);
  }

  for (const job of completed) {
    if (ids.has(job.jobId)) return `job ${job.jobId} is both queued and completed`;
    ids.add(job.jobId);

    if (job.idempotencyKey !== undefined) {
      const holder = keys.get(job.idempotencyKey);

      if (holder) return `jobs ${holder} and ${job.jobId} have the same idempotency key`;
      keys.set(job.idempotencyKey, job.jobId);
    }
  }

  return undefined;
}

interface MutationInputs {
  push: {
    id: JobId;
    idempotencyKey: IdempotencyKey | undefined;
    payload: JsonValue;
    now: Instant;
  };
  claim: {
    workerId: WorkerId;
    maxJobs: number;
    leaseSeconds: number;
    now: Instant;
  };
  heartbeat: {
    jobId: JobId;
    leaseToken: LeaseToken;
    leaseSeconds: number;
    now: Instant;
  };
  complete: {
    jobId: JobId;
    leaseToken: LeaseToken;
    retainSeconds: number;
    now: Instant;
  };
}

export type LeaseFailureCode = "job_not_found" | "lease_mismatch" | "lease_expired";

export interface LeaseFailure {
  readonly ok: false;
  readonly code: LeaseFailureCode;
  readonly message: string;
}

export interface QueueFull {
  readonly ok: false;
  readonly code: "queue_full";
  readonly message: string;
}

interface MutationOutputs {
  push:
    | { readonly ok: true; readonly job: PublicJob; readonly duplicate: boolean }
    | {
        readonly ok: true;
        readonly duplicate: true;
        readonly jobId: JobId;
        readonly completedAt: Instant;
      }
    | QueueFull;
  claim: { readonly ok: true; readonly jobs: readonly LeasedJob[] };
  heartbeat: { readonly ok: true; readonly job: LeasedJob } | LeaseFailure;
  complete:
    | { readonly ok: true; readonly jobId: JobId; readonly alreadyCompleted: boolean }
    | LeaseFailure;
}

export type MutationKind = keyof MutationInputs;

export type MutationOf<K extends MutationKind = MutationKind> = {
  [P in K]: { readonly kind: P } & MutationInputs[P];
}[K];

export type ResultOf<K extends MutationKind = MutationKind> = {
  [P in K]: { readonly kind: P } & MutationOutputs[P];
}[K];

export type QueueMutation = MutationOf;

export type MutationResult = ResultOf;

interface Grant {
  readonly before: QueueJob;
  readonly after: LeasedJob;
}

interface Opening {
  readonly claim: MutationOf<"claim">;
  readonly vacant: number;
}

interface QueueDraft {
  readonly source: QueueFile;
  readonly jobs: QueueJob[];
  readonly completed: CompletedJob[];
  readonly grants: Grant[];
  readonly openings: Opening[];
  readonly leaseTokenFor: (grant: number) => LeaseToken;
  readonly limits: Limits;
  readonly shed: { pushes: number; leases: number };
  changedAt: Instant | undefined;
  lastMutationAt: Instant;
}

interface Limits {
  readonly admitPush: (job: PendingJob, claimsBefore: number) => boolean;
  readonly maxGrants: number;
}

const unlimited: Limits = { admitPush: () => true, maxGrants: Infinity };

const refuseAllPushes: Limits = { ...unlimited, admitPush: () => false };

type Handlers = {
  [K in MutationKind]: (draft: QueueDraft, mutation: MutationOf<K>) => ResultOf<K>;
};

const handlers: Handlers = {
  push(draft, mutation) {
    const existing =
      mutation.idempotencyKey === undefined
        ? undefined
        : draft.jobs.find((job) => job.idempotencyKey === mutation.idempotencyKey);

    if (existing) return { ok: true, kind: "push", job: publicJob(existing), duplicate: true };

    const completedIndex =
      mutation.idempotencyKey === undefined
        ? -1
        : draft.completed.findIndex((job) => job.idempotencyKey === mutation.idempotencyKey);

    const completed = draft.completed[completedIndex];

    if (completed && !isAtOrAfter(mutation.now, completed.expiresAt)) {
      return {
        ok: true,
        kind: "push",
        duplicate: true,
        jobId: completed.jobId,
        completedAt: completed.completedAt,
      };
    }

    const fields: PendingJob = {
      id: mutation.id,
      payload: mutation.payload,
      enqueuedAt: mutation.now,
      attempts: 0,
      state: "pending",
    };

    const job: PendingJob =
      mutation.idempotencyKey === undefined
        ? fields
        : { ...fields, idempotencyKey: mutation.idempotencyKey };

    if (!draft.limits.admitPush(job, draft.openings.length)) {
      draft.shed.pushes += 1;

      return {
        ok: false,
        kind: "push",
        code: "queue_full",
        message: "queue exceeds configured MAX_QUEUE_BYTES",
      };
    }

    if (completed) draft.completed.splice(completedIndex, 1);

    draft.jobs.push(job);
    draft.changedAt = mutation.now;

    return { ok: true, kind: "push", job, duplicate: false };
  },

  claim(draft, mutation) {
    const claimed: LeasedJob[] = [];

    for (const [index, job] of draft.jobs.entries()) {
      if (claimed.length >= mutation.maxJobs) break;

      if (draft.grants.length >= draft.limits.maxGrants) break;

      if (!isClaimable(job, mutation.now)) continue;

      const leased = leaseJob(job, mutation, draft.leaseTokenFor(draft.grants.length));

      draft.jobs[index] = leased;
      draft.grants.push({ before: job, after: leased });
      claimed.push(leased);
      draft.changedAt = mutation.now;
    }

    draft.openings.push({ claim: mutation, vacant: mutation.maxJobs - claimed.length });

    return { ok: true, kind: "claim", jobs: claimed };
  },

  heartbeat(draft, mutation) {
    const found = findLiveLease(draft, mutation.jobId, mutation.leaseToken, mutation.now);

    if (!found.ok) return { ...found, kind: "heartbeat" };

    const job: LeasedJob = {
      ...found.job,
      lease: {
        ...found.job.lease,
        heartbeatAt: mutation.now,
        expiresAt: addSeconds(mutation.now, mutation.leaseSeconds),
      },
    };

    draft.jobs[found.index] = job;
    draft.changedAt = mutation.now;

    return { ok: true, kind: "heartbeat", job };
  },

  complete(draft, mutation) {
    if (!draft.jobs.some((job) => job.id === mutation.jobId)) {
      return { ...completedBefore(draft, mutation), kind: "complete" };
    }

    const found = findLiveLease(draft, mutation.jobId, mutation.leaseToken, mutation.now);

    if (!found.ok) return { ...found, kind: "complete" };

    const fields: CompletedJob = {
      jobId: found.job.id,
      leaseToken: mutation.leaseToken,
      completedAt: mutation.now,
      expiresAt: addSeconds(mutation.now, mutation.retainSeconds),
    };

    draft.completed.push(
      found.job.idempotencyKey === undefined
        ? fields
        : { ...fields, idempotencyKey: found.job.idempotencyKey },
    );
    draft.jobs.splice(found.index, 1);
    draft.changedAt = mutation.now;

    return { ok: true, kind: "complete", jobId: mutation.jobId, alreadyCompleted: false };
  },
};

function leaseJob(job: QueueJob, claim: MutationOf<"claim">, token: LeaseToken): LeasedJob {
  return {
    ...job,
    state: "leased",
    attempts: job.attempts + 1,
    lease: {
      token,
      workerId: claim.workerId,
      heartbeatAt: claim.now,
      expiresAt: addSeconds(claim.now, claim.leaseSeconds),
    },
  };
}

function openDraft(
  source: QueueFile,
  leaseTokenFor: (grant: number) => LeaseToken,
  limits: Limits,
): QueueDraft {
  return {
    source,
    jobs: [...source.jobs],
    completed: supersede(source.jobs, source.completed),
    grants: [],
    openings: [],
    leaseTokenFor,
    limits,
    shed: { pushes: 0, leases: 0 },
    changedAt: undefined,
    lastMutationAt: source.updatedAt,
  };
}

function applyMutation<K extends MutationKind>(
  draft: QueueDraft,
  mutation: MutationOf<K>,
): ResultOf<K> {
  const handler: Handlers[K] = handlers[mutation.kind];

  draft.lastMutationAt = mutation.now;

  return handler(draft, mutation);
}

interface SerializedQueue {
  readonly file: QueueFile;
  readonly body: string;
  readonly bytes: number;
}

function serializeDraft(
  draft: QueueDraft,
  completed: readonly CompletedJob[],
  commitId: CommitId,
): SerializedQueue {
  const { completed: _previous, ...rest } = draft.source;

  const live: QueueFile = {
    ...rest,
    revision: draft.source.revision + 1,
    updatedAt: draft.changedAt ?? draft.lastMutationAt,
    commitId,
    jobs: draft.jobs,
  };

  const file = completed.length === 0 ? live : { ...live, completed };
  const body = JSON.stringify(file);

  return { file, body, bytes: new TextEncoder().encode(body).byteLength };
}

function evictOldest(
  completed: readonly CompletedJob[],
  overflow: number,
): readonly CompletedJob[] {
  let freed = 0;
  let evicted = 0;

  for (const job of completed) {
    if (freed >= overflow) break;

    freed += serializedBytes(job) + 1;
    evicted += 1;
  }

  return completed.slice(evicted);
}

function admitWithin(
  room: number,
  openings: readonly Opening[],
  leaseToken: () => LeaseToken,
): Limits["admitPush"] {
  let remaining = room;
  let next = 0;
  let filled = 0;

  return (job, claimsBefore) => {
    if (next < claimsBefore) {
      next = claimsBefore;
      filled = 0;
    }

    let opening = openings[next];

    while (opening && filled >= opening.vacant) {
      next += 1;
      filled = 0;
      opening = openings[next];
    }

    const stored = opening ? leaseJob(job, opening.claim, leaseToken()) : job;
    const bytes = serializedBytes(stored) + 1;

    if (bytes > remaining) return false;

    remaining -= bytes;
    filled += 1;

    return true;
  };
}

function affordableGrants({ grants, jobs, lastMutationAt }: QueueDraft, overflow: number): number {
  let excess = overflow;
  let kept = grants.length;

  for (const { before, after } of grants.toReversed()) {
    if (excess <= 0) break;

    excess -= serializedBytes(after) - serializedBytes(before);
    kept -= 1;
  }

  if (kept > 0) return kept;

  const granted = new Set(grants.map(({ after }) => after.lease.token));

  const leasedAnyway = jobs.some(
    (job) =>
      job.state === "leased" &&
      !granted.has(job.lease.token) &&
      !isAtOrAfter(lastMutationAt, job.lease.expiresAt),
  );

  return leasedAnyway ? 0 : 1;
}

export function serializedBytes(value: QueueFile | QueueJob | CompletedJob | JsonValue): number {
  return new TextEncoder().encode(JSON.stringify(value)).byteLength;
}

type ApplyMutation = <K extends MutationKind>(mutation: MutationOf<K>) => ResultOf<K>;

export type BatchMutation<A> = (apply: ApplyMutation) => A;

export interface Shed {
  readonly pushes: number;
  readonly leases: number;
}

export type BatchPlan<A> = {
  readonly file: QueueFile;
  readonly results: readonly A[];
  readonly shed: Shed;
} & (
  | { readonly changed: false }
  | {
      readonly changed: true;
      readonly body: string;
      readonly bytes: number;
      readonly evicted: number;
    }
);

interface Replay<A> {
  readonly draft: QueueDraft;
  readonly results: readonly A[];
}

interface Attempt<A> extends Replay<A>, SerializedQueue {}

function shedNewWork<A>(
  attempt: (limits: Limits) => Attempt<A>,
  leaseToken: () => LeaseToken,
  maxBytes: number,
): Attempt<A> {
  let planned = attempt(refuseAllPushes);
  const wantedGrants = planned.draft.grants.length;

  if (planned.bytes <= maxBytes) {
    const unusedComma = planned.draft.jobs.length === 0 ? 1 : 0;
    const room = maxBytes - planned.bytes + unusedComma;
    const admitPush = admitWithin(room, planned.draft.openings, leaseToken);
    const admitted = attempt({ ...unlimited, admitPush });

    return admitted.bytes <= maxBytes ? admitted : planned;
  }

  while (planned.bytes > maxBytes) {
    const maxGrants = affordableGrants(planned.draft, planned.bytes - maxBytes);

    if (maxGrants >= planned.draft.grants.length) break;

    planned = attempt({ ...refuseAllPushes, maxGrants });
    planned.draft.shed.leases = wantedGrants - planned.draft.grants.length;
  }

  return planned;
}

export const planBatch = Effect.fn(function* <A>(
  source: QueueFile,
  mutations: readonly BatchMutation<A>[],
  newLeaseToken: () => LeaseToken,
  maxBytes: number,
  commitId: CommitId,
): Effect.fn.Return<BatchPlan<A>, InvariantViolation> {
  const tokens: LeaseToken[] = [];
  const leaseTokenFor = (grant: number): LeaseToken => (tokens[grant] ??= newLeaseToken());

  const replay = (limits: Limits): Replay<A> => {
    const draft = openDraft(source, leaseTokenFor, limits);
    const results = mutations.map((mutation) => mutation((input) => applyMutation(draft, input)));

    return { draft, results };
  };

  const full = replay(unlimited);
  const changedAt = full.draft.changedAt;

  const unchanged = ({ results, draft }: Replay<A>): BatchPlan<A> => ({
    file: source,
    changed: false,
    results,
    shed: draft.shed,
  });

  if (changedAt === undefined) return unchanged(full);

  const completed = full.draft.completed.filter((job) => !isAtOrAfter(changedAt, job.expiresAt));
  let planned: Attempt<A> = { ...full, ...serializeDraft(full.draft, completed, commitId) };

  if (planned.bytes > maxBytes && completed.length > 0) {
    const kept = evictOldest(completed, planned.bytes - maxBytes);

    planned = { ...full, ...serializeDraft(full.draft, kept, commitId) };
  }

  if (planned.bytes > maxBytes) {
    planned = shedNewWork(
      (limits) => {
        const limited = replay(limits);

        return { ...limited, ...serializeDraft(limited.draft, [], commitId) };
      },
      () => leaseTokenFor(0),
      maxBytes,
    );
  }

  const { draft, results, file, body, bytes } = planned;

  if (draft.changedAt === undefined) return unchanged(planned);

  const violation = invariantViolation(file.jobs, file.completed);

  if (violation) {
    return yield* new InvariantViolation({
      queue: source.queue,
      message: `commit for queue ${source.queue} would break an invariant: ${violation}`,
    });
  }

  const evicted = completed.length - (file.completed?.length ?? 0);

  return { file, changed: true, body, bytes, evicted, results, shed: draft.shed };
});

export function emptyQueue(queue: QueueName, now: Instant): QueueFile {
  return {
    version: 1,
    queue,
    broker: { kind: "durable-object", name: queue },
    revision: 0,
    updatedAt: now,
    jobs: [],
  };
}

function supersede(
  jobs: readonly QueueJob[],
  completed: readonly CompletedJob[] = [],
): CompletedJob[] {
  const keys = new Set(jobs.map((job) => job.idempotencyKey));

  return completed.filter(
    (job) => job.idempotencyKey === undefined || !keys.has(job.idempotencyKey),
  );
}

export function publicJob(job: QueueJob): PublicJob {
  if (job.state === "pending") return job;

  const { token: _token, ...lease } = job.lease;

  return { ...job, lease };
}

export function publicQueueFile(file: QueueFile): PublicQueueFile {
  const { completed, ...rest } = file;
  const shown: PublicQueueFile = { ...rest, jobs: file.jobs.map(publicJob) };

  if (completed === undefined) return shown;

  return { ...shown, completed: completed.map(({ leaseToken: _leaseToken, ...job }) => job) };
}

function completedBefore(
  draft: QueueDraft,
  mutation: MutationOf<"complete">,
): { ok: true; jobId: JobId; alreadyCompleted: true } | LeaseFailure {
  const completed = draft.completed.find((job) => job.jobId === mutation.jobId);

  if (!completed || isAtOrAfter(mutation.now, completed.expiresAt)) {
    return { ok: false, code: "job_not_found", message: "job does not exist" };
  }

  if (completed.leaseToken !== mutation.leaseToken) {
    return { ok: false, code: "lease_mismatch", message: "lease token does not own this job" };
  }

  return { ok: true, jobId: mutation.jobId, alreadyCompleted: true };
}

function isClaimable(job: QueueJob, now: Instant): boolean {
  return job.state === "pending" || isAtOrAfter(now, job.lease.expiresAt);
}

function findLiveLease(
  draft: QueueDraft,
  jobId: JobId,
  leaseToken: LeaseToken,
  now: Instant,
): { ok: true; index: number; job: LeasedJob } | LeaseFailure {
  const index = draft.jobs.findIndex((candidate) => candidate.id === jobId);
  const job = draft.jobs[index];

  if (!job || job.state !== "leased") {
    return { ok: false, code: "job_not_found", message: "job is not leased" };
  }

  if (job.lease.token !== leaseToken) {
    return { ok: false, code: "lease_mismatch", message: "lease token does not own this job" };
  }

  if (isAtOrAfter(now, job.lease.expiresAt)) {
    return { ok: false, code: "lease_expired", message: "job lease has expired" };
  }

  return { ok: true, index, job };
}

export function parseQueueFile(
  text: string,
  expectedQueue: QueueName,
): Effect.Effect<QueueFile, QueueFileError> {
  const malformed = new MalformedQueueFile({
    queue: expectedQueue,
    message: `R2 object for queue ${expectedQueue} is malformed`,
  });

  const incompatible = new IncompatibleQueueFile({
    queue: expectedQueue,
    message: `R2 object for queue ${expectedQueue} has an incompatible format`,
  });

  return Effect.gen(function* () {
    const json = yield* Schema.decodeUnknownEffect(JsonText)(text).pipe(
      Effect.mapError(() => malformed),
    );

    const identity = yield* Schema.decodeUnknownEffect(QueueIdentitySchema)(json).pipe(
      Effect.mapError(() => incompatible),
    );

    if (identity.queue !== expectedQueue) return yield* incompatible;

    return yield* Schema.decodeUnknownEffect(QueueFileSchema)(json).pipe(
      Effect.mapError(() => malformed),
    );
  });
}
