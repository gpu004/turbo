import { DurableObject } from "cloudflare:workers";
import {
  type Cause,
  Clock,
  Context,
  Data,
  Deferred,
  Effect,
  Fiber,
  Layer,
  ManagedRuntime,
  Option,
  Predicate,
  Ref,
  Schedule,
} from "effect";
import { Settings } from "./config";
import {
  currentInstant,
  Ids,
  type CommitId,
  type IdempotencyKey,
  type Instant,
  type JobId,
  type JsonValue,
  type LeaseToken,
  type QueueName,
  type WorkerId,
} from "./domain";
import { causeMessage, log, logger } from "./log";
import { decode, encode, type Encoded } from "./rpc";
import {
  emptyQueue,
  parseQueueFile,
  planBatch,
  publicQueueFile,
  serializedBytes,
  type BatchMutation,
  type InvariantViolation,
  type MutationKind,
  type MutationOf,
  type PublicQueueFile,
  type QueueFile,
  type QueueFileError,
  type ResultOf,
  type Shed,
} from "./model";

const RETRYABLE_R2_CODE = /\((?:10058|10001|10043|10054)\)\s*$/u;

export class StorageFailure extends Data.TaggedError("StorageFailure")<{
  readonly message: string;
  readonly retryable: boolean;
}> {}

function storageFailure(action: string, queue: QueueName, detail: string): StorageFailure {
  return new StorageFailure({
    message: `R2 ${action} for queue ${queue} failed: ${detail}`,
    retryable: RETRYABLE_R2_CODE.test(detail),
  });
}

export class Overloaded extends Data.TaggedError("Overloaded")<{
  readonly message: string;
}> {}

export class CompareAndSetConflict extends Data.TaggedError("CompareAndSetConflict")<{
  readonly message: string;
}> {}

export class CommitAttemptsExhausted extends Data.TaggedError("CommitAttemptsExhausted")<{
  readonly message: string;
}> {}

export class QueueBindingConflict extends Data.TaggedError("QueueBindingConflict")<{
  readonly message: string;
}> {}

type CommitError = StorageFailure | QueueFileError | InvariantViolation | CommitAttemptsExhausted;

export type BrokerError = CommitError | QueueBindingConflict | Overloaded;

export interface Unavailable {
  readonly ok: false;
  readonly kind: "unavailable";
  readonly code: "overloaded" | "storage_unavailable";
  readonly message: string;
}

export interface StoredQueue {
  readonly text: string;
  readonly etag: string;
}

export class QueueStore extends Context.Service<
  QueueStore,
  {
    readonly get: (queue: QueueName) => Effect.Effect<Option.Option<StoredQueue>, StorageFailure>;
    readonly put: (
      queue: QueueName,
      body: string,
      etag: Option.Option<string>,
    ) => Effect.Effect<Option.Option<string>, StorageFailure>;
  }
>()("turbo/QueueStore") {
  static fromBucket(bucket: R2Bucket): Layer.Layer<QueueStore> {
    return Layer.succeed(QueueStore, {
      get: (queue) =>
        Effect.tryPromise({
          try: async () => {
            const object = await bucket.get(objectKey(queue));

            if (!object) return Option.none();

            return Option.some({ text: await object.text(), etag: object.etag });
          },
          catch: (error) =>
            storageFailure("read", queue, error instanceof Error ? error.message : String(error)),
        }),
      put: (queue, body, etag) =>
        Effect.tryPromise({
          try: async () => {
            const stored = await bucket.put(objectKey(queue), body, {
              onlyIf: Option.match(etag, {
                onNone: () => ({ etagDoesNotMatch: "*" }),
                onSome: (etagMatches) => ({ etagMatches }),
              }),
              httpMetadata: { contentType: "application/json" },
            });

            return Option.fromNullishOr(stored?.etag);
          },
          catch: (error) =>
            storageFailure("write", queue, error instanceof Error ? error.message : String(error)),
        }),
    });
  }
}

export class Background extends Context.Service<
  Background,
  { readonly run: (work: Effect.Effect<void>) => Effect.Effect<void> }
>()("turbo/Background") {
  static waitUntil(ctx: DurableObjectState): Layer.Layer<Background> {
    return Layer.succeed(Background, {
      run: (work) =>
        Effect.gen(function* () {
          const fiber = yield* Effect.forkDetach(work);

          ctx.waitUntil(Effect.runPromise(Fiber.await(fiber)));
        }),
    });
  }
}

interface Snapshot {
  readonly file: QueueFile;
  readonly etag: Option.Option<string>;
}

interface PendingCommand {
  readonly prepare: (now: Instant) => BatchMutation<Effect.Effect<void>>;
  readonly fail: (cause: Cause.Cause<CommitError>) => Effect.Effect<void>;
}

interface Settled {
  readonly deliveries: readonly Effect.Effect<void>[];
  readonly shed: Shed;
  readonly stored?: {
    readonly revision: number;
    readonly bytes: number;
    readonly evicted: number;
  };
}

interface FlushState {
  readonly pending: readonly PendingCommand[];
  readonly pendingBytes: number;
  readonly refused: number;
  readonly idle: Deferred.Deferred<void> | undefined;
}

const MAX_COMMIT_ATTEMPTS = 5;

const RETRY_REASONS = {
  CompareAndSetConflict: "lost_compare_and_set",
  StorageFailure: "storage_failure",
} as const;

type Retryable = CompareAndSetConflict | (StorageFailure & { readonly retryable: true });

function isRetryable(error: CommitError | CompareAndSetConflict): error is Retryable {
  return (
    Predicate.isTagged(error, "CompareAndSetConflict") ||
    (Predicate.isTagged(error, "StorageFailure") && error.retryable)
  );
}

export class Broker extends Context.Service<
  Broker,
  {
    readonly push: (
      queue: QueueName,
      payload: JsonValue,
      idempotencyKey: IdempotencyKey | undefined,
    ) => Effect.Effect<ResultOf<"push">, BrokerError>;
    readonly claim: (
      queue: QueueName,
      workerId: WorkerId,
      maxJobs: number,
    ) => Effect.Effect<ResultOf<"claim">, BrokerError>;
    readonly heartbeat: (
      queue: QueueName,
      jobId: JobId,
      leaseToken: LeaseToken,
    ) => Effect.Effect<ResultOf<"heartbeat">, BrokerError>;
    readonly complete: (
      queue: QueueName,
      jobId: JobId,
      leaseToken: LeaseToken,
    ) => Effect.Effect<ResultOf<"complete">, BrokerError>;
    readonly inspect: (queue: QueueName) => Effect.Effect<PublicQueueFile, BrokerError>;
  }
>()("turbo/Broker") {
  static readonly layer = Layer.effect(
    Broker,
    Effect.gen(function* () {
      const settings = yield* Settings;
      const ids = yield* Ids;
      const background = yield* Background;
      const commits = yield* makeCommitProtocol;
      const boundQueue = yield* Ref.make(Option.none<QueueName>());
      const flush = yield* Ref.make<FlushState>({
        pending: [],
        pendingBytes: 0,
        refused: 0,
        idle: undefined,
      });

      const bindQueue = Effect.fn(function* (queue: QueueName) {
        const bound = yield* Ref.modify(boundQueue, (current) =>
          Option.isSome(current) && current.value !== queue
            ? [false, current]
            : [true, Option.some(queue)],
        );

        if (!bound) {
          return yield* new QueueBindingConflict({
            message: "Durable Object received operations for two queue names",
          });
        }
      });

      const flushLoop = (idle: Deferred.Deferred<void>) =>
        Effect.gen(function* () {
          yield* Effect.sleep(settings.batchWindowMs);

          while (true) {
            yield* commits.waitForTurn;

            const { pending: batch, refused } = yield* Ref.getAndUpdate(flush, (state) => ({
              pending: [],
              pendingBytes: 0,
              refused: 0,
              idle: state.pending.length === 0 ? undefined : state.idle,
            }));

            if (batch.length === 0) return;

            const queue = yield* Ref.get(boundQueue);

            if (Option.isNone(queue)) return yield* Effect.die("queue broker is not initialized");

            if (refused > 0) yield* log("mutations_refused", { queue: queue.value, refused });

            yield* commits.commit(queue.value, batch).pipe(
              Effect.matchCauseEffect({
                onSuccess: (deliveries) => Effect.all(deliveries, { discard: true }),
                onFailure: (cause) =>
                  Effect.forEach(batch, (command) => command.fail(cause), { discard: true }),
              }),
            );
          }
        }).pipe(Effect.ensuring(Deferred.succeed(idle, undefined)));

      const enqueue = Effect.fn(function* <K extends MutationKind>(
        queue: QueueName,
        mutation: (now: Instant) => MutationOf<K>,
        bytes = 0,
      ) {
        yield* bindQueue(queue);

        const result = yield* Deferred.make<ResultOf<K>, CommitError>();
        const idle = yield* Deferred.make<void>();

        const command: PendingCommand = {
          prepare: (now) => {
            const prepared = mutation(now);

            return (apply) => Deferred.succeed(result, apply(prepared)).pipe(Effect.asVoid);
          },
          fail: (cause) => Deferred.failCause(result, cause).pipe(Effect.asVoid),
        };

        const queued = yield* Ref.modify(
          flush,
          (state): ["start" | "joined" | "full", FlushState] => {
            const full =
              state.pending.length >= settings.maxPendingMutations ||
              (bytes > 0 &&
                state.pending.length > 0 &&
                state.pendingBytes + bytes > settings.maxQueueBytes);

            if (full) return ["full", { ...state, refused: state.refused + 1 }];

            const joined = {
              ...state,
              pending: [...state.pending, command],
              pendingBytes: state.pendingBytes + bytes,
            };

            return state.idle === undefined ? ["start", { ...joined, idle }] : ["joined", joined];
          },
        );

        if (queued === "full") {
          return yield* new Overloaded({
            message: "too many mutations are waiting for the next commit",
          });
        }

        if (queued === "start") yield* background.run(flushLoop(idle));

        return yield* Deferred.await(result);
      });

      return {
        push: Effect.fn(function* (queue, payload, idempotencyKey) {
          const id = ids.newJobId();

          return yield* enqueue(
            queue,
            (now) => ({ kind: "push", id, idempotencyKey, payload, now }),
            serializedBytes(payload),
          );
        }),

        claim: Effect.fn(function* (queue, workerId, maxJobs) {
          return yield* enqueue(queue, (now) => ({
            kind: "claim",
            workerId,
            maxJobs,
            leaseSeconds: settings.leaseSeconds,
            now,
          }));
        }),

        heartbeat: Effect.fn(function* (queue, jobId, leaseToken) {
          return yield* enqueue(queue, (now) => ({
            kind: "heartbeat",
            jobId,
            leaseToken,
            leaseSeconds: settings.leaseSeconds,
            now,
          }));
        }),

        complete: Effect.fn(function* (queue, jobId, leaseToken) {
          return yield* enqueue(queue, (now) => ({
            kind: "complete",
            jobId,
            leaseToken,
            retainSeconds: settings.completedRetentionSeconds,
            now,
          }));
        }),

        inspect: Effect.fn(function* (queue) {
          yield* bindQueue(queue);

          const { idle } = yield* Ref.get(flush);

          if (idle) yield* Deferred.await(idle);

          return yield* commits.inspect(queue);
        }),
      };
    }),
  );
}

const makeCommitProtocol = Effect.gen(function* () {
  const settings = yield* Settings;
  const ids = yield* Ids;
  const store = yield* QueueStore;
  const snapshotRef = yield* Ref.make(Option.none<Snapshot>());
  const lastPutAt = yield* Ref.make(Option.none<number>());

  const reload = Effect.fn(function* (queue: QueueName) {
    const object = yield* store.get(queue);

    const snapshot: Snapshot = Option.isSome(object)
      ? {
          file: yield* parseQueueFile(object.value.text, queue),
          etag: Option.some(object.value.etag),
        }
      : { file: emptyQueue(queue, yield* currentInstant), etag: Option.none() };

    yield* Ref.set(snapshotRef, Option.some(snapshot));

    return snapshot;
  });

  const waitForTurn = Effect.gen(function* () {
    const last = yield* Ref.get(lastPutAt);

    if (Option.isNone(last)) return;

    const elapsed = (yield* Clock.currentTimeMillis) - last.value;

    if (elapsed < settings.commitIntervalMs) {
      yield* Effect.sleep(settings.commitIntervalMs - elapsed);
    }
  });

  const pacedPut = Effect.fn(function* (
    queue: QueueName,
    body: string,
    etag: Option.Option<string>,
  ) {
    yield* waitForTurn;
    yield* Ref.set(lastPutAt, Option.some(yield* Clock.currentTimeMillis));

    return yield* store.put(queue, body, etag);
  });

  const commitOnce = Effect.fn(function* (
    queue: QueueName,
    batch: readonly PendingCommand[],
    unconfirmed: Map<CommitId, Settled>,
  ): Effect.fn.Return<Settled, CommitError | CompareAndSetConflict> {
    yield* waitForTurn;

    const cached = yield* Ref.get(snapshotRef);
    const snapshot = Option.isSome(cached) ? cached.value : yield* reload(queue);
    const landed = snapshot.file.commitId && unconfirmed.get(snapshot.file.commitId);

    if (landed) return landed;

    const commitId = ids.newCommitId();
    const now = yield* currentInstant;

    const plan = yield* planBatch(
      snapshot.file,
      batch.map((command) => command.prepare(now)),
      ids.newLeaseToken,
      settings.maxQueueBytes,
      commitId,
    );

    if (!plan.changed) return { deliveries: plan.results, shed: plan.shed };

    const settled: Settled = {
      deliveries: plan.results,
      shed: plan.shed,
      stored: { revision: plan.file.revision, bytes: plan.bytes, evicted: plan.evicted },
    };

    const stored = yield* pacedPut(queue, plan.body, snapshot.etag).pipe(
      Effect.tapError(() =>
        Effect.sync(() => unconfirmed.set(commitId, settled)).pipe(
          Effect.andThen(Ref.set(snapshotRef, Option.none())),
        ),
      ),
    );

    if (Option.isNone(stored)) {
      yield* Ref.set(snapshotRef, Option.none());

      return yield* new CompareAndSetConflict({
        message: `R2 object for queue ${queue} changed during the commit`,
      });
    }

    yield* Ref.set(snapshotRef, Option.some({ file: plan.file, etag: stored }));

    return settled;
  });

  const commit = Effect.fn(function* (queue: QueueName, batch: readonly PendingCommand[]) {
    const startedAt = yield* Clock.currentTimeMillis;
    const unconfirmed = new Map<CommitId, Settled>();
    let attempts = 0;

    const progress = Clock.currentTimeMillis.pipe(
      Effect.map((now) => ({
        queue,
        batch: batch.length,
        attempts,
        durationMs: now - startedAt,
      })),
    );

    const { deliveries, shed, stored } = yield* Effect.suspend(() => {
      attempts += 1;

      return commitOnce(queue, batch, unconfirmed);
    }).pipe(
      Effect.tapError((error) =>
        isRetryable(error) && attempts < MAX_COMMIT_ATTEMPTS
          ? log("commit_retried", {
              queue,
              attempt: attempts,
              reason: RETRY_REASONS[error._tag],
              error: error.message,
            })
          : Effect.void,
      ),
      Effect.retry({
        times: MAX_COMMIT_ATTEMPTS - 1,
        while: isRetryable,
        schedule: Schedule.exponential("100 millis").pipe(Schedule.jittered),
      }),
      Effect.catchIf(isRetryable, (error) =>
        Effect.fail(
          new CommitAttemptsExhausted({
            message: `queue commit failed after ${MAX_COMMIT_ATTEMPTS} attempts: ${error.message}`,
          }),
        ),
      ),
      Effect.tapCause((cause) =>
        progress.pipe(
          Effect.flatMap((fields) =>
            log("commit_failed", { ...fields, error: causeMessage(cause) }),
          ),
        ),
      ),
    );

    if (shed.pushes + shed.leases > 0) yield* log("commit_shed", { queue, ...shed });

    if (stored) yield* log("commit_succeeded", { ...(yield* progress), ...stored });

    return deliveries;
  });

  const inspect = Effect.fn(function* (queue: QueueName) {
    const snapshot = yield* reload(queue);

    return publicQueueFile(snapshot.file);
  });

  return { waitForTurn, commit, inspect };
});

export class QueueBroker extends DurableObject<Env> {
  private readonly runtime: ManagedRuntime.ManagedRuntime<Broker, never>;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.runtime = ManagedRuntime.make(
      Broker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Settings.fromEnv(env),
            Ids.layer,
            QueueStore.fromBucket(env.QUEUE_BUCKET),
            Background.waitUntil(ctx),
          ),
        ),
        Layer.merge(logger),
      ),
    );
  }

  push(
    queue: QueueName,
    payload: Encoded<JsonValue>,
    idempotencyKey: IdempotencyKey | undefined,
  ): Promise<Encoded<ResultOf<"push"> | Unavailable>> {
    return this.mutate(Broker.use((broker) => broker.push(queue, decode(payload), idempotencyKey)));
  }

  claim(
    queue: QueueName,
    workerId: WorkerId,
    maxJobs: number,
  ): Promise<Encoded<ResultOf<"claim"> | Unavailable>> {
    return this.mutate(Broker.use((broker) => broker.claim(queue, workerId, maxJobs)));
  }

  heartbeat(
    queue: QueueName,
    jobId: JobId,
    leaseToken: LeaseToken,
  ): Promise<Encoded<ResultOf<"heartbeat"> | Unavailable>> {
    return this.mutate(Broker.use((broker) => broker.heartbeat(queue, jobId, leaseToken)));
  }

  complete(
    queue: QueueName,
    jobId: JobId,
    leaseToken: LeaseToken,
  ): Promise<Encoded<ResultOf<"complete"> | Unavailable>> {
    return this.mutate(Broker.use((broker) => broker.complete(queue, jobId, leaseToken)));
  }

  inspect(queue: QueueName): Promise<Encoded<PublicQueueFile>> {
    return this.run(Broker.use((broker) => broker.inspect(queue)));
  }

  private mutate<A>(
    effect: Effect.Effect<A, BrokerError, Broker>,
  ): Promise<Encoded<A | Unavailable>> {
    const unavailable = (code: Unavailable["code"], message: string): Unavailable => ({
      ok: false,
      kind: "unavailable",
      code,
      message,
    });

    return this.run(
      effect.pipe(
        Effect.catchTags({
          Overloaded: (error) => Effect.succeed(unavailable("overloaded", error.message)),
          CommitAttemptsExhausted: (error) =>
            Effect.succeed(unavailable("storage_unavailable", error.message)),
        }),
      ),
    );
  }

  private run<A>(effect: Effect.Effect<A, BrokerError, Broker>): Promise<Encoded<A>> {
    return this.runtime.runPromise(effect.pipe(Effect.map(encode)));
  }
}

function objectKey(queue: QueueName): string {
  return `queues/${encodeURIComponent(queue)}/queue.json`;
}
