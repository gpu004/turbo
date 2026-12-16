import { env } from "cloudflare:workers";
import { Effect, Option } from "effect";
import { afterEach, describe, expect, it, vi } from "vitest";
import { QueueStore, type StorageFailure } from "../src/broker";
import { QueueName } from "../src/domain";
import { memoryStore } from "./memory-store";

describe.each([
  ["in-memory", memoryStore().layer],
  ["R2", QueueStore.fromBucket(env.QUEUE_BUCKET)],
])("%s queue store", (_name, layer) => {
  const run = <A>(program: Effect.Effect<A, StorageFailure, QueueStore>) =>
    Effect.runPromise(program.pipe(Effect.provide(layer)));

  const get = (queue: QueueName) => run(QueueStore.use((store) => store.get(queue)));

  const put = (queue: QueueName, body: string, etag: Option.Option<string>) =>
    run(QueueStore.use((store) => store.put(queue, body, etag)));

  it("creates an object only when the queue has none, and reads it back", async () => {
    const queue = QueueName.make("contract-create");

    expect(await get(queue)).toEqual(Option.none());

    const etag = Option.getOrThrow(await put(queue, "first", Option.none()));

    expect(await put(queue, "second", Option.none())).toEqual(Option.none());
    expect(await get(queue)).toEqual(Option.some({ text: "first", etag }));
    expect(await get(QueueName.make("contract-other"))).toEqual(Option.none());
  });

  it("replaces an object only under its current etag", async () => {
    const queue = QueueName.make("contract-replace");
    const stale = await put(queue, "first", Option.none());
    const etag = Option.getOrThrow(await put(queue, "second", stale));

    expect(await put(queue, "third", stale)).toEqual(Option.none());
    expect(await get(queue)).toEqual(Option.some({ text: "second", etag }));
  });

  it("does not create an object under an etag", async () => {
    const queue = QueueName.make("contract-missing");

    expect(await put(queue, "first", Option.some("gone"))).toEqual(Option.none());
    expect(await get(queue)).toEqual(Option.none());
  });
});

describe("R2 objects", () => {
  it("are stored as JSON", async () => {
    const queue = QueueName.make("content-type");

    await Effect.runPromise(
      QueueStore.use((store) => store.put(queue, "{}", Option.none())).pipe(
        Effect.provide(QueueStore.fromBucket(env.QUEUE_BUCKET)),
      ),
    );

    const stored = await env.QUEUE_BUCKET.head("queues/content-type/queue.json");

    expect(stored?.httpMetadata?.contentType).toBe("application/json");
  });
});

describe("R2 errors", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it.each([
    ["too many requests (10058)", true],
    ["internal error (10001)", true],
    ["service unavailable (10043)", true],
    ["client disconnected (10054)", true],
    ["no such bucket (10006)", false],
    ["upload (10058) is not valid (10024)", false],
    ["no code, 10058", false],
  ])("classifies %j as retryable: %s", async (message, retryable) => {
    vi.spyOn(env.QUEUE_BUCKET, "get").mockRejectedValue(new Error(message));
    vi.spyOn(env.QUEUE_BUCKET, "put").mockRejectedValue(new Error(message));

    const queue = QueueName.make("rejected");

    const failures = QueueStore.use((store) =>
      Effect.all([
        Effect.flip(store.get(queue)),
        Effect.flip(store.put(queue, "body", Option.none())),
      ]),
    );

    await expect(
      Effect.runPromise(failures.pipe(Effect.provide(QueueStore.fromBucket(env.QUEUE_BUCKET)))),
    ).resolves.toMatchObject([
      { _tag: "StorageFailure", retryable },
      { _tag: "StorageFailure", retryable },
    ]);
  });
});
