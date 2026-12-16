import { Clock, Effect, Layer, Option } from "effect";
import { QueueStore, StorageFailure, type StoredQueue } from "../src/broker";
import type { QueueName } from "../src/domain";
import { parseQueueFile, type QueueFile } from "../src/model";

export interface MemoryStore {
  readonly layer: Layer.Layer<QueueStore>;
  readonly puts: () => number;
  readonly putTimes: () => readonly number[];
  readonly file: (queue: QueueName) => QueueFile | undefined;
}

type PutFailure = (
  put: number,
) => { readonly landed: boolean; readonly retryable: boolean } | undefined;

export function memoryStore(
  beforePut: (write: (file: QueueFile) => void) => void = () => {},
  failPut: PutFailure = () => undefined,
): MemoryStore {
  const objects = new Map<QueueName, StoredQueue>();
  let version = 0;
  let puts = 0;
  const putTimes: number[] = [];

  const write = (queue: QueueName, text: string): string => {
    version += 1;

    const etag = `etag-${version}`;

    objects.set(queue, { text, etag });

    return etag;
  };

  const layer = Layer.succeed(QueueStore, {
    get: (queue) => Effect.sync(() => Option.fromNullishOr(objects.get(queue))),
    put: (queue, body, etag) =>
      Effect.gen(function* () {
        puts += 1;
        putTimes.push(yield* Clock.currentTimeMillis);
        beforePut((file) => write(file.queue, JSON.stringify(file)));

        const failure = failPut(puts);

        const error = new StorageFailure({
          message: "put failed",
          retryable: failure?.retryable ?? false,
        });

        if (failure && !failure.landed) return yield* error;

        if (objects.get(queue)?.etag !== Option.getOrUndefined(etag)) return Option.none();

        const stored = write(queue, body);

        if (failure) return yield* error;

        return Option.some(stored);
      }),
  });

  return {
    layer,
    puts: () => puts,
    putTimes: () => putTimes,
    file: (queue) => {
      const object = objects.get(queue);

      return object ? Effect.runSync(parseQueueFile(object.text, queue)) : undefined;
    },
  };
}
