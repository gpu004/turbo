import { Context, Data, Effect, Layer } from "effect";
import type { QueueBroker } from "./broker";
import type { IdempotencyKey, JobId, JsonValue, LeaseToken, QueueName, WorkerId } from "./domain";
import { decode, encode, type Encoded } from "./rpc";

export class BrokerCallFailed extends Data.TaggedError("BrokerCallFailed")<{
  readonly message: string;
}> {}

type BrokerStub = DurableObjectStub<QueueBroker>;

function forQueue(namespace: DurableObjectNamespace<QueueBroker>, queue: QueueName) {
  const call = <A>(invoke: (broker: BrokerStub) => Promise<A>) =>
    Effect.tryPromise({
      try: () => invoke(namespace.getByName(queue)),
      catch: (error) =>
        new BrokerCallFailed({ message: error instanceof Error ? error.message : String(error) }),
    });

  const mutate = <A>(invoke: (broker: BrokerStub) => Promise<Encoded<A>>) =>
    call(invoke).pipe(Effect.map(decode));

  return {
    push: (payload: JsonValue, idempotencyKey: IdempotencyKey | undefined) =>
      mutate((broker) => broker.push(queue, encode(payload), idempotencyKey)),
    claim: (workerId: WorkerId, maxJobs: number) =>
      mutate((broker) => broker.claim(queue, workerId, maxJobs)),
    heartbeat: (jobId: JobId, leaseToken: LeaseToken) =>
      mutate((broker) => broker.heartbeat(queue, jobId, leaseToken)),
    complete: (jobId: JobId, leaseToken: LeaseToken) =>
      mutate((broker) => broker.complete(queue, jobId, leaseToken)),
    inspect: (): Effect.Effect<string, BrokerCallFailed> => call((broker) => broker.inspect(queue)),
  };
}

export class Brokers extends Context.Service<
  Brokers,
  { readonly forQueue: (queue: QueueName) => ReturnType<typeof forQueue> }
>()("turbo/Brokers") {
  static fromNamespace(namespace: DurableObjectNamespace<QueueBroker>): Layer.Layer<Brokers> {
    return Layer.succeed(Brokers, { forQueue: (queue) => forQueue(namespace, queue) });
  }
}
