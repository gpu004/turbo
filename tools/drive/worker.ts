import { env } from "cloudflare:workers";
import { Effect, Option, Schema } from "effect";
import { currentInstant } from "../../src/domain.ts";
import { faultKey, R2Fault, type R2Operation } from "./r2-trace.ts";

export { default, QueueBroker } from "../../src/index.ts";

const FaultText = Schema.fromJsonString(R2Fault);

const WrittenQueue = Schema.fromJsonString(
  Schema.Struct({ revision: Schema.Number, jobs: Schema.Array(Schema.Unknown) }),
);

const bucket = env.QUEUE_BUCKET;

const get = bucket.get.bind(bucket);

const put = bucket.put.bind(bucket);

async function takeFault(op: R2Operation["op"]): Promise<R2Fault | undefined> {
  const stored = await get(faultKey(op));

  if (!stored) return undefined;

  const fault = Schema.decodeSync(FaultText)(await stored.text());

  if (fault.times > 1) {
    await put(faultKey(op), JSON.stringify({ ...fault, times: fault.times - 1 }));
  } else {
    await bucket.delete(faultKey(op));
  }

  return fault;
}

type Outcome = Pick<R2Operation, "result" | "etag" | "error" | "landed">;

async function traced<A>(
  request: Pick<R2Operation, "op" | "key" | "ifMatch" | "revision" | "jobs">,
  run: () => Promise<A>,
  outcome: (value: A | null) => Outcome,
): Promise<A> {
  const startedAt = Effect.runSync(currentInstant);

  const report = (result: Outcome) => {
    console.log(JSON.stringify({ r2: { ...request, startedAt, ...result } satisfies R2Operation }));
  };

  const fault = await takeFault(request.op);

  if (fault) {
    const landed = fault.landed && (await run()) !== null;

    report({ result: "failed", error: fault.error, landed });

    throw new Error(fault.error);
  }

  try {
    const value = await run();

    report(outcome(value));

    return value;
  } catch (error) {
    report({ result: "failed", error: String(error) });

    throw error;
  }
}

bucket.get = (key: string) =>
  traced(
    { op: "get", key },
    () => get(key),
    (object) => (object ? { result: "found", etag: object.etag } : { result: "missing" }),
  );

bucket.put = (key: string, value: string, options?: R2PutOptions) => {
  const onlyIf = options?.onlyIf;
  const written = Option.getOrUndefined(Schema.decodeOption(WrittenQueue)(value));

  return traced(
    {
      op: "put",
      key,
      ...(onlyIf && "etagMatches" in onlyIf && { ifMatch: onlyIf.etagMatches }),
      ...(written && { revision: written.revision, jobs: written.jobs.length }),
    },
    () => put(key, value, options),
    (object) => (object ? { result: "stored", etag: object.etag } : { result: "conflict" }),
  );
};
