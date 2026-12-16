import { appendFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { Data, Effect, Option, Schema } from "effect";
import type { TestHarness } from "wrangler";
import type { SettingsEnv } from "../../src/config.ts";
import { currentInstant, JsonText, JsonValue, QueueName } from "../../src/domain.ts";
import { faultKey, R2TraceLine, type R2Fault, type R2Operation } from "./r2-trace.ts";

export const QUEUE = QueueName.make("drive");

const ANSWER_TIMEOUT_MS = 30_000;

export interface Scenario {
  readonly about: string;
  readonly vars?: SettingsEnv;
  readonly run: (drive: Drive) => Promise<void>;
}

class ExpectationFailed extends Data.TaggedError("ExpectationFailed")<{
  readonly message: string;
}> {}

const Job = Schema.Struct({
  id: Schema.String,
  payload: JsonValue,
  attempts: Schema.Number,
  state: Schema.String,
  lease: Schema.optionalKey(
    Schema.Struct({
      token: Schema.optionalKey(Schema.String),
      workerId: Schema.String,
      expiresAt: Schema.String,
    }),
  ),
});

export type Job = typeof Job.Type;

const Answer = Schema.Struct({
  error: Schema.optionalKey(Schema.Struct({ code: Schema.String, message: Schema.String })),
  job: Schema.optionalKey(Job),
  jobs: Schema.optionalKey(Schema.Array(Job)),
  jobId: Schema.optionalKey(Schema.String),
  duplicate: Schema.optionalKey(Schema.Boolean),
  alreadyCompleted: Schema.optionalKey(Schema.Boolean),
  completed: Schema.optionalKey(Schema.Array(Schema.Struct({ jobId: Schema.String }))),
  revision: Schema.optionalKey(Schema.Number),
});

export interface Reply extends Omit<typeof Answer.Type, "jobs"> {
  readonly status: number;
  readonly retryAfter: string | null;
  readonly jobs: readonly Job[];
}

export type Drive = Awaited<ReturnType<typeof startDrive>>;

export async function startDrive(server: TestHarness, evidence: string) {
  const { url } = await server.listen();
  const worker = server.getWorker<Env>();
  const env = await worker.getEnv();
  let lastAnswer = "none";

  const failure = (what: string, expected: string, actual: string) =>
    new ExpectationFailed({
      message: `${what}\n  expected: ${expected}\n  actual:   ${actual}\n  last answer: ${lastAnswer}`,
    });

  const request = async (
    method: string,
    path: string,
    body?: JsonValue,
    headers: Readonly<Record<string, string>> = {},
  ): Promise<Reply> => {
    const at = Effect.runSync(currentInstant);

    const response = await fetch(new URL(path, url), {
      method,
      headers: { "content-type": "application/json", ...headers },
      body: body === undefined ? null : JSON.stringify(body),
      signal: AbortSignal.timeout(ANSWER_TIMEOUT_MS),
    }).catch((error: unknown) => {
      throw failure(`${method} ${path} is answered`, "an HTTP response", String(error));
    });

    const { status } = response;
    const retryAfter = response.headers.get("retry-after");
    const text = await response.text();
    const json = Option.getOrElse(Schema.decodeOption(JsonText)(text), () => text);

    lastAnswer = `${method} ${path} -> ${status} ${text.slice(0, 500)}`;
    appendFileSync(
      join(evidence, "http.jsonl"),
      `${JSON.stringify({ at, method, path, headers, body, status, retryAfter, response: json })}\n`,
    );

    const answer = Schema.decodeUnknownOption(Answer)(json);

    if (Option.isNone(answer)) {
      throw failure(`${method} ${path} is answered`, "a body that the API documents", text);
    }

    return { ...answer.value, jobs: answer.value.jobs ?? [], status, retryAfter };
  };

  const withLease = (action: "heartbeat" | "complete", { id, lease }: Job) =>
    request("POST", `/queues/${QUEUE}/jobs/${id}/${action}`, { leaseToken: lease?.token ?? null });

  return {
    env,
    request,

    expect(what: string, actual: unknown, expected: unknown): void {
      if (isDeepStrictEqual(actual, expected)) return;

      throw failure(what, JSON.stringify(expected), JSON.stringify(actual));
    },

    push: (payload: JsonValue, idempotencyKey?: string) =>
      request(
        "POST",
        `/queues/${QUEUE}/jobs`,
        { payload },
        idempotencyKey === undefined ? {} : { "idempotency-key": idempotencyKey },
      ),

    claim: (workerId: string, maxJobs = 1) =>
      request("POST", `/queues/${QUEUE}/claims`, { workerId, maxJobs }),

    heartbeat: (claimed: Job) => withLease("heartbeat", claimed),

    complete: (claimed: Job) => withLease("complete", claimed),

    inspect: () => request("GET", `/queues/${QUEUE}`),

    only<A>(what: string, items: readonly A[]): A {
      const [item] = items;

      if (item !== undefined && items.length === 1) return item;

      throw failure(what, "exactly one", JSON.stringify(items));
    },

    async eventually<A>(what: string, probe: () => Promise<A | undefined>): Promise<A> {
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const found = await probe();

        if (found !== undefined) return found;

        await sleep(100);
      }

      throw failure(what, "within 100 tries", "never");
    },

    restartBroker: () => worker.evictDurableObject("QueueBroker", { name: QUEUE }),

    async failR2(op: R2Operation["op"], fault: R2Fault): Promise<void> {
      await env.QUEUE_BUCKET.put(faultKey(op), JSON.stringify(fault));
    },

    r2Operations: () =>
      server
        .getLogs()
        .flatMap(({ message }) => Option.toArray(Schema.decodeOption(R2TraceLine)(message)))
        .map(({ r2 }) => r2),

    async saveStored(name: string): Promise<void> {
      const stored = await env.QUEUE_BUCKET.get(`queues/${QUEUE}/queue.json`);

      writeFileSync(join(evidence, `queue.${name}.json`), stored ? await stored.text() : "null");
    },
  };
}
