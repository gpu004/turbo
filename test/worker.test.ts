import { env, exports } from "cloudflare:workers";
import { Schema } from "effect";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import type { JsonValue } from "../src/domain";
import worker from "../src/index";
import leased from "./fixtures/queue-v1/leased.json";

describe("queue Worker", () => {
  beforeAll(async () => {
    const warmup = await exports.default.fetch("https://queue.test/queues/warmup");
    expect(warmup.status).toBe(200);
  }, 30_000);

  it("pushes, deduplicates, claims, heartbeats, and completes a job", async () => {
    const firstPush = await post(
      "/queues/integration/jobs",
      {
        payload: { namespace: "42", walSequence: 1 },
      },
      { "idempotency-key": "wal-1" },
    );

    expect(firstPush.status).toBe(201);
    const first = await firstPush.json<PushResponse>();

    const duplicatePush = await post(
      "/queues/integration/jobs",
      {
        payload: { namespace: "42", walSequence: 1 },
      },
      { "idempotency-key": "wal-1" },
    );

    expect(duplicatePush.status).toBe(200);
    const duplicate = await duplicatePush.json<PushResponse>();
    expect(duplicate.duplicate).toBe(true);
    expect(duplicate.job.id).toBe(first.job.id);

    const claimResponse = await post("/queues/integration/claims", {
      workerId: "indexer-1",
      maxJobs: 1,
    });

    const claim = await claimResponse.json<ClaimResponse>();
    expect(claim.jobs).toHaveLength(1);
    expect(claim.jobs[0]?.id).toBe(first.job.id);
    const leaseToken = claim.jobs[0]?.lease?.token;
    expect(leaseToken).toBeTypeOf("string");

    if (!leaseToken) throw new Error("claim returned a job without a lease token");

    const wrongCompletion = await post(`/queues/integration/jobs/${first.job.id}/complete`, {
      leaseToken: "wrong-token",
    });

    expect(wrongCompletion.status).toBe(409);

    const heartbeat = await post(`/queues/integration/jobs/${first.job.id}/heartbeat`, {
      leaseToken,
    });

    expect(heartbeat.status).toBe(200);

    const completion = await post(`/queues/integration/jobs/${first.job.id}/complete`, {
      leaseToken,
    });

    expect(completion.status).toBe(200);

    const stateResponse = await exports.default.fetch("https://queue.test/queues/integration");
    const state = await stateResponse.json<{ jobs: unknown[]; revision: number }>();
    expect(state.jobs).toEqual([]);
    expect(state.revision).toBeGreaterThanOrEqual(4);
  });

  it("claims concurrent jobs only once", async () => {
    await Promise.all([
      post("/queues/concurrent/jobs", { payload: { n: 1 } }),
      post("/queues/concurrent/jobs", { payload: { n: 2 } }),
    ]);

    const queuedResponse = await exports.default.fetch("https://queue.test/queues/concurrent");
    const queued = await queuedResponse.json<{ jobs: unknown[]; revision: number }>();
    expect(queued.jobs).toHaveLength(2);
    expect(queued.revision).toBe(1);

    const [one, two] = await Promise.all([
      post("/queues/concurrent/claims", { workerId: "a" }),
      post("/queues/concurrent/claims", { workerId: "b" }),
    ]);

    const first = await one.json<ClaimResponse>();
    const second = await two.json<ClaimResponse>();
    expect(first.jobs).toHaveLength(1);
    expect(second.jobs).toHaveLength(1);
    expect(first.jobs[0]?.id).not.toBe(second.jobs[0]?.id);
  });

  it("keeps a completed job's idempotency key and fences repeat completions", async () => {
    const pushed = await post("/queues/retained/jobs", { payload: 1 }, { "idempotency-key": "k" });
    const { job } = await pushed.json<PushResponse>();
    const leaseToken = await claimOne("retained");

    const completion = await post(`/queues/retained/jobs/${job.id}/complete`, { leaseToken });
    expect(completion.status).toBe(200);

    const retry = await post("/queues/retained/jobs", { payload: 1 }, { "idempotency-key": "k" });
    expect(retry.status).toBe(200);
    await expect(retry.json()).resolves.toMatchObject({ duplicate: true, jobId: job.id });

    const repeat = await post(`/queues/retained/jobs/${job.id}/complete`, { leaseToken });
    expect(repeat.status).toBe(200);
    await expect(repeat.json()).resolves.toMatchObject({ alreadyCompleted: true });

    const forged = await post(`/queues/retained/jobs/${job.id}/complete`, {
      leaseToken: "forged",
    });

    expect(forged.status).toBe(409);
  });

  it("returns a lease token only to the worker that holds it", async () => {
    await post("/queues/redacted/jobs", { payload: 1 }, { "idempotency-key": "leased" });
    const done = await post("/queues/redacted/jobs", { payload: 2 });
    const doneId = (await done.json<PushResponse>()).job.id;

    const leasedToken = await claimOne("redacted");
    const doneToken = await claimOne("redacted");
    await post(`/queues/redacted/jobs/${doneId}/complete`, { leaseToken: doneToken });

    const duplicate = await post(
      "/queues/redacted/jobs",
      { payload: 1 },
      { "idempotency-key": "leased" },
    );

    const inspected = await exports.default.fetch("https://queue.test/queues/redacted");
    const text = `${await duplicate.text()}${await inspected.text()}`;

    expect(text).toContain("workerId");
    expect(text).not.toContain(leasedToken);
    expect(text).not.toContain(doneToken);
  });
});

const LogLine = Schema.fromJsonString(
  Schema.Struct({
    message: Schema.String,
    annotations: Schema.Struct({
      queue: Schema.optionalKey(Schema.String),
      path: Schema.optionalKey(Schema.String),
    }),
  }),
);

describe("queue Worker logs", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("writes JSON at a console level per severity, without payloads, keys, or tokens", async () => {
    const lines: string[] = [];

    for (const level of ["info", "warn", "error"] as const) {
      vi.spyOn(console, level).mockImplementation((line: string) => {
        const { message, annotations } = Schema.decodeSync(LogLine)(line);

        lines.push(`${level} ${message} ${annotations.path ?? annotations.queue}`, line);
      });
    }

    const payload = "secret-payload";
    const headers = { "idempotency-key": "secret-key" };
    const put = env.QUEUE_BUCKET.put.bind(env.QUEUE_BUCKET);

    vi.spyOn(env.QUEUE_BUCKET, "put").mockImplementationOnce(async (...args) => {
      await put(...args);
      throw new Error("put: internal error (10001)");
    });

    await post("/queues/logged/jobs", { payload }, headers);

    const token = await claimOne("logged");

    const secrets = `${payload} secret-key ${token}`;

    const unreadable = {
      "not-json": `"${secrets}`,
      "other-version": JSON.stringify({ version: 2, queue: "other-version", jobs: secrets }),
      "wrong-shape": JSON.stringify({ version: 1, queue: "wrong-shape", jobs: secrets }),
    };

    for (const [queue, body] of Object.entries(unreadable)) {
      await env.QUEUE_BUCKET.put(`queues/${queue}/queue.json`, body);
      await exports.default.fetch(`https://queue.test/queues/${queue}`);
    }

    expect(lines.filter((_line, index) => index % 2 === 0)).toEqual([
      "warn commit_retried logged",
      "info commit_succeeded logged",
      "info commit_succeeded logged",
      "error request_failed /queues/not-json",
      "error request_failed /queues/other-version",
      "error request_failed /queues/wrong-shape",
    ]);
    expect(lines.join("\n")).not.toMatch(/secret-/u);
    expect(lines.join("\n")).not.toContain(token);
  });
});

describe("queue Worker failures", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it.each([
    ["/queues/%zz/jobs", "{}", "invalid_path"],
    ["/queues/-q/jobs", "{}", "invalid_queue"],
    ["/queues/q/jobs", null, "invalid_json"],
    ["/queues/q/jobs", "{", "invalid_json"],
    ["/queues/q/jobs", "[]", "invalid_body"],
    ["/queues/q/jobs", "{}", "invalid_body", "payload is required"],
    [
      "/queues/q/claims",
      '{"workerId":"w","maxJobs":null}',
      "invalid_body",
      "maxJobs must be an integer from 1 to 100",
    ],
    [
      "/queues/q/jobs",
      JSON.stringify({ payload: null, idempotencyKey: "k".repeat(201) }),
      "invalid_idempotency_key",
    ],
  ])("answers 400 to %s with body %s: %s", async (path, body, code, message?: string) => {
    const error = await expectError(await send(path, body), 400, code);

    if (message) expect(error.message).toBe(message);
  });

  it("answers 404 to an unknown route", async () => {
    await expectError(await send("/queues/q/unknown", "{}"), 404, "not_found");
  });

  it.each([
    ["8192", 400, "invalid_body"],
    ["8193", 413, "body_too_large"],
  ])("answers a declared length of %s bytes with %d %s", async (length, status, code) => {
    const response = await send("/queues/q/jobs", "{}", { "content-length": length });

    await expectError(response, status, code);
  });

  it.each([
    [8_192, 400, "invalid_json"],
    [8_193, 413, "body_too_large"],
  ])("answers a streamed body of %d bytes with %d %s", async (bytes, status, code) => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array(4_096));
        controller.enqueue(new Uint8Array(bytes - 4_096));
        controller.close();
      },
    });

    await expectError(await send("/queues/q/jobs", body), status, code);
  });

  it.each([
    ["job-1/heartbeat", "lease-1", 409, "lease_expired"],
    ["job-1/complete", "forged", 409, "lease_mismatch"],
    ["job-2/heartbeat", "lease-1", 404, "job_not_found"],
    ["job-3/complete", "lease-1", 404, "job_not_found"],
  ])("answers %s with %s: %d %s", async (action, leaseToken, status, code) => {
    await env.QUEUE_BUCKET.put("queues/v1/queue.json", JSON.stringify(leased));

    await expectError(await post(`/queues/v1/jobs/${action}`, { leaseToken }), status, code);
  });

  it("answers 507 to a push that does not fit within MAX_QUEUE_BYTES", async () => {
    const response = await post("/queues/full/jobs", { payload: "x".repeat(5_000) });

    await expectError(response, 507, "queue_full");
  });

  it("answers 503 to a push when the payloads waiting with it exceed MAX_QUEUE_BYTES", async () => {
    const writing = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const put = env.QUEUE_BUCKET.put.bind(env.QUEUE_BUCKET);

    vi.spyOn(env.QUEUE_BUCKET, "put").mockImplementationOnce(async (...args) => {
      writing.resolve();
      await release.promise;

      return put(...args);
    });

    const committing = post("/queues/busy/jobs", { payload: null });
    await writing.promise;

    const waiting = [1, 2].map(() => post("/queues/busy/jobs", { payload: "x".repeat(3_000) }));
    const refused = await Promise.race(waiting);
    release.resolve();

    const settled = await Promise.all([committing, ...waiting]);

    expect(settled.map(({ status }) => status).toSorted((a, b) => a - b)).toEqual([201, 201, 503]);
    expect(refused.headers.get("retry-after")).toBe("1");
    await expectError(refused, 503, "overloaded");
  });

  it.each([
    ["jobs", { payload: null }],
    ["claims", { workerId: "worker" }],
    ["jobs/job-1/heartbeat", { leaseToken: "lease-1" }],
    ["jobs/job-1/complete", { leaseToken: "lease-1" }],
  ])("answers 503 to %s after five failed reads", async (action, body) => {
    const get = vi
      .spyOn(env.QUEUE_BUCKET, "get")
      .mockRejectedValue(new Error("get: internal error (10001)"));

    const response = await post(`/queues/unreadable/${action}`, body);

    expect(get).toHaveBeenCalledTimes(5);
    expect(response.headers.get("retry-after")).toBe("1");
    await expectError(response, 503, "storage_unavailable");
  });

  it("answers 503 after five failed writes, to be retried after the commit interval", async () => {
    const put = vi
      .spyOn(env.QUEUE_BUCKET, "put")
      .mockRejectedValue(new Error("put: too many requests (10058)"));

    const response = await worker.fetch(
      new Request("https://queue.test/queues/failing/jobs", {
        method: "POST",
        body: '{"payload":null}',
      }),
      Object.assign({}, env, { QUEUE_COMMIT_INTERVAL_MS: "2500" }),
    );

    expect(put).toHaveBeenCalledTimes(5);
    expect(response.headers.get("retry-after")).toBe("3");
    await expectError(response, 503, "storage_unavailable");
  });

  it("answers 500 without details when the stored queue is corrupt", async () => {
    await env.QUEUE_BUCKET.put("queues/corrupt/queue.json", "not json");

    const response = await exports.default.fetch("https://queue.test/queues/corrupt");

    expect(response.status).toBe(500);
    await expect(response.json()).resolves.toEqual({
      error: { code: "internal_error", message: "queue operation failed" },
    });
  });
});

function post(
  path: string,
  body: JsonValue,
  headers: Record<string, string> = {},
): Promise<Response> {
  return send(path, JSON.stringify(body), { "content-type": "application/json", ...headers });
}

function send(
  path: string,
  body: BodyInit | null,
  headers: Record<string, string> = {},
): Promise<Response> {
  return exports.default.fetch(`https://queue.test${path}`, { method: "POST", headers, body });
}

async function expectError(
  response: Response,
  status: number,
  code: string,
): Promise<ErrorResponse["error"]> {
  const { error } = await response.json<ErrorResponse>();

  expect({ status: response.status, code: error.code }).toEqual({ status, code });

  return error;
}

async function claimOne(queue: string): Promise<string> {
  const response = await post(`/queues/${queue}/claims`, { workerId: "worker", maxJobs: 1 });
  const token = (await response.json<ClaimResponse>()).jobs[0]?.lease?.token;

  if (!token) throw new Error(`claim on ${queue} returned no lease token`);

  return token;
}

interface PushResponse {
  duplicate: boolean;
  job: { id: string };
}

interface ClaimResponse {
  jobs: Array<{ id: string; lease?: { token: string } }>;
}

interface ErrorResponse {
  error: { code: string; message: string };
}
