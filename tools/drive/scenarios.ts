import { decode, encode } from "../../src/rpc.ts";
import { QUEUE, type Scenario } from "./drive.ts";

const UNPACED = { QUEUE_COMMIT_INTERVAL_MS: "0" };

export const scenarios = {
  lifecycle: {
    about: "push, duplicate push, claim, heartbeat, broker restart, and complete, as deployed",
    async run(drive) {
      const pushed = await drive.push({ n: 1 }, "key-1");

      drive.expect("the first push creates a job", [pushed.status, pushed.duplicate], [201, false]);

      const repeated = await drive.push({ n: 1 }, "key-1");

      drive.expect(
        "a push with the same key returns the same job",
        [repeated.status, repeated.duplicate, repeated.job?.id],
        [200, true, pushed.job?.id],
      );

      const claimed = drive.only("claimed jobs", (await drive.claim("worker-a", 10)).jobs);

      drive.expect(
        "the claim returns the pushed job",
        [claimed.id, claimed.payload, claimed.attempts],
        [pushed.job?.id, { n: 1 }, 1],
      );

      drive.expect("the holder can heartbeat", (await drive.heartbeat(claimed)).status, 200);

      await drive.restartBroker();

      const completed = await drive.complete(claimed);

      drive.expect(
        "the holder can complete after the broker restarts",
        [completed.status, completed.alreadyCompleted],
        [200, false],
      );

      const { jobs, completed: retained } = await drive.inspect();

      drive.expect(
        "the job has moved to completed",
        [jobs, retained?.map(({ jobId }) => jobId)],
        [[], [claimed.id]],
      );
    },
  },

  "full-queue": {
    about: "push until 507, then claim and complete everything that was accepted",
    vars: { ...UNPACED, MAX_QUEUE_BYTES: "2048" },
    async run(drive) {
      const accepted: string[] = [];
      let pushed = await drive.push({ n: 0 });

      while (pushed.status === 201 && pushed.job && accepted.length < 100) {
        accepted.push(pushed.job.id);
        pushed = await drive.push({ n: accepted.length });
      }

      drive.expect(
        "a push that does not fit",
        [pushed.status, pushed.error?.code],
        [507, "queue_full"],
      );
      await drive.saveStored("full");

      const drained: string[] = [];

      while (drained.length < accepted.length) {
        const claim = await drive.claim("worker-a", 10);

        drive.expect("a claim on a full queue is answered", claim.status, 200);

        drive.expect("a claim returns a job while none is leased", claim.jobs.length > 0, true);

        for (const job of claim.jobs) {
          drive.expect("a claimed job completes", (await drive.complete(job)).status, 200);
          drained.push(job.id);
        }
      }

      drive.expect("every accepted job is drained once, in order", drained, accepted);
      drive.expect("the queue ends empty", (await drive.inspect()).jobs, []);
    },
  },

  "lease-expiry": {
    about: "an expired lease is claimed again, and the old token is refused",
    vars: { ...UNPACED, QUEUE_LEASE_SECONDS: "2" },
    async run(drive) {
      await drive.push({ n: 1 });

      const old = drive.only("worker-a claims", (await drive.claim("worker-a")).jobs);

      drive.expect("a live lease is not claimable", (await drive.claim("worker-b")).jobs, []);

      const current = await drive.eventually(
        "worker-b claims the job after its lease expired",
        async () => (await drive.claim("worker-b")).jobs[0],
      );

      drive.expect("the second claim", [current.id, current.attempts], [old.id, 2]);

      for (const late of [await drive.heartbeat(old), await drive.complete(old)]) {
        drive.expect(
          "the old token is refused",
          [late.status, late.error?.code],
          [409, "lease_mismatch"],
        );
      }

      drive.expect("the new token completes", (await drive.complete(current)).status, 200);
    },
  },

  overload: {
    about: "503 with Retry-After while MAX_PENDING_MUTATIONS wait, and a retry that succeeds",
    vars: { QUEUE_COMMIT_INTERVAL_MS: "3000", MAX_PENDING_MUTATIONS: "1" },
    async run(drive) {
      drive.expect("a push to an idle queue", (await drive.push({ n: 1 })).status, 201);

      const replies = await Promise.all([drive.push({ n: 2 }), drive.push({ n: 3 })]);
      const refused = drive.only(
        "pushes refused while one waits",
        replies.filter(({ status }) => status !== 201),
      );

      drive.expect(
        "the refusal",
        [refused.status, refused.error?.code, refused.retryAfter],
        [503, "overloaded", "3"],
      );

      drive.expect(
        "a push once the waiting one is stored",
        (await drive.push({ n: 4 })).status,
        201,
      );
      drive.expect("only accepted pushes are stored", (await drive.inspect()).jobs.length, 3);
    },
  },

  "lost-race": {
    about: "a second broker writes the R2 object between this broker's read and its write",
    vars: UNPACED,
    async run(drive) {
      const second = drive.env.QUEUE_BROKER.getByName("second");
      const payloads = Array.from({ length: 10 }, (_, n) => n);

      const pushToSecond = async (payload: number) =>
        decode(await second.push(QUEUE, encode(payload), undefined)).ok;

      for (const n of payloads) {
        const [viaHttp, viaSecond] = await Promise.all([drive.push(n), pushToSecond(n + 100)]);

        drive.expect("both brokers accept a push", [viaHttp.status, viaSecond], [201, true]);
      }

      const { jobs } = await drive.inspect();

      drive.expect(
        "every accepted job is stored exactly once",
        jobs.map(({ payload }) => Number(payload)).toSorted((a, b) => a - b),
        [...payloads, ...payloads.map((n) => n + 100)],
      );

      await drive.eventually("a write lost the race", async () =>
        drive.r2Operations().find(({ result }) => result === "conflict"),
      );
    },
  },

  "storage-errors": {
    about: "R2 reports an error for a write that landed, then fails five writes in a row",
    vars: UNPACED,
    async run(drive) {
      await drive.failR2("put", { error: "internal error (10001)", times: 1, landed: true });

      drive.expect("a push whose write landed", (await drive.push({ n: 1 })).status, 201);

      const once = await drive.inspect();

      drive.expect("it is applied once", [once.revision, once.jobs.length], [1, 1]);

      await drive.failR2("put", { error: "too many requests (10058)", times: 5, landed: false });

      const refused = await drive.push({ n: 2 }, "key-2");

      drive.expect(
        "a push after five failed writes",
        [refused.status, refused.error?.code, refused.retryAfter],
        [503, "storage_unavailable", "1"],
      );

      const retried = await drive.push({ n: 2 }, "key-2");

      drive.expect(
        "the same push once R2 is back",
        [retried.status, retried.duplicate],
        [201, false],
      );
      drive.expect("both jobs are stored", (await drive.inspect()).jobs.length, 2);
    },
  },
} satisfies Readonly<Record<string, Scenario>>;
