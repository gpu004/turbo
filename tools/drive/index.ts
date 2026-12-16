import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { constants, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Effect, Option, Schema } from "effect";
import { createTestHarness, unstable_readConfig, type TestHarness } from "wrangler";
import { currentInstant } from "../../src/domain.ts";
import { startDrive, type Scenario } from "./drive.ts";
import { R2TraceLine } from "./r2-trace.ts";
import { scenarios } from "./scenarios.ts";

const ProjectConfig = Schema.StructWithRest(
  Schema.Struct({ vars: Schema.Record(Schema.String, Schema.String) }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const EVIDENCE_FILES = `Files in an evidence directory:
  http.jsonl          every request and its answer
  queue.before.json   the stored R2 object at the start, null if there was none
  queue.after.json    the stored R2 object at the end
  worker.jsonl        what the Worker and the broker logged
  r2.jsonl            every R2 read and write the broker made, with etags, in order of completion`;

function usage(): string {
  const width = Math.max(...Object.keys(scenarios).map((name) => name.length));
  const lines = Object.entries(scenarios).map(
    ([name, { about }]) => `  ${name.padEnd(width)}  ${about}`,
  );

  return [
    "npm run drive -- <scenario>   run one scenario against a real local Worker",
    "npm run drive -- all          run every scenario, as CI does",
    "",
    ...lines,
    "",
    "To reproduce something else, add a scenario to tools/drive/scenarios.ts.",
  ].join("\n");
}

function startServer(scenario: Scenario, state: string): TestHarness {
  const raw: unknown = unstable_readConfig({ config: "wrangler.jsonc" });
  const config = Schema.decodeUnknownSync(ProjectConfig)(raw);

  return createTestHarness({
    root: state,
    workers: [
      {
        config: {
          ...config,
          main: resolve("tools/drive/worker.ts"),
          triggers: {},
          vars: { ...config.vars, ...scenario.vars },
        },
      },
    ],
  });
}

function saveLogs(server: TestHarness, evidence: string): void {
  const r2: string[] = [];
  const worker: string[] = [];

  for (const { timestamp, level, message } of server.getLogs()) {
    const trace = Schema.decodeOption(R2TraceLine)(message);

    if (Option.isSome(trace)) r2.push(JSON.stringify(trace.value.r2));
    else if (message.startsWith("{")) worker.push(message);
    else worker.push(JSON.stringify({ timestamp, level, message }));
  }

  writeFileSync(join(evidence, "r2.jsonl"), r2.map((line) => `${line}\n`).join(""));
  writeFileSync(join(evidence, "worker.jsonl"), worker.map((line) => `${line}\n`).join(""));
}

async function runScenario(name: string, scenario: Scenario, state: string): Promise<boolean> {
  const startedAt = Effect.runSync(currentInstant).replaceAll(":", "-");
  const evidence = join(".drive", `${startedAt}-${name}`);
  const server = startServer(scenario, state);
  const save = () => saveLogs(server, evidence);

  mkdirSync(evidence, { recursive: true });
  console.log(`RUN  ${name}, evidence in ${evidence}`);
  process.on("exit", save);

  try {
    const drive = await startDrive(server, evidence);

    await drive.saveStored("before");

    try {
      await scenario.run(drive);
    } finally {
      await drive.saveStored("after").catch((error: unknown) => {
        console.log("queue.after.json could not be read:", error);
      });
    }

    console.log(`PASS ${name}`);

    return true;
  } catch (error) {
    const expected = error instanceof Error && error.name === "ExpectationFailed";

    console.log(`FAIL ${name}:`, expected ? error.message : error);

    for (const { message } of server.getLogs()) {
      if (message.includes('"level":"ERROR"')) console.log(`  logged: ${message}`);
    }

    return false;
  } finally {
    await server.close();
    process.off("exit", save);
    save();
  }
}

const [requested, ...rest] = process.argv.slice(2);

const selected = Object.entries(scenarios).filter(
  ([name]) => requested === "all" || requested === name,
);

if (selected.length === 0 || rest.length > 0) {
  console.log(usage());
  process.exit(requested === undefined ? 0 : 1);
}

const state = mkdtempSync(join(tmpdir(), "turbo-drive-"));

process.env.TMPDIR = state;

process.env.WRANGLER_WRITE_LOGS = "false";

process.on("exit", () => rmSync(state, { recursive: true, force: true }));

for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
  process.on(signal, () => process.exit(128 + constants.signals[signal]));
}

let failed = 0;

for (const [name, scenario] of selected) {
  if (!(await runScenario(name, scenario, state))) failed += 1;
}

console.log(`\n${EVIDENCE_FILES}`);

process.exit(failed === 0 ? 0 : 1);
