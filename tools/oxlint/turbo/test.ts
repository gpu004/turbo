import { spawnSync } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { Schema } from "effect";

import config from "../../../oxlint.config.ts";
import turboPlugin, { RULE_OWNERS } from "./index.ts";

const CONFIG_PATH = "oxlint.config.ts";
const FIXTURES = "tools/oxlint/turbo/fixtures";

const MARKER = /\/\/ expect: (turbo\/[a-z-]+)/;

const OxlintOutput = Schema.fromJsonString(
  Schema.Struct({
    diagnostics: Schema.Array(
      Schema.Struct({
        code: Schema.optionalKey(Schema.String),
        filename: Schema.String,
        message: Schema.String,
        labels: Schema.Array(Schema.Struct({ span: Schema.Struct({ line: Schema.Number }) })),
      }),
    ),
  }),
);

type Diagnostic = (typeof OxlintOutput.Type)["diagnostics"][number];

const failures: string[] = [];

function runOxlint(args: readonly string[], cwd = process.cwd()): readonly Diagnostic[] {
  const run = spawnSync(resolve("node_modules/.bin/oxlint"), ["-f", "json", ...args], {
    cwd,
    encoding: "utf8",
  });

  if (run.error) throw run.error;
  if (!run.stdout.startsWith("{")) throw new Error(`oxlint failed: ${run.stdout}${run.stderr}`);

  return Schema.decodeSync(OxlintOutput)(run.stdout).diagnostics;
}

function inTempDir(use: (dir: string) => void): void {
  const dir = mkdtempSync(join(tmpdir(), "turbo-lint-"));

  try {
    use(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

type ProbeLine = readonly [source: string, code?: string];

function verifyProbe(
  label: string,
  dir: string,
  files: ReadonlyMap<string, readonly ProbeLine[]>,
  lint: () => readonly Diagnostic[],
): void {
  const wanted = new Set<string>();

  for (const [file, lines] of files) {
    mkdirSync(dirname(join(dir, file)), { recursive: true });
    writeFileSync(join(dir, file), `${lines.map(([source]) => source).join("\n")}\n`);

    for (const [index, [source, code]] of lines.entries()) {
      if (code) wanted.add(`${file}:${index + 1} ${code} for ${source}`);
    }
  }

  const reported = new Set(
    lint().map(({ code, filename, labels, message }) => {
      const line = labels[0]?.span.line ?? 0;
      const source = files.get(filename)?.[line - 1]?.[0] ?? message;

      return `${filename}:${line} ${code ?? "directive"} for ${source}`;
    }),
  );

  for (const entry of wanted) {
    if (!reported.has(entry)) failures.push(`${label} not flagged: ${entry}`);
  }

  for (const entry of reported) {
    if (!wanted.has(entry)) failures.push(`${label} flagged unexpectedly: ${entry}`);
  }
}

function expectedDiagnostics(): Set<string> {
  const expected = new Set<string>();

  for (const name of readdirSync(FIXTURES)) {
    const file = join(FIXTURES, name);

    for (const [index, line] of readFileSync(file, "utf8").split("\n").entries()) {
      const rule = MARKER.exec(line)?.[1];

      if (rule) expected.add(`${file}:${index + 1} ${rule}`);
    }
  }

  return expected;
}

function actualDiagnostics(): Set<string> {
  const actual = new Set<string>();

  for (const diagnostic of runOxlint(["-c", CONFIG_PATH, FIXTURES])) {
    const rule = /^turbo\((.+)\)$/.exec(diagnostic.code ?? "")?.[1];
    const line = diagnostic.labels[0]?.span.line;

    if (rule && line !== undefined) actual.add(`${diagnostic.filename}:${line} turbo/${rule}`);
  }

  return actual;
}

function verifyNoCommentsRatchet(): void {
  const fixture = join(FIXTURES, "no-comments.ts");

  inTempDir((dir) => {
    const runWithBudget = (budget: number): Diagnostic[] => {
      const configPath = join(dir, `ratchet-${budget}.json`);

      writeFileSync(
        configPath,
        JSON.stringify({
          jsPlugins: [{ name: "turbo", specifier: resolve("tools/oxlint/turbo/index.ts") }],
          rules: {
            "turbo/no-comments": ["error", { maxCommentsByFile: { [fixture]: budget } }],
          },
        }),
      );

      return runOxlint(["-c", configPath, fixture]).filter((d) => d.code === "turbo(no-comments)");
    };

    const overLines = runWithBudget(4).map((d) => d.labels[0]?.span.line);

    if (overLines.join(",") !== "6,9") {
      failures.push(`ratchet budget=4 expected lines 6,9 but got ${overLines.join(",") || "none"}`);
    }

    const atBudget = runWithBudget(6);

    if (atBudget.length !== 0) {
      failures.push(`ratchet budget=6 expected 0 diagnostics but got ${atBudget.length}`);
    }

    const underBudget = runWithBudget(7);

    if (underBudget.length !== 1 || !underBudget[0]?.message.includes("Lower maxCommentsByFile")) {
      failures.push(
        `ratchet budget=7 expected 1 tightenRatchet diagnostic but got ${underBudget.length}`,
      );
    }
  });
}

function verifyNoSuppressions(): void {
  for (const file of ["oxlint-suppressions.json", ".eslintignore"]) {
    if (!existsSync(file)) continue;

    failures.push(`${file} hides violations. Delete it and fix the code.`);

    return;
  }

  for (const pattern of config.ignorePatterns) {
    if (!pattern.startsWith(".") && pattern !== "**/node_modules/**") {
      failures.push(`${CONFIG_PATH} may only ignore dot directories and packages, not ${pattern}`);
    }
  }

  inTempDir((dir) => {
    const noRules = join(dir, "no-rules.json");
    const findDirectives = (args: readonly string[], cwd?: string) =>
      runOxlint(["-c", noRules, "--report-unused-disable-directives-severity=error", ...args], cwd);

    writeFileSync(noRules, JSON.stringify({ plugins: [], categories: { correctness: "off" } }));

    const bannedLines = ["oxlint", "eslint"].flatMap((tool): ProbeLine[] => [
      [`// ${tool}-disable-next-line`, "directive"],
      [`/* ${tool}-disable-next-line turbo/no-comments */`, "directive"],
      [`void 0; // ${tool}-disable-line turbo/no-ambient-effects, turbo/no-comments`, "directive"],
      [`void 0; /* ${tool}-disable-line typescript/no-floating-promises -- why */`, "directive"],
      [`/* ${tool}-disable */`, "directive"],
      [`/* ${tool}-enable */`],
      [`void "// ${tool}-disable-line";`],
    ]);

    verifyProbe("disable directive", dir, new Map([["probe.ts", bannedLines]]), () =>
      findDirectives(["probe.ts"], dir),
    );

    const ignored = [...config.ignorePatterns, `${FIXTURES}/**`];

    for (const { code, filename, labels, message } of findDirectives([
      ".",
      ...ignored.flatMap((pattern) => ["--ignore-pattern", pattern]),
    ])) {
      const problem = message.includes("disable directive")
        ? `turns off lint inline. Fix the code, or change ${CONFIG_PATH}.`
        : `${code ?? "error"}: ${message}`;

      failures.push(`${filename}:${labels[0]?.span.line} ${problem}`);
    }
  });
}

function cast(name: string): string {
  return `export const ${name} = (x: unknown) => x as string;`;
}

function castProbes(module: string): ProbeLine[] {
  return module === "router" || module === "rpc"
    ? [[cast("documented")], [cast("undocumented"), "turbo(require-safety-comment)"]]
    : [[cast("documented"), "typescript(no-unsafe-type-assertion)"]];
}

function verifyConfigIsLive(): void {
  const pureModules = ["config", "domain", "model", "router", "rpc"];
  const impureModules = readdirSync("src")
    .map((name) => name.replace(/\.ts$/u, ""))
    .filter((name) => !pureModules.includes(name));
  const restricted = "eslint(no-restricted-imports)";

  const files = new Map(
    pureModules.map((module): [string, ProbeLine[]] => [
      `src/${module}.ts`,
      [
        ['export * from "cloudflare:workers";', restricted],
        ['export * from ".";', restricted],
        ...impureModules.map((name): ProbeLine => [`export * from "./${name}";`, restricted]),
        ['export type * from "../src/broker.ts";', restricted],
        ["// SAFETY: probe"],
        ...castProbes(module),
      ],
    ]),
  );

  const untypedLog = 'import { Effect } from "effect"; export const write = Effect.logInfo;';

  files.set("src/broker.ts", [[untypedLog, "eslint(no-restricted-properties)"]]);
  files.set("src/log.ts", [[untypedLog]]);

  inTempDir((dir) => {
    for (const path of [CONFIG_PATH, "tools"]) cpSync(path, join(dir, path), { recursive: true });

    symlinkSync(resolve("node_modules"), join(dir, "node_modules"));
    writeFileSync(
      join(dir, "tsconfig.json"),
      JSON.stringify({ compilerOptions: { strict: true, types: [] }, include: ["src"] }),
    );

    verifyProbe("config probe", dir, files, () => runOxlint(["-c", CONFIG_PATH, "src"], dir));
  });
}

const expected = expectedDiagnostics();
const actual = actualDiagnostics();

for (const entry of expected) {
  if (!actual.has(entry)) failures.push(`not flagged: ${entry}`);
}

for (const entry of actual) {
  if (!expected.has(entry)) failures.push(`flagged without an expect marker: ${entry}`);
}

verifyNoCommentsRatchet();
verifyNoSuppressions();
verifyConfigIsLive();

const configuredRules = new Map(Object.entries(config.rules));
const ruleOwners = new Map<string, readonly string[]>(Object.entries(RULE_OWNERS));

for (const rule of Object.keys(turboPlugin.rules)) {
  if (!configuredRules.has(`turbo/${rule}`)) {
    failures.push(`turbo/${rule} is not enabled in ${CONFIG_PATH}`);
  }
}

for (const [file, budget] of Object.entries(
  config.rules["turbo/no-comments"][1].maxCommentsByFile,
)) {
  if (!existsSync(file)) {
    failures.push(`${CONFIG_PATH} no-comments ratchet names missing file ${file}`);
  }

  if (typeof budget !== "number" || budget <= 0) {
    failures.push(
      `${CONFIG_PATH} no-comments ratchet for ${file} must be a positive integer (remove entry when 0)`,
    );
  }
}

for (const override of config.overrides) {
  for (const file of override.files) {
    if (!existsSync(file)) failures.push(`${CONFIG_PATH} override names missing file ${file}`);
  }

  for (const name of Object.keys(override.rules)) {
    const rule = /^turbo\/(.+)$/.exec(name)?.[1];

    if (!rule) continue;

    const owners = ruleOwners.get(rule) ?? [];

    for (const file of override.files) {
      if (!owners.includes(file)) {
        failures.push(
          `${CONFIG_PATH} overrides ${name} for ${file}, which RULE_OWNERS does not list. Its owners: ${owners.join(", ") || "none"}.`,
        );
      }
    }
  }
}

if (failures.length > 0) {
  for (const failure of failures) console.error(`✗ ${failure}`);
  process.exit(1);
}

console.log(
  `turbo lint rules: ${expected.size} expected diagnostics, ratchet and config probes verified, no suppressions, config matches RULE_OWNERS`,
);
