import cloudflare from "@cloudflare/oxlint-config";
import { defineConfig } from "oxlint";

const PURE_MODULES = ["config", "domain", "model", "router", "rpc"];

const UNTYPED_LOG_MESSAGE =
  "Use `log` from src/log.ts, whose typed fields keep payloads, lease tokens, and idempotency keys out of the logs.";

const EFFECT_LOG_FUNCTIONS = [
  "log",
  "logDebug",
  "logError",
  "logFatal",
  "logInfo",
  "logTrace",
  "logWarning",
  "logWithLevel",
];

const PURE_MODULE_MESSAGE =
  "Pure modules may only import packages and other pure modules, not the Workers runtime or the broker. Pass values in instead.";

export default defineConfig({
  extends: [cloudflare],
  env: { ...cloudflare.env },
  ignorePatterns: [
    ...(cloudflare.ignorePatterns ?? []),
    ".agent/**",
    ".agents/**",
    ".claude/**",
    ".codex/**",
    ".continue/**",
    ".cursor/**",
    ".gemini/**",
    ".opencode/**",
    ".pi/**",
    ".roo/**",
    ".windsurf/**",
  ],
  jsPlugins: [
    {
      name: "turbo",
      specifier: "./tools/oxlint/turbo/index.ts",
    },
  ],
  rules: {
    curly: "off",
    "import/consistent-type-specifier-style": "off",
    "oxc/no-accumulating-spread": "error",
    "no-restricted-properties": [
      "error",
      ...EFFECT_LOG_FUNCTIONS.map((property) => ({
        object: "Effect",
        property,
        message: UNTYPED_LOG_MESSAGE,
      })),
    ],
    "react-hooks/rules-of-hooks": "off",
    "typescript/array-type": "off",
    "unicorn/numeric-separators-style": "off",
    "turbo/no-ambient-effects": "error",
    "turbo/no-comments": [
      "error",
      {
        maxCommentsByFile: {},
      },
    ],
    "turbo/no-json-parse": "error",
    "turbo/no-raw-env-vars": [
      "error",
      {
        bindings: ["QUEUE_BUCKET", "QUEUE_BROKER"],
      },
    ],
    "turbo/require-safety-comment": "error",
  },
  overrides: [
    {
      files: ["src/domain.ts"],
      rules: {
        "turbo/no-ambient-effects": "off",
      },
    },
    {
      files: ["src/rpc.ts"],
      rules: {
        "turbo/no-json-parse": "off",
      },
    },
    {
      files: ["src/config.ts"],
      rules: {
        "turbo/no-raw-env-vars": "off",
      },
    },
    {
      files: ["src/router.ts", "src/rpc.ts"],
      rules: {
        "typescript/no-unsafe-type-assertion": "off",
      },
    },
    {
      files: ["src/log.ts"],
      rules: {
        "no-restricted-properties": "off",
      },
    },
    {
      files: ["tools/drive/index.ts", "tools/drive/worker.ts", "tools/oxlint/turbo/test.ts"],
      rules: {
        "no-console": "off",
      },
    },
    {
      files: PURE_MODULES.map((name) => `src/${name}.ts`),
      rules: {
        "no-restricted-imports": [
          "error",
          {
            patterns: [
              {
                group: [
                  "cloudflare:*",
                  ".",
                  "./**",
                  "../**",
                  ...PURE_MODULES.flatMap((name) => [`!./${name}`, `!./${name}.ts`]),
                ],
                message: PURE_MODULE_MESSAGE,
              },
            ],
          },
        ],
      },
    },
  ],
});
