import cloudflare from "@cloudflare/oxlint-config";
import { defineConfig } from "oxlint";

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
      files: ["src/domain.ts", "src/model.ts", "src/config.ts", "src/rpc.ts", "src/router.ts"],
      rules: {
        "no-restricted-imports": [
          "error",
          {
            paths: [
              {
                name: "cloudflare:workers",
                message:
                  "Pure modules must not depend on the Workers runtime or the broker. Pass values in instead.",
              },
              {
                name: "./broker",
                message:
                  "Pure modules must not depend on the Workers runtime or the broker. Pass values in instead.",
              },
              {
                name: "./index",
                message:
                  "Pure modules must not depend on the Workers runtime or the broker. Pass values in instead.",
              },
            ],
          },
        ],
      },
    },
  ],
});
