import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: { silent: "passed-only" },
  plugins: [
    cloudflareTest({
      wrangler: { configPath: "./wrangler.jsonc" },
      miniflare: {
        bindings: {
          QUEUE_BATCH_WINDOW_MS: "100",
          QUEUE_COMMIT_INTERVAL_MS: "0",
          MAX_QUEUE_BYTES: "4096",
          MAX_REQUEST_BYTES: "8192",
        },
      },
    }),
  ],
});
