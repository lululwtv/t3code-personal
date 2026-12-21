import "vite-plus/test/config";
import { defineConfig } from "vite-plus";
import { focusedTestWorkers } from "../../scripts/lib/cli-test-files.ts";

export default defineConfig({
  run: {
    tasks: {
      // A local tsbuildinfo is leftover build state, not a typecheck input.
      typecheck: {
        command: "node ../../scripts/typecheck.ts -- effect-tsgo tsrs --noEmit",
        cache: { input: [{ auto: true }, "!*.tsbuildinfo"] },
      },
      test: {
        command: "vp test run",
        cache: {
          // Vitest reads and rewrites these caches while running otherwise unchanged tests.
          input: [{ auto: true }, "!**/node_modules/.vite/**", "!**/node_modules/.vitest-cache/**"],
          output: [],
        },
      },
    },
  },
  test: {
    ...(await focusedTestWorkers),
    environment: "node",
    include: ["src/**/*.test.ts", "scripts/**/*.test.ts"],
  },
});
