import "vite-plus/test/config";
import { defineConfig } from "vite-plus";
import { focusedTestWorkers } from "../../scripts/lib/cli-test-files.ts";

// Astro reads astro.config.mjs. This file configures Vite+ tasks and tests.
export default defineConfig({
  test: await focusedTestWorkers,
  run: {
    tasks: {
      build: {
        command:
          "node scripts/stage-install-scripts.mjs && astro build && node scripts/copy-docs.mjs",
        dependsOn: ["@t3tools/docs#build"],
      },
      // `astro check` regenerates .astro/*.d.ts and then reads them, which
      // keeps a task out of the cache. Its real inputs are tracked as usual.
      typecheck: {
        command: "node ../../scripts/typecheck.ts -- astro check",
        cache: { input: [{ auto: true }, "!.astro/**"] },
      },
    },
  },
});
