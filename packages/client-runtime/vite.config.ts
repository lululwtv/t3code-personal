import "vite-plus/test/config";
import { defineConfig } from "vite-plus";
import { focusedTestWorkers } from "../../scripts/lib/cli-test-files.ts";

export default defineConfig({
  test: {
    ...(await focusedTestWorkers),
    environment: "node",
    include: ["src/**/*.test.ts"],
    setupFiles: [
      "../shared/src/testing/longTempDir.ts",
      "../shared/src/testing/providerEnv.ts",
      "../shared/src/testing/gitEnv.ts",
    ],
  },
});
