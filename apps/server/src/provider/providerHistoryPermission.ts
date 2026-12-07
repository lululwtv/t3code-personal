import { TextGenerationError } from "@t3tools/contracts";
import {
  ProviderExternalHistoryDeniedError,
  type ProviderAdapterV2SessionRuntime,
} from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";
import * as Effect from "effect/Effect";

/** Check each content-bearing call, including calls on a session opened before revocation. */
export function withExternalHistoryPermission(
  instance: ProviderInstance,
  allowed: Effect.Effect<boolean>,
): ProviderInstance {
  const check = allowed.pipe(
    Effect.flatMap((permitted) =>
      permitted
        ? Effect.void
        : Effect.fail(new ProviderExternalHistoryDeniedError({ instanceId: instance.instanceId })),
    ),
  );
  const guard =
    <I, A, E, R>(operation: (input: I) => Effect.Effect<A, E, R>) =>
    (input: I) =>
      check.pipe(Effect.flatMap(() => operation(input)));

  const protectRuntime = (
    runtime: ProviderAdapterV2SessionRuntime,
  ): ProviderAdapterV2SessionRuntime => ({
    ...runtime,
    get providerSession() {
      return runtime.providerSession;
    },
    ensureThread: guard(runtime.ensureThread),
    resumeThread: guard(runtime.resumeThread),
    startTurn: guard(runtime.startTurn),
    steerTurn: guard(runtime.steerTurn),
    forkThread: guard(runtime.forkThread),
    rollbackThread: guard(runtime.rollbackThread),
    respondToRuntimeRequest: guard(runtime.respondToRuntimeRequest),
    ...(runtime.injectHistory && { injectHistory: guard(runtime.injectHistory) }),
    ...(runtime.resumeTurn && { resumeTurn: guard(runtime.resumeTurn) }),
    ...(runtime.compactThread && { compactThread: guard(runtime.compactThread) }),
    ...(runtime.applyThreadTitle && { applyThreadTitle: guard(runtime.applyThreadTitle) }),
    ...(runtime.applyModelSelection && { applyModelSelection: guard(runtime.applyModelSelection) }),
    ...(runtime.uploadFeedback && { uploadFeedback: guard(runtime.uploadFeedback) }),
    ...(runtime.mcpApps && {
      mcpApps: { ...runtime.mcpApps, callTool: guard(runtime.mcpApps.callTool) },
    }),
  });
  const generate =
    <I, A>(
      name: keyof ProviderTextGeneration,
      operation: (input: I) => Effect.Effect<A, TextGenerationError>,
    ) =>
    (input: I) =>
      check.pipe(
        Effect.mapError(
          (error) => new TextGenerationError({ operation: name, detail: error.message }),
        ),
        Effect.flatMap(() => operation(input)),
      );
  const adapter = instance.orchestrationAdapter;
  const generation = instance.textGeneration;
  return {
    ...instance,
    orchestrationAdapter: {
      ...adapter,
      openSession: (input) => guard(adapter.openSession)(input).pipe(Effect.map(protectRuntime)),
    },
    textGeneration: {
      generateCommitMessage: generate("generateCommitMessage", generation.generateCommitMessage),
      generatePrContent: generate("generatePrContent", generation.generatePrContent),
      generateBranchName: generate("generateBranchName", generation.generateBranchName),
      generateThreadTitle: generate("generateThreadTitle", generation.generateThreadTitle),
      generateReviewGuide: generate("generateReviewGuide", generation.generateReviewGuide),
      generateTranscriptionPostProcessing: generate(
        "generateTranscriptionPostProcessing",
        generation.generateTranscriptionPostProcessing,
      ),
    },
  };
}
