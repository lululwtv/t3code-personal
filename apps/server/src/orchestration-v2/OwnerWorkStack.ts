import type { CommandId, RunId } from "@t3tools/contracts";
import * as Context from "effect/Context";

/** A composer Stack may bypass owner admission only while the same run still owns the turn. */
export class OwnerWorkStack extends Context.Reference<{
  readonly commandId: CommandId;
  readonly runId: RunId | null;
} | null>("t3/orchestration-v2/OwnerWorkStack", { defaultValue: () => null }) {}
