import {
  AuthOrchestrationOperateScope,
  AuthSettingsWriteScope,
  type ProjectId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { globalCoordinatorSelection } from "@t3tools/shared/model";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { serverEnvironment } from "./server";
import { readEnvironmentScope } from "./session";
import { useAtomCommand } from "./use-atom-command";

export function readCoordinatorBindings(ref: ScopedThreadRef, projectId: ProjectId) {
  const settings = appAtomRegistry.get(serverEnvironment.settingsValueAtom(ref.environmentId));
  if (
    settings?.globalMainThreadId === undefined ||
    !readEnvironmentScope(ref.environmentId, AuthSettingsWriteScope) ||
    !readEnvironmentScope(ref.environmentId, AuthOrchestrationOperateScope)
  )
    return undefined;
  return {
    orchestrator: Boolean(globalCoordinatorSelection(settings, ref.threadId)),
    pinned: settings.telegramMainPinned,
    global: settings.globalMainThreadId === ref.threadId,
    project: settings.projectMainThreadIds[projectId] === ref.threadId,
  };
}

export function useSaveCoordinator() {
  const save = useAtomCommand(serverEnvironment.updateSettings);
  return (
    ref: ScopedThreadRef,
    projectId: ProjectId,
    action: "global-main" | "project-main" | "orchestrator",
    bindings: NonNullable<ReturnType<typeof readCoordinatorBindings>>,
  ) =>
    save({
      environmentId: ref.environmentId,
      input: {
        patch:
          action === "orchestrator"
            ? { orchestratorOverrides: { [ref.threadId]: !bindings.orchestrator } }
            : action === "global-main"
              ? { globalMainThreadId: bindings.global ? null : ref.threadId }
              : { projectMainThreadIds: { [projectId]: bindings.project ? null : ref.threadId } },
      },
    });
}
