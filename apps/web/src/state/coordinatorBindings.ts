import {
  AuthOrchestrationOperateScope,
  AuthSettingsWriteScope,
  type ProjectId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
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
    action: "global-main" | "project-main",
    bindings: NonNullable<ReturnType<typeof readCoordinatorBindings>>,
  ) =>
    save({
      environmentId: ref.environmentId,
      input: {
        patch:
          action === "global-main"
            ? { globalMainThreadId: bindings.global ? null : ref.threadId }
            : { projectMainThreadIds: { [projectId]: bindings.project ? null : ref.threadId } },
      },
    });
}
