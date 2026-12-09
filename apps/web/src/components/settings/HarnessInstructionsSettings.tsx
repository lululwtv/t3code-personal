import {
  AuthOrchestrationOperateScope,
  AuthSettingsWriteScope,
  MAX_HARNESS_PROMPT_BYTES,
  type EnvironmentId,
} from "@t3tools/contracts";
import { T, useGT, useMessages } from "gt-react";
import { useState } from "react";

import { usePrimaryEnvironmentId } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { Textarea } from "../ui/textarea";
import { SettingsSection } from "./settingsLayout";

export function HarnessInstructionsSettings() {
  const environmentId = usePrimaryEnvironmentId();
  return environmentId === null ? null : (
    <HarnessInstructionsEditor key={environmentId} environmentId={environmentId} />
  );
}

function HarnessInstructionsEditor({ environmentId }: { environmentId: EnvironmentId }) {
  const gt = useGT();
  const m = useMessages();
  const update = useAtomCommand(serverEnvironment.updateHarnessPrompt);
  const canWrite = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const [draft, setDraft] = useState<string | null>(null);
  const editable = canWrite && canOperate;
  const { data, error, isPending, refresh } = useEnvironmentQuery(
    editable ? serverEnvironment.harnessPrompt({ environmentId, input: { action: "read" } }) : null,
    m,
  );
  const [pending, setPending] = useState(false);
  const saved = data?.customText ?? data?.defaultText ?? "";
  const text = draft ?? saved;
  const preview = text.trim() ? text : "";
  const tooLarge = new TextEncoder().encode(text).length > MAX_HARNESS_PROMPT_BYTES;

  if (!editable) return null;

  async function apply(input: { action: "reset" } | { action: "save"; text: string }) {
    setPending(true);
    const result = await update({ environmentId, input }).finally(() => setPending(false));
    if (result._tag === "Success") {
      setDraft(null);
      refresh();
    }
  }

  return (
    <SettingsSection id="harness-instructions" title={gt`Harness instructions`}>
      <div className="space-y-3 p-4">
        <p className="text-sm text-muted-foreground">
          <T>
            Edit the owner prompt for local Codex and Claude chats on the primary environment. Saved
            changes apply when the next turn starts. Built-in instructions and permissions still
            apply.
          </T>
        </p>
        {error ? (
          <p role="alert" className="text-sm text-destructive">
            {error}
          </p>
        ) : null}
        {isPending ? (
          <p role="status" className="text-sm">
            <T>Loading harness instructions…</T>
          </p>
        ) : null}
        <Textarea
          aria-label={gt`Custom harness instructions`}
          maxLength={MAX_HARNESS_PROMPT_BYTES}
          onChange={(event) => setDraft(event.currentTarget.value)}
          readOnly={pending || (!data && !error)}
          rows={5}
          value={text}
        />
        <div className="space-y-1">
          <p className="text-sm font-medium">
            <T>Effective owner prompt</T>
          </p>
          {preview ? (
            <p className="whitespace-pre-wrap break-words text-sm">{preview}</p>
          ) : (
            <p className="text-sm text-muted-foreground">
              <T>No owner instructions.</T>
            </p>
          )}
        </div>
        {data ? (
          <details className="space-y-1 text-sm">
            <summary>
              <T>View default owner prompt</T>
            </summary>
            {data.defaultText.trim() ? (
              <p className="whitespace-pre-wrap break-words">{data.defaultText}</p>
            ) : (
              <p className="text-muted-foreground">
                <T>No owner instructions.</T>
              </p>
            )}
          </details>
        ) : null}
        {tooLarge ? (
          <p role="alert" className="text-sm text-destructive">
            <T>Use at most 64 KiB of text.</T>
          </p>
        ) : null}
        <div className="flex flex-wrap gap-2">
          <Button
            size="sm"
            disabled={
              pending ||
              (!data && !error) ||
              tooLarge ||
              draft === null ||
              (data !== null && text === saved)
            }
            onClick={() => void apply({ action: "save", text })}
          >
            <T>Save</T>
          </Button>
          <Button
            size="sm"
            variant="outline"
            disabled={pending || (!data && !error) || (data?.customText === null && draft === null)}
            onClick={() =>
              data?.customText === null ? setDraft(null) : void apply({ action: "reset" })
            }
          >
            <T>Reset to default</T>
          </Button>
        </div>
      </div>
    </SettingsSection>
  );
}
