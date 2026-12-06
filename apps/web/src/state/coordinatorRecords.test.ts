import { expect, it, vi } from "vite-plus/test";
import { AtomRegistry } from "effect/reactivity";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";

const fixture = vi.hoisted(() => ({ opened: [] as string[], closed: [] as string[] }));
vi.mock("./threads", async () => {
  const { Atom, AsyncResult } = await import("effect/reactivity");
  const state = Atom.family((key: string) =>
    Atom.make((get) => {
      fixture.opened.push(key);
      get.addFinalizer(() => {
        fixture.closed.push(key);
      });
      return null;
    }),
  );
  const details = Atom.family((key: string) =>
    Atom.make({
      projection: {
        subagents: [{ title: key, status: key.endsWith("second") ? "running" : "completed" }],
      },
    }),
  );
  const status = Atom.make("live");
  const error = Atom.make(null);
  const families = Atom.family((key: string) =>
    Atom.make(
      AsyncResult.success({
        snapshotSequence: 1,
        threads: [{ id: `${key}-settled-child`, settledAt: "settled" }],
      }),
    ),
  );
  const keyOf = (ref: { environmentId: string; threadId: string }) =>
    `${ref.environmentId}/${ref.threadId}`;
  return {
    environmentThreadStateAtom: (environmentId: string, threadId: string) =>
      state(`${environmentId}/${threadId}`),
    environmentThreadDetails: {
      quietThreadAtom: (ref: { environmentId: string; threadId: string }) => details(keyOf(ref)),
      statusAtom: () => status,
      errorAtom: () => error,
    },
    threadFamilies: {
      familyAtom: (environmentId: string, threadId: string) =>
        families(`${environmentId}/${threadId}`),
      mount: vi.fn(() => vi.fn()),
    },
  };
});
import { coordinatorRecordsAtom } from "./coordinatorRecords";

it("mounts both bound main streams, includes settled family rows, and releases them", () => {
  const registry = AtomRegistry.make();
  const environmentId = EnvironmentId.make("env");
  const key = JSON.stringify({
    environmentId,
    threadIds: [ThreadId.make("first"), ThreadId.make("second")],
  });
  const atom = coordinatorRecordsAtom(key);
  const release = registry.mount(atom);
  const records = registry.get(atom);
  expect(records.loadedMainCount).toBe(2);
  expect(records.missingMainCount).toBe(0);
  expect(records.subagents.map((task) => task.status)).toEqual(["completed", "running"]);
  expect(records.threads).toHaveLength(2);
  expect(fixture.opened).toEqual(["env/first", "env/second"]);
  release();
  registry.dispose();
  expect(fixture.closed.sort()).toEqual(["env/first", "env/second"]);
});
