import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join as pathJoin } from "node:path";
import { describe, expect, it, vi } from "vitest";
import {
  ActivityFailureError, Registry, Worker, activity, callActivity, decodePayload,
  encodePayload, eventId, join, joinAll, namespace, select, selectAll, signal,
  signalId, workflow, workflowId
} from "@durust/core";
import { NativeBackend } from "@durust/native";
import { claimActivity, claimWorkflow, prepareWorkflowTaskCommit, readHistory, startTestWorkflow } from "@durust/testing";

const quote = activity({
  name: "test.quote",
  handler: async (input: { n: number }) => input
});

describe("durable branch order", () => {
  for (const dynamic of [false, true]) {
    for (const cold of [false, true]) {
      for (const race of [false, true]) {
        it(`orders failures by event id (dynamic=${dynamic}, cold=${cold}, race=${race})`, async () => {
          const definition = workflow({
            name: "test.race", version: 1,
            handler: async (_: {}) => {
              const a = callActivity(quote, { n: 1 }, { taskQueue: "activities" });
              const b = callActivity(quote, { n: 2 }, { taskQueue: "activities" });
              if (race) return (dynamic ? await selectAll([a, b]) : await select({ a, b })).value;
              try {
                if (dynamic) await joinAll([a, b]);
                else await join({ a, b });
                throw new Error("expected a failed join");
              } catch (err) {
                if (!(err instanceof ActivityFailureError)) throw err;
                return { n: Number(err.failure.errorType) };
              }
            }
          });
          const backend = NativeBackend.memory();
          const start = await startTestWorkflow(backend, {
            workflowId: workflowId("test"), workflowType: definition.workflowType, input: encodePayload({})
          });
          const worker = () => new Worker({
            workerId: "test", workflowTaskQueue: "workflows", backend,
            registry: new Registry().registerWorkflow(definition)
          });
          const w = worker();
          await w.runWorkflowTaskOnce();
          const take = () => claimActivity(backend, "a", { activityNames: ["test.quote"] });
          const first = await take();
          const second = await take();
          if (race) {
            await backend.completeActivity({ claim: second.claim, result: encodePayload({ n: 2 }) });
          } else {
            await backend.failActivity({
              claim: second.claim, failure: { errorType: "2", message: "second", nonRetryable: true }
            });
          }
          await backend.failActivity({
            claim: first.claim, failure: { errorType: "1", message: "first", nonRetryable: true }
          });
          await (cold ? worker() : w).runWorkflowTaskOnce();
          const history = await readHistory(backend, start.runId, 20);
          const done = history.events.at(-1)?.data;
          if (done?.kind !== "WorkflowCompleted") throw new Error("expected completion");
          expect(decodePayload(done.result)).toEqual({ n: 2 });
          expect(history.events.filter(e => e.eventType === "SelectWinner")).toHaveLength(race ? 1 : 0);
          backend.close();
        });
      }
    }

    it(`preserves a losing inbox offer (dynamic=${dynamic})`, async () => {
      const definition = workflow({
        name: "test.inbox", version: 1,
        handler: async (_: {}) => {
          const a = signal<{ n: number }>("a");
          const b = signal<{ n: number }>("b");
          const winner = dynamic ? await selectAll([a, b]) : await select({ a, b });
          return { first: winner.value.n, next: (await signal<{ n: number }>("b")).n };
        }
      });
      const backend = NativeBackend.memory();
      const start = await startTestWorkflow(backend, {
        workflowId: workflowId("test"), workflowType: definition.workflowType, input: encodePayload({})
      });
      for (const name of ["a", "b"]) await backend.signalWorkflow({
        namespace: namespace(), workflowId: workflowId("test"), signalId: signalId(name), signalName: name,
        payload: encodePayload({ n: name === "a" ? 1 : 2 })
      });
      const w = new Worker({
        workerId: "test", workflowTaskQueue: "workflows", backend,
        registry: new Registry().registerWorkflow(definition)
      });
      await w.runWorkflowTaskOnce();
      const history = await readHistory(backend, start.runId, 20);
      expect(history.events.map(e => e.eventType)).toEqual([
        "WorkflowStarted", "SignalConsumed", "SelectWinner", "SignalConsumed", "WorkflowCompleted"
      ]);
      backend.close();
    });
  }
});

it("refuses to drop a recorded signal when replay removes a receive", async () => {
  const old = workflow({
    name: "test.remove", version: 1, handler: async (_: {}) => {
      await signal<{ n: number }>("first");
      return await signal<{ n: number }>("second");
    }
  });
  const replacement = workflow({
    name: "test.remove", version: 1, handler: async (_: {}) => ({ n: 0 })
  });
  const backend = NativeBackend.memory();
  const start = await startTestWorkflow(backend, {
    workflowId: workflowId("test"), workflowType: old.workflowType, input: encodePayload({})
  });
  const send = (name: string) => backend.signalWorkflow({
    namespace: namespace(), workflowId: workflowId("test"), signalId: signalId(name), signalName: name,
    payload: encodePayload({ n: 1 })
  });
  await send("first");
  await new Worker({
    workerId: "test", workflowTaskQueue: "workflows", backend,
    registry: new Registry().registerWorkflow(old)
  }).runWorkflowTaskOnce();
  await send("second");
  const claim = await claimWorkflow(backend, "replay", { workflowTypes: [old.workflowType] });
  await expect(prepareWorkflowTaskCommit(replacement, {}, claim)).rejects.toThrow("SignalConsumed");
  expect((await readHistory(backend, start.runId, 20)).events).toHaveLength(2);
  backend.close();
});

for (const drift of ["blocked", "caught"]) {
  for (const chunk of [1, 128]) {
    it(`rejects ${drift} replay drift with ${chunk}-event chunks and retries the original code`, async () => {
      const original = workflow({
        name: "test.replay", version: 1,
        handler: async (_: {}) => {
          if (drift === "blocked") {
            return await callActivity(quote, { n: 1 }, { taskQueue: "activities" });
          }
          await signal<{ n: number }>("first");
          return await signal<{ n: number }>("second");
        }
      });
      const changed = workflow({
        name: "test.replay", version: 1,
        handler: async (_: {}) => {
          try {
            await signal<{ n: number }>("inserted");
            return await signal<{ n: number }>("later");
          } catch {
            return { n: 0 };
          }
        }
      });
      let now = 0;
      const backend = NativeBackend.memory({ nowMs: () => now });
      const build = (definition: typeof original) => new Worker({
        backend, workerId: "replay", workflowTaskQueue: "workflows", historyFetchMaxEvents: chunk,
        nondeterminismRetryBackoffMs: 25, registry: new Registry().registerWorkflow(definition)
      });
      const send = (name: string) => backend.signalWorkflow({
        namespace: namespace(), workflowId: workflowId("replay"), signalId: signalId(name),
        signalName: name, payload: encodePayload({ n: 42 })
      });
      try {
        const run = await startTestWorkflow(backend, {
          workflowId: workflowId("replay"), workflowType: original.workflowType, input: encodePayload({})
        });
        if (drift === "caught") await send("first");
        await build(original).runWorkflowTaskOnce();
        if (drift === "blocked") {
          const task = await claimActivity(backend, "a", { activityNames: ["test.quote"] });
          await backend.completeActivity({ claim: task.claim, result: encodePayload({ n: 42 }) });
          await send("inserted");
        } else {
          await send("second");
        }
        const before = await readHistory(backend, run.runId, 8);
        const commit = vi.spyOn(backend, "commitWorkflowTask");
        const read = vi.spyOn(backend, "readSignalInbox");
        await expect(build(changed).runWorkflowTaskOnce()).rejects.toThrow("nondeterminism");
        expect(commit).not.toHaveBeenCalled();
        expect(read).not.toHaveBeenCalled();
        expect(await readHistory(backend, run.runId, 8)).toEqual(before);
        const fixed = build(original);
        await expect(fixed.runWorkflowTaskOnce()).resolves.toEqual({ kind: "NoTask" });
        now += 25;
        await fixed.runWorkflowTaskOnce();
        const last = (await readHistory(backend, run.runId, 8)).events.at(-1)?.data;
        if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
        expect(decodePayload(last.result)).toEqual({ n: 42 });
      } finally {
        backend.close();
      }
    });
  }
}

describe("demand-driven native claims", () => {
  const receive = workflow({
    name: "test.request", version: 1,
    handler: async (_: {}) => await signal<{ n: number }>("wanted")
  });
  const start = (backend: NativeBackend, id: string) => startTestWorkflow(backend, {
    workflowId: workflowId(id), workflowType: receive.workflowType, input: encodePayload({})
  });
  const send = (backend: NativeBackend, id: string, name: string, n: number, bytes = 0) =>
    backend.signalWorkflow({
      namespace: namespace(), workflowId: workflowId(id), signalId: signalId(name + n),
      signalName: name, payload: encodePayload({ n, text: "x".repeat(bytes) })
    });
  const build = (backend: NativeBackend) => new Worker({
    backend, workerId: "worker", workflowTaskQueue: "workflows", historyFetchMaxEvents: 1,
    registry: new Registry().registerWorkflow(receive)
  });
  const options = {
    namespace: namespace(), taskQueue: "workflows", registeredWorkflowTypes: [receive.workflowType],
    leaseDurationMs: 30_000, demandDriven: true
  };

  it("never fetches unrelated blobs, even when one is unreadable", async () => {
    const root = mkdtempSync(pathJoin(tmpdir(), "durust-wake-"));
    const backend = NativeBackend.memory({
      payload: { inlineThresholdBytes: 32, blobStore: { kind: "LocalDirectory", root } }
    });
    try {
      const run = await start(backend, "cold");
      for (let i = 0; i < 64; i++) await send(backend, "cold", "other" + i, i, 512);
      rmSync(root, { recursive: true });
      await expect(backend.readSignalInbox({ runId: run.runId, signalName: "other1" })).rejects.toThrow();
      await send(backend, "cold", "wanted", 42);
      const read = vi.spyOn(backend, "readSignalInbox");
      const task = await backend.claimWorkflowTask("inspector", options);
      expect(task).toMatchObject({ demandDriven: true, prefetchedHistory: [], liveSignals: [] });
      await backend.releaseWorkflowTask(task!.claim);
      await build(backend).runWorkflowTaskOnce();
      expect(read.mock.calls.map(([req]) => req.signalName)).toEqual(["wanted"]);
      expect((await readHistory(backend, run.runId, 5)).events.at(-1)?.eventType).toBe("WorkflowCompleted");
    } finally {
      backend.close();
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("cold replay leaves a scheduled argument in storage after its activity finished", async () => {
    const echo = activity({
      name: "test.echo", handler: async (input: { text: string }) => ({ n: input.text.length })
    });
    const definition = workflow({
      name: "test.offload", version: 1,
      handler: async (_: {}) => await callActivity(echo, { text: "z".repeat(4096) }, { taskQueue: "activities" })
    });
    const root = mkdtempSync(pathJoin(tmpdir(), "durust-argument-"));
    const backend = NativeBackend.memory({
      payload: { inlineThresholdBytes: 32, blobStore: { kind: "LocalDirectory", root } }
    });
    try {
      const run = await startTestWorkflow(backend, {
        workflowId: workflowId("offload"), workflowType: definition.workflowType, input: encodePayload({})
      });
      const worker = new Worker({
        backend, workerId: "offload", workflowTaskQueue: "workflows",
        workflowExecutionCacheSize: 0, workflowHistoryCacheBytes: 0, historyFetchMaxEvents: 1,
        registry: new Registry().registerWorkflow(definition)
      });
      await worker.runWorkflowTaskOnce();
      const task = await claimActivity(backend, "a", { activityNames: ["test.echo"] });
      await backend.completeActivity({ claim: task.claim, result: encodePayload({ n: 4096 }) });
      rmSync(root, { recursive: true });
      await expect(readHistory(backend, run.runId, 10)).rejects.toThrow();
      await expect(worker.runWorkflowTaskOnce()).resolves.toMatchObject({ kind: "Committed" });
      const replay = await backend.streamHistory({
        runId: run.runId, afterEventId: eventId(3), upToEventId: eventId(4), maxEvents: 1, maxBytes: 1024, forReplay: true
      });
      const last = replay.events.at(-1)?.data;
      if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
      expect(decodePayload(last.result)).toEqual({ n: 4096 });
    } finally {
      backend.close();
      rmSync(root, { force: true, recursive: true });
    }
  });

  it("discards an incompletely staged hot wake and replays the same join cold", async () => {
    const definition = workflow({
      name: "test.burst", version: 1,
      handler: async (_: {}) => {
        const a = callActivity(quote, { n: 1 }, { taskQueue: "activities" });
        const b = callActivity(quote, { n: 2 }, { taskQueue: "activities" });
        const results = await join({ a, b });
        return { sum: results.a.n + results.b.n };
      }
    });
    const backend = NativeBackend.memory();
    try {
      const run = await startTestWorkflow(backend, {
        workflowId: workflowId("burst"), workflowType: definition.workflowType, input: encodePayload({})
      });
      const worker = new Worker({
        backend, workerId: "burst", workflowTaskQueue: "workflows", historyFetchMaxEvents: 1,
        registry: new Registry().registerWorkflow(definition)
      });
      await worker.runWorkflowTaskOnce();
      for (const n of [1, 2]) {
        const task = await claimActivity(backend, "a", { activityNames: ["test.quote"] });
        await backend.completeActivity({ claim: task.claim, result: encodePayload({ n }) });
      }
      const read = backend.streamHistory.bind(backend);
      const stream = vi.spyOn(backend, "streamHistory")
        .mockImplementationOnce(read).mockRejectedValueOnce(new Error("second chunk failed"));
      const commit = vi.spyOn(backend, "commitWorkflowTask");
      await expect(worker.runWorkflowTaskOnce()).rejects.toThrow("second chunk failed");
      expect(commit).not.toHaveBeenCalled();
      expect(stream.mock.calls.map(([req]) => req.afterEventId)).toEqual([3, 4]);
      await worker.runWorkflowTaskOnce();
      expect(worker.metrics().workflowExecutionCacheMisses).toBe(2);
      const last = (await readHistory(backend, run.runId, 10)).events.at(-1)?.data;
      if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
      expect(decodePayload(last.result)).toEqual({ sum: 3 });
    } finally {
      backend.close();
    }
  });

  it("batches all requested names in order, including the last partial batch", async () => {
    const names = Array.from({ length: 65 }, (_, index) => "slot" + index);
    const many = workflow({
      name: "test.many", version: 1,
      handler: async (_: {}) => {
        const winner = await selectAll(names.map(name => signal<{ n: number }>(name)));
        return { n: winner.value.n };
      }
    });
    const backend = NativeBackend.memory();
    try {
      const run = await startTestWorkflow(backend, {
        workflowId: workflowId("wide"), workflowType: many.workflowType, input: encodePayload({})
      });
      await send(backend, "wide", "slot64", 42);
      const one = vi.spyOn(backend, "readSignalInbox");
      const manyReads = vi.spyOn(backend, "readSignalInboxes");
      await new Worker({
        backend, workerId: "wide", workflowTaskQueue: "workflows",
        registry: new Registry().registerWorkflow(many)
      }).runWorkflowTaskOnce();
      expect(manyReads.mock.calls.map(([batch]) => batch.map(req => req.signalName)))
        .toEqual([names.slice(0, 32), names.slice(32, 64)]);
      expect(one.mock.calls.map(([req]) => req.signalName)).toEqual(["slot64"]);
      const last = (await readHistory(backend, run.runId, 10)).events.at(-1)?.data;
      if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
      expect(decodePayload(last.result)).toEqual({ n: 42 });
    } finally {
      backend.close();
    }
  });

  it("drains the batch and retries the released claim if an inbox read fails", async () => {
    const backend = NativeBackend.memory();
    try {
      const runs = await Promise.all(["first", "second"].map(async id => {
        const run = await start(backend, id);
        await send(backend, id, "wanted", 1);
        return run;
      }));
      vi.spyOn(backend, "readSignalInbox").mockRejectedValueOnce(new Error("inbox unavailable"));
      const release = vi.spyOn(backend, "releaseWorkflowTask");
      const worker = build(backend);
      await expect(worker.runWorkflowTaskBatchOnce(2)).rejects.toThrow("inbox unavailable");
      expect(release).toHaveBeenCalledTimes(1);
      expect(await worker.runWorkflowTaskBatchOnce(2)).toBe(1);
      for (const run of runs) {
        const history = await readHistory(backend, run.runId, 8);
        expect(history.events.map(e => e.eventType)).toEqual(["WorkflowStarted", "SignalConsumed", "WorkflowCompleted"]);
      }
    } finally {
      backend.close();
    }
  });

  it("fences a worker replaced while its requested read was in flight", async () => {
    let clock = 0;
    const backend = NativeBackend.memory({ nowMs: () => clock });
    try {
      const run = await start(backend, "lease");
      await send(backend, "lease", "wanted", 5);
      const read = backend.readSignalInbox.bind(backend);
      vi.spyOn(backend, "readSignalInbox").mockImplementationOnce(async request => {
        const record = await read(request);
        clock += 600_000;
        const replacement = await backend.claimWorkflowTask("other", options);
        expect(replacement).not.toBeNull();
        await backend.releaseWorkflowTask(replacement!.claim);
        return record;
      });
      const worker = build(backend);
      await expect(worker.runWorkflowTaskOnce()).rejects.toThrow();
      expect((await readHistory(backend, run.runId, 8)).events).toHaveLength(1);
      await expect(worker.runWorkflowTaskOnce()).resolves.toMatchObject({ kind: "Committed" });
      expect((await readHistory(backend, run.runId, 8)).events).toHaveLength(3);
    } finally {
      backend.close();
    }
  });

  for (const cache of [0, 1]) {
    for (const mode of ["select", "join"]) {
      it(`withdraws the ${mode} signal read before the next wait with cache size ${cache}`, async () => {
        const definition = workflow({
          name: "test.withdraw", version: 1,
          handler: async (_: {}) => {
            const pending = signal<{ n: number }>("abandoned");
            const work = callActivity(quote, { n: 1 }, { taskQueue: "activities" });
            if (mode === "select") {
              await select({ pending, work });
            } else {
              try {
                await join({ pending, work });
              } catch (error) {
                if (!(error instanceof ActivityFailureError)) throw error;
              }
            }
            return await signal<{ n: number }>("wanted");
          }
        });
        const root = mkdtempSync(pathJoin(tmpdir(), "durust-withdraw-"));
        const backend = NativeBackend.memory({
          payload: { inlineThresholdBytes: 32, blobStore: { kind: "LocalDirectory", root } }
        });
        try {
          const run = await startTestWorkflow(backend, {
            workflowId: workflowId("withdraw"), workflowType: definition.workflowType, input: encodePayload({})
          });
          const worker = new Worker({
            backend, workerId: "withdraw", workflowTaskQueue: "workflows", historyFetchMaxEvents: 1,
            workflowExecutionCacheSize: cache, registry: new Registry().registerWorkflow(definition)
          });
          await worker.runWorkflowTaskOnce();
          const task = await claimActivity(backend, "a", { activityNames: ["test.quote"] });
          if (mode === "select") {
            await backend.completeActivity({ claim: task.claim, result: encodePayload({ n: 1 }) });
          } else {
            await backend.failActivity({
              claim: task.claim, failure: { errorType: "failed", message: "failed", nonRetryable: true }
            });
          }
          await send(backend, "withdraw", "abandoned", 1, 512);
          rmSync(root, { recursive: true });
          await expect(backend.readSignalInbox({ runId: run.runId, signalName: "abandoned" })).rejects.toThrow();
          await send(backend, "withdraw", "wanted", 42);
          const one = vi.spyOn(backend, "readSignalInbox");
          const many = vi.spyOn(backend, "readSignalInboxes");
          await expect(worker.runWorkflowTaskOnce()).resolves.toMatchObject({ kind: "Committed" });
          expect(many).not.toHaveBeenCalled();
          expect(one.mock.calls.map(([req]) => req.signalName)).toEqual(["wanted"]);
          const history = await readHistory(backend, run.runId, 10);
          expect(history.events.filter(e => e.eventType === "SignalConsumed")).toHaveLength(1);
          const last = history.events.at(-1)?.data;
          if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
          expect(decodePayload(last.result)).toMatchObject({ n: 42 });
        } finally {
          backend.close();
          rmSync(root, { recursive: true, force: true });
        }
      });
    }

    it(`uses a single FIFO head per name and wake with cache size ${cache}`, async () => {
      const two = workflow({
        name: "test.two", version: 1,
        handler: async (_: {}) => {
          const a = signal<{ n: number }>("wanted");
          const b = signal<{ n: number }>("wanted");
          const results = await join({ a, b });
          return { ids: [results.a.n, results.b.n] };
        }
      });
      const backend = NativeBackend.memory();
      try {
        const run = await startTestWorkflow(backend, {
          workflowId: workflowId("fifo"), workflowType: two.workflowType, input: encodePayload({})
        });
        for (const n of [7, 3]) await send(backend, "fifo", "wanted", n);
        const read = vi.spyOn(backend, "readSignalInbox");
        const worker = new Worker({
          backend, workerId: "fifo", workflowTaskQueue: "workflows", historyFetchMaxEvents: 1,
          workflowExecutionCacheSize: cache, registry: new Registry().registerWorkflow(two)
        });
        await worker.runWorkflowTaskOnce();
        await worker.runWorkflowTaskOnce();
        expect(read).toHaveBeenCalledTimes(2);
        const last = (await readHistory(backend, run.runId, 8)).events.at(-1)?.data;
        if (last?.kind !== "WorkflowCompleted") throw new Error("missing completion");
        expect(decodePayload(last.result)).toEqual({ ids: [7, 3] });
      } finally {
        backend.close();
      }
    });
  }
});
