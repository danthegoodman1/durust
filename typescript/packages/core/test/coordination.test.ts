import { describe, expect, it } from "vitest";
import {
  ActivityFailureError, Registry, Worker, activity, callActivity, decodePayload,
  encodePayload, join, joinAll, namespace, select, selectAll, signal,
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
