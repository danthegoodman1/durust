// Observations at 6955a5f. The Rust handoff probe passes a disposable SQLite file.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import {
  Registry, Worker, activity, callActivity, encodePayload, select, signal, workflow
} from "../../typescript/packages/core/dist/index.js";
import { NativeBackend } from "../../typescript/packages/native/dist/index.js";

const require = createRequire(new URL("../../typescript/packages/native/package.json", import.meta.url));
const { encode } = require("@msgpack/msgpack");

function worker(backend, definition) {
  return new Worker({
    backend, workerId: "w", workflowTaskQueue: "default",
    registry: new Registry().registerWorkflow(definition)
  });
}

const route = { namespace: "default", taskQueue: "default" };
const start = (backend, definition) => backend.startWorkflow({
  ...route, workflowId: "inbox", workflowType: definition.workflowType, input: encodePayload({ n: 0 })
});
const send = (backend, name, text) => backend.signalWorkflow({
  namespace: "default", workflowId: "inbox", signalId: name, signalName: name, payload: encodePayload(text)
});
async function events(backend, runId) {
  const chunk = await backend.streamHistory({
    runId, afterEventId: 0, upToEventId: 99, maxEvents: 99, maxBytes: 100000
  });
  return chunk.events.map(event => event.eventType);
}

const inbox = workflow({
  name: "review.inbox", version: 1,
  handler: async (_input) => {
    const first = await select({ a: signal("a"), b: signal("b") });
    return first.value + "/" + await signal("b");
  }
});

if (process.argv[2]) {
  const backend = NativeBackend.sqlite(process.argv[2]);
  await assert.rejects(worker(backend, inbox).runWorkflowTaskOnce(), /select branches changed/);
  backend.close();
}

{
  const backend = NativeBackend.memory();
  const { runId } = await start(backend, inbox);
  await send(backend, "a", "alpha");
  await send(backend, "b", "beta");
  await worker(backend, inbox).runWorkflowTaskOnce();
  assert.deepEqual(await events(backend, runId),
    ["WorkflowStarted", "SignalConsumed", "SignalConsumed", "SelectWinner"]);
  backend.close();
}

const value = activity({ name: "review.value", handler: async (_input) => "x" });
const race = workflow({
  name: "review.race", version: 1,
  handler: async (_input) => (await select({
    a: callActivity(value, { n: 1 }), b: callActivity(value, { n: 2 })
  })).value
});
for (const cold of [false, true]) {
  const backend = NativeBackend.memory();
  const { runId } = await start(backend, race);
  const w = worker(backend, race);
  await w.runWorkflowTaskOnce();
  const options = { ...route, registeredActivityNames: ["review.value"], leaseDurationMs: 30000 };
  const first = await backend.claimActivityTask("a", options);
  const second = await backend.claimActivityTask("b", options);
  await backend.completeActivity({ claim: first.claim, result: encodePayload("first") });
  await backend.failActivity({
    claim: second.claim, failure: { errorType: "late", message: "late", nonRetryable: true }
  });
  await (cold ? worker(backend, race) : w).runWorkflowTaskOnce();
  assert.deepEqual((await events(backend, runId)).slice(3),
    ["ActivityCompleted", "ActivityFailed", "WorkflowFailed"]);
  backend.close();
}

for (const n of [1, 64, 256]) {
  const backend = NativeBackend.memory({
    payload: { inlineThresholdBytes: 32, blobStore: { kind: "Memory" } }
  });
  await start(backend, inbox);
  for (let i = 0; i < n; i++) await send(backend, "unrelated" + i, "x".repeat(16384));
  const task = await backend.claimWorkflowTask("w", {
    ...route, registeredWorkflowTypes: [inbox.workflowType], leaseDurationMs: 30000
  });
  assert.equal(task.liveSignals.length, n);
  assert.ok(encode(task).byteLength >= n * 16384);
  console.log({ names: n, encodedClaimBytes: encode(task).byteLength });
  backend.close();
}
