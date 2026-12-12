// Build the native addon and TypeScript workspace first. To compare an old
// checkout copy this script there and pass --baseline. Each sample times
// only one cached wake, excluding the send and provider setup.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { Registry, Worker, encodePayload, signal, workflow } from "../packages/core/dist/index.js";
import { NativeBackend } from "../packages/native/dist/index.js";

const require = createRequire(new URL("../packages/native/package.json", import.meta.url));
const { encode } = require("@msgpack/msgpack");
const baseline = process.argv.includes("--baseline");
const check = process.argv.includes("--check");
const warmup = check ? 0 : 5;
const samples = check ? 2 : 40;
const definition = workflow({
  name: "bench.wake", version: 1,
  handler: async (_input) => {
    let total = 0;
    for (let i = 0; i < warmup + samples; i++) {
      total += (await signal("tick")).n;
    }
    return { total };
  }
});
const route = { namespace: "default", taskQueue: "workflows" };
for (const names of [0, 1, 64, 256]) {
  const backend = NativeBackend.memory({
    payload: { inlineThresholdBytes: 32, blobStore: { kind: "Memory" } }
  });
  const { runId } = await backend.startWorkflow({
    ...route, workflowId: "wake", workflowType: definition.workflowType, input: encodePayload({})
  });
  const send = (name, id, value) => backend.signalWorkflow({
    namespace: route.namespace, workflowId: "wake", signalId: id,
    signalName: name, payload: encodePayload(value)
  });
  for (let i = 0; i < names; i++) await send("other" + i, "other" + i, { text: "x".repeat(16384) });
  const task = await backend.claimWorkflowTask("w", {
    ...route, registeredWorkflowTypes: [definition.workflowType], leaseDurationMs: 30000,
    ...(!baseline ? { demandDriven: true } : {})
  });
  const bytes = encode(task).byteLength;
  assert.equal(task.liveSignals.length, baseline ? names : 0);
  if (!baseline) assert.ok(bytes <= 512);
  await backend.releaseWorkflowTask(task.claim);
  const read = backend.readSignalInbox.bind(backend);
  let requested = 0;
  backend.readSignalInbox = async req => {
    assert.equal(req.signalName, "tick");
    requested++;
    return read(req);
  };
  const worker = new Worker({
    backend, workerId: "w", workflowTaskQueue: route.taskQueue,
    registry: new Registry().registerWorkflow(definition)
  });
  await worker.runWorkflowTaskOnce();
  const times = [];
  for (let i = 0; i < warmup + samples; i++) {
    await send("tick", "tick" + i, { n: 1 });
    const before = check ? 0n : process.hrtime.bigint();
    const result = await worker.runWorkflowTaskOnce();
    const us = check ? undefined : Number(process.hrtime.bigint() - before) / 1000;
    assert.equal(result.kind, "Committed");
    if (!check && i >= warmup) times.push(us);
  }
  const history = await backend.streamHistory({
    runId, afterEventId: 0, upToEventId: 100, maxEvents: 100, maxBytes: 1048576
  });
  assert.equal(history.events.length, warmup + samples + 2);
  assert.equal(history.events.at(-1).eventType, "WorkflowCompleted");
  assert.equal(worker.metrics().workflowExecutionCacheHits, warmup + samples);
  if (!baseline) assert.equal(requested, warmup + samples + 1);
  times.sort((a, b) => a - b);
  console.log(JSON.stringify({ names, bytes, requested, medianUs: times[samples / 2],
    p95Us: times[Math.ceil(samples * 0.95) - 1] }));
  backend.close();
}
