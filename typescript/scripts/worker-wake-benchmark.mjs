// Build the native addon and TypeScript workspace first. Each sample times one
// workflow of three sequential activities on one worker serving both queues,
// from entering `Worker.run` to the fourth workflow commit, with the default
// polling intervals. To compare an old checkout, copy this script there.
// Pass a directory to time SQLite files in it as well as the memory provider.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { Client, Registry, Worker, activity, callActivity, workflow } from "../packages/core/dist/index.js";
import { NativeBackend } from "../packages/native/dist/index.js";

const samples = 30;
const double = activity({ name: "bench.double", handler: async ({ value }) => value * 2 });
const chain = workflow({
  name: "bench.activity-chain", version: 1,
  handler: async ({ value }) => {
    for (let i = 0; i < 3; i++) {
      value = await callActivity(double, { value }, { taskQueue: "activities" });
    }
    return value;
  }
});
const registry = new Registry().registerWorkflow(chain).registerActivity(double);

async function measure(backend, workflowId) {
  const handle = await new Client(backend).startWorkflow(chain, workflowId, "workflows", { value: 5 });
  const stop = new AbortController();
  let commits = 0;
  let elapsedMs = 0;
  const worker = new Worker({
    backend, registry, workerId: "w", workflowTaskQueue: "workflows", activityTaskQueue: "activities",
    onEvent: (event) => {
      if (event.kind === "WorkflowTaskCommitted" && ++commits === 4) {
        elapsedMs = performance.now() - start;
        stop.abort();
      }
    }
  });
  const start = performance.now();
  await worker.run({ signal: stop.signal });
  assert.equal(await handle.result(), 40);
  assert.equal(worker.metrics().activityTaskCompletions, 3);
  return elapsedMs;
}

async function report(provider, backend) {
  const times = [];
  for (let i = 0; i < samples; i++) times.push(await measure(backend, "chain/" + i));
  backend.close();
  times.sort((a, b) => a - b);
  console.log(JSON.stringify({ provider, samples, medianMs: times[samples / 2 - 1],
    p95Ms: times[Math.ceil(samples * 0.95) - 1], maxMs: times.at(-1) }));
}

await report("memory", NativeBackend.memory());
const parent = process.argv[2];
if (parent !== undefined) {
  const dir = mkdtempSync(join(parent, "worker-wake-"));
  try {
    await report("sqlite", NativeBackend.sqlite(join(dir, "bench.sqlite3")));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
