// Paired with tests/coordination.rs. Each process gets only the provider location.
import {
  Registry, RetryPolicy, Worker, activity, activityMap, activityMapManifest, decodeActivityMapResults, callActivity, select, selectAll, signal, sleep, workflow
} from "../../typescript/packages/core/dist/index.js";
import { NativeBackend } from "../../typescript/packages/native/dist/index.js";

const [, , store, codec, mode] = process.argv;
const backend = store.endsWith(".db")
  ? NativeBackend.sqlite(store)
  : await NativeBackend.postgres(process.env.DURUST_POSTGRES_URL, { schema: store });
const value = activity({ name: "review.value", handler: async ({ n }) => "x".repeat(n) });
const portable = workflow({
  name: "review.handoff", version: 1,
  handler: async ({ n }) => {
    const a = signal("a"), b = signal("b");
    const first = (n ? await selectAll([a, b]) : await select({ a, b })).value;
    const echoed = await callActivity(value, { n: 3 }, {
      taskQueue: "echo",
      retry: RetryPolicy.exponential({ backoffCoefficient: 1.5, nonRetryableErrorTypes: ["stop"] }),
      startToCloseTimeoutMs: 30000, heartbeatTimeoutMs: 10000
    });
    const handle = activityMap(value, {
      inputManifest: activityMapManifest([{ n: 1 }, { n: 2 }, { n: 3 }], 2),
      taskQueue: "echo", resultManifest: "echoes", maxInFlight: 2
    });
    const values = decodeActivityMapResults(await handle.resultManifest()).join(",");
    await sleep(0);
    return first + "/" + echoed + "/" + values + "/" + await signal("b");
  }
});
const worker = new Worker({
  backend, workerId: "handoff", workflowTaskQueue: "default", activityTaskQueue: "echo",
  payloadCodec: codec, historyFetchMaxEvents: 1,
  registry: new Registry().registerWorkflow(portable).registerActivity(value)
});
try {
  await worker.runWorkflowTaskOnce();
  if (mode === "write") {
    await worker.runActivityTaskOnce();
    await worker.runWorkflowTaskOnce();
    for (let i = 0; i < 3; i++) await worker.runActivityTaskOnce();
    await worker.runWorkflowTaskOnce();
  }
} finally {
  backend.close();
}
