// Baseline observations at 6955a5f. These assertions pin defects for reproduction.
// Copy to tests/review_0020.rs in an isolated checkout of that revision.
// The ignored test also uses the built TypeScript workspace and the adjacent Node probe.
use durust::{provider::*, *};
use futures::executor::block_on;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Input {
    n: u64,
}

fn number(n: u64) -> Input {
    Input { n }
}

#[durust::activity(name = "review.value")]
async fn value(input: Input) -> Result<String> {
    let n = input.n as usize;
    Ok("x".repeat(n))
}

#[allow(unused_braces)]
#[durust::workflow(name = "review.select", version = 1)]
async fn race(_: Input) -> Result<String> {
    let selected = durust::select! {
        a = durust::call_activity!(value(number(2048))) => { a? }
        b = durust::call_activity!(value(number(1))) => { b? }
    };
    durust::signal::<String>("resume").await?;
    Ok(selected)
}

#[durust::workflow(name = "review.join", version = 1)]
async fn two_failures(_: Input) -> Result<String> {
    let error =
        durust::join!(durust::call_activity!(value(number(1))), durust::call_activity!(value(number(2))))
            .await
            .unwrap_err();
    let kind = error.durable_failure().error_type;
    durust::side_effect(kind.clone(), || 0u32).await?;
    durust::signal::<String>("resume").await?;
    Ok(kind)
}

#[durust::workflow(name = "review.tree", version = 1)]
async fn tree(input: Input) -> Result<String> {
    if input.n == 0 {
        return durust::signal::<String>("work").await;
    }
    durust::child!(tree(number(input.n - 1)))
        .workflow_id(format!("node{}", input.n - 1))
        .spawn()
        .await?
        .result()
        .await
}

#[allow(unused_braces)]
#[durust::workflow(name = "review.inbox", version = 1)]
async fn inbox(_: Input) -> Result<String> {
    let selected = durust::select! {
        a = durust::signal::<String>("a") => { a? }
        b = durust::signal::<String>("b") => { b? }
    };
    let second = durust::signal::<String>("b").await?;
    Ok(format!("{selected}/{second}"))
}

fn read(run_id: &RunId) -> StreamHistoryRequest {
    StreamHistoryRequest {
        run_id: run_id.clone(),
        after_event_id: EventId::ZERO,
        up_to_event_id: EventId(100),
        max_events: 100,
        max_bytes: usize::MAX,
    }
}

async fn history<B: DurableBackend>(backend: &B, run_id: &RunId) -> Vec<HistoryEvent> {
    backend.stream_history(read(run_id)).await.unwrap().events
}

fn worker<B: DurableBackend>(b: &B, chunk: usize) -> Worker<B> {
    Worker::builder(b.clone())
        .history_chunk_events(chunk)
        .register_workflow(race)
        .register_workflow(two_failures)
        .register_workflow(tree)
        .register_workflow(inbox)
        .register_activity(value)
        .build()
}

async fn take<B: DurableBackend>(b: &B) -> ClaimedActivityTask {
    b.claim_activity_task(
        WorkerId::new("a"),
        ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::default(),
            registered_activity_names: vec![ActivityName::new("review.value")],
            lease_duration: Duration::from_secs(30),
        },
    )
    .await
    .unwrap()
    .unwrap()
}

async fn fail<B: DurableBackend>(b: &B, t: ClaimedActivityTask) {
    b.fail_activity(FailActivityRequest {
        failure: DurableFailure::non_retryable(format!("failed-{}", t.task.command_id.seq.0), "error"),
        claim: t.claim,
    })
    .await
    .unwrap();
}

async fn probe_select<B: DurableBackend>(b: B, both: bool, chunk: usize, blob: bool) {
    let client = Client::new(b.clone());
    let run = client.start_workflow::<race>("test", "default", number(0)).await.unwrap();
    let mut w = worker(&b, chunk);
    assert!(w.run_workflow_once().await.unwrap());
    let t = take(&b).await;
    assert_eq!(t.task.command_id.seq.0, 2);
    b.complete_activity(CompleteActivityRequest {
        claim: t.claim,
        result: encode_payload(&"x".repeat(2048)).unwrap(),
    })
    .await
    .unwrap();
    if both {
        assert!(w.run_activity_once().await.unwrap());
    }
    assert!(w.run_workflow_once().await.unwrap());
    let h = history(&b, &run).await;
    let win = h.iter().find_map(|e| match &e.data {
        HistoryEventData::SelectWinner(w) => Some(w.branch_ordinal),
        _ => None,
    });
    drop(w);
    client.signal_workflow("test", "resume", "one", "ok").await.unwrap();
    let replay = worker(&b, chunk).run_workflow_once().await;
    assert_eq!(win, Some(u32::from(blob && both)));
    if blob && chunk == 256 {
        assert!(matches!(replay, Err(Error::TaskPanic(m)) if m.contains("resumed after completion")));
    } else {
        assert!(replay.unwrap());
        assert!(matches!(
            history(&b, &run).await.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    }
}

#[test]
fn select_blob() {
    block_on(async {
        for threshold in [4096, 64] {
            for both in [false, true] {
                for chunk in [256, 1] {
                    probe_select(
                        MemoryBackend::with_payload_storage(
                            PayloadStorageConfig::new().inline_threshold_bytes(threshold),
                        ),
                        both,
                        chunk,
                        threshold == 64,
                    )
                    .await;
                }
            }
        }
    });
}

async fn probe_join<B: DurableBackend>(b: B, chunk: usize) {
    let client = Client::new(b.clone());
    let run = client.start_workflow::<two_failures>("test", "default", number(0)).await.unwrap();
    let mut w = worker(&b, chunk);
    assert!(w.run_workflow_once().await.unwrap());
    let t1 = take(&b).await;
    let t2 = take(&b).await;
    assert_eq!(t1.task.command_id.seq.0, 1);
    fail(&b, t2).await;
    assert!(w.run_workflow_once().await.unwrap());
    fail(&b, t1).await;
    drop(w);
    client.signal_workflow("test", "resume", "two", "ok").await.unwrap();
    let replay = worker(&b, chunk).run_workflow_once().await;
    if chunk == 256 {
        assert!(
            matches!(replay, Err(Error::Nondeterminism(m)) if m.contains("failed-1") && m.contains("failed-2"))
        );
    } else {
        assert!(replay.unwrap());
        assert!(matches!(
            history(&b, &run).await.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    }
}

#[test]
fn join_error() {
    block_on(async {
        for chunk in [256, 1] {
            probe_join(MemoryBackend::new(), chunk).await;
        }
    });
}

async fn probe_tree<B: DurableBackend>(b: B) {
    let c = Client::new(b.clone());
    c.start_workflow::<tree>("node2", "default", number(2)).await.unwrap();
    worker(&b, 256).run_until_idle().await.unwrap();
    c.cancel_workflow("node2", "cancel").await.unwrap();
    assert!(matches!(c.signal_workflow("node1", "work", "s1", "ok").await, Err(Error::TerminalWorkflow)));
    assert_eq!(
        c.signal_workflow("node0", "work", "s0", "ok").await.unwrap(),
        SignalWorkflowOutcome::Accepted
    );
}

async fn probe_inbox<B: DurableBackend>(b: B) {
    let c = Client::new(b.clone());
    let run = c.start_workflow::<inbox>("test", "default", number(0)).await.unwrap();
    c.signal_workflow("test", "a", "sa", "alpha").await.unwrap();
    c.signal_workflow("test", "b", "sb", "beta").await.unwrap();
    worker(&b, 256).run_until_idle().await.unwrap();
    let h = history(&b, &run).await;
    assert_eq!(
        h.iter().map(|e| e.event_type()).collect::<Vec<_>>(),
        vec![
            HistoryEventType::WorkflowStarted,
            HistoryEventType::SignalConsumed,
            HistoryEventType::SignalConsumed,
            HistoryEventType::SelectWinner
        ]
    );
    assert!(
        b.read_signal_inbox(ReadSignalInboxRequest { run_id: run, signal_name: SignalName::new("b") })
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn parent_close() {
    block_on(async {
        probe_tree(MemoryBackend::new()).await;
        let dir = tempfile::tempdir().unwrap();
        probe_tree(SqliteBackend::open(dir.path().join("tree.db")).unwrap()).await;
    });
}

#[test]
fn losing_signal() {
    block_on(async {
        probe_inbox(MemoryBackend::new()).await;
        let dir = tempfile::tempdir().unwrap();
        probe_inbox(SqliteBackend::open(dir.path().join("inbox.db")).unwrap()).await;
    });
}

#[test]
fn shared_directory_gc() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalDirectoryBlobStore::new(dir.path(), "blobs");
        let db = |name: &str| {
            PayloadBackend::with_payload_storage(
                SqliteBackend::open(dir.path().join(name)).unwrap(),
                store.clone(),
                PayloadStorageConfig::new().inline_threshold_bytes(1),
            )
        };
        let b = db("b.db");
        let run = Client::new(b.clone()).start_workflow::<tree>("node2", "default", number(2)).await.unwrap();
        assert_eq!(history(&b, &run).await.len(), 1);
        drop(b);
        std::fs::write(store.directory().join("unrelated.txt"), b"save").unwrap();
        for entry in std::fs::read_dir(store.directory()).unwrap() {
            std::fs::File::open(entry.unwrap().path()).unwrap().set_modified(std::time::UNIX_EPOCH).unwrap();
        }
        let sweep = db("a.db")
            .gc_payload_blobs(PayloadGarbageCollectionRequest {
                writers_quiescent: true,
                ..Default::default()
            })
            .await;
        assert_eq!(sweep.unwrap().deleted_blobs, 2);
        assert!(!store.directory().join("unrelated.txt").exists());
        assert!(
            matches!(db("b.db").stream_history(read(&run)).await, Err(Error::PayloadDecode(m)) if m.contains("missing payload blob"))
        );
    });
}

async fn probe_fence<B: DurableBackend>(b: B, batch: bool) {
    let c = Client::new(b.clone());
    let target = c.start_workflow::<race>("target", "default", number(0)).await.unwrap();
    assert!(worker(&b, 256).run_workflow_once().await.unwrap());
    let t = take(&b).await;
    assert_eq!(target, t.task.command_id.run_id);
    c.start_workflow::<inbox>("other", "q", number(0)).await.unwrap();
    let claim = b
        .claim_workflow_task(
            WorkerId::new("other"),
            ClaimWorkflowTaskOptions {
                namespace: Namespace::default(),
                task_queue: TaskQueue::new("q"),
                registered_workflow_types: vec![WorkflowType::new("review.inbox", 1)],
                lease_duration: Duration::from_secs(1),
                shard_filter: None,
            },
        )
        .await
        .unwrap()
        .unwrap()
        .claim;
    let commit =
        WorkflowTaskCommit { cancel_commands: vec![t.task.command_id.clone()], ..Default::default() };
    let result = if batch {
        b.commit_workflow_tasks(WorkflowTaskCommitBatch {
            commits: vec![WorkflowTaskCommitInput { claim, commit }],
        })
        .await
        .unwrap()
        .pop()
        .unwrap()
        .result
    } else {
        b.commit_workflow_task(claim, commit).await
    };
    let completion = b
        .complete_activity(CompleteActivityRequest { claim: t.claim, result: encode_payload(&"ok").unwrap() })
        .await;
    assert_eq!(result.unwrap(), EventId(1));
    assert_eq!(completion.unwrap(), CompleteActivityOutcome::AlreadyCompleted);
    assert_eq!(history(&b, &target).await.len(), 3);
}

#[test]
fn foreign_cancellation() {
    block_on(async {
        for batch in [false, true] {
            probe_fence(MemoryBackend::new(), batch).await;
            let dir = tempfile::tempdir().unwrap();
            probe_fence(SqliteBackend::open(dir.path().join("fence.db")).unwrap(), batch).await;
        }
    });
}

#[ignore = "requires built TypeScript packages and native modules"]
#[test]
fn handoff() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("handoff.db");
        let b = SqliteBackend::open(&path).unwrap();
        let c = Client::new(b.clone());
        let run = c.start_workflow::<inbox>("inbox", "default", number(0)).await.unwrap();
        c.signal_workflow("inbox", "a", "a", "alpha").await.unwrap();
        assert!(worker(&b, 256).run_workflow_once().await.unwrap());
        c.signal_workflow("inbox", "b", "b", "beta").await.unwrap();
        let events = history(&b, &run).await;
        let winner = events.last().unwrap();
        assert!(matches!(&winner.data, HistoryEventData::SelectWinner(w) if w.branches_digest == "select:2"));
        drop(c);
        drop(b);
        let status = std::process::Command::new("node")
            .arg("impl-plan/evidence/0020-native-probes.mjs")
            .arg(path)
            .status()
            .unwrap();
        assert!(status.success());
    });
}

#[durust::workflow(name = "review.scope", version = 1)]
async fn rollover(input: Input) -> Result<String> {
    if input.n == 0 {
        return durust::continue_as_new(number(1));
    }
    durust::signal::<String>("b").await
}

async fn probe_rollover<B: DurableBackend>(b: B) {
    let c = Client::new(b.clone());
    let id = c.start_workflow::<rollover>("id", "default", number(0)).await.unwrap();
    let other = Client::new(b.clone()).namespace("other");
    other.start_workflow::<rollover>("id", "default", number(0)).await.unwrap();
    let send = c.signal_workflow("id", "b", "same", "data").await;
    let send2 = other.signal_workflow("id", "b", "same", "data").await;
    let mut w = Worker::builder(b.clone()).register_workflow(rollover).build();
    w.run_until_idle().await.unwrap();
    let next = c.start_workflow::<rollover>("id", "default", number(0)).await.unwrap();
    let retry = c.signal_workflow("id", "b", "same", "data").await;
    assert_ne!(id, next);
    assert_eq!(send.unwrap(), SignalWorkflowOutcome::Accepted);
    assert_eq!(send2.unwrap(), SignalWorkflowOutcome::Duplicate);
    assert_eq!(retry.unwrap(), SignalWorkflowOutcome::Duplicate);
    assert_eq!(history(&b, &next).await.len(), 1);
    assert!(
        b.read_signal_inbox(ReadSignalInboxRequest { run_id: id, signal_name: SignalName::new("b") })
            .await
            .unwrap()
            .is_some()
    );
}

#[test]
fn inbox_scope() {
    block_on(async {
        probe_rollover(MemoryBackend::new()).await;
        let dir = tempfile::tempdir().unwrap();
        probe_rollover(SqliteBackend::open(dir.path().join("roll.db")).unwrap()).await;
    });
}

#[durust::workflow(name = "review.removal", version = 1)]
async fn old_signal(_: Input) -> Result<String> {
    let a = durust::signal::<String>("first").await?;
    durust::signal::<String>("second").await?;
    Ok(a)
}

#[durust::workflow(name = "review.removal", version = 1)]
async fn new_signal(_: Input) -> Result<String> {
    Ok("skipped".to_owned())
}

#[test]
fn removed_receive() {
    block_on(async {
        let b = MemoryBackend::new();
        let c = Client::new(b.clone());
        let run = c.start_workflow::<old_signal>("test", "default", number(0)).await.unwrap();
        c.signal_workflow("test", "first", "one", "first").await.unwrap();
        Worker::builder(b.clone()).register_workflow(old_signal).build().run_workflow_once().await.unwrap();
        c.signal_workflow("test", "second", "two", "second").await.unwrap();
        let result =
            Worker::builder(b.clone()).register_workflow(new_signal).build().run_workflow_once().await;
        assert!(result.unwrap());
        assert_eq!(
            history(&b, &run).await.iter().map(|e| e.event_type()).collect::<Vec<_>>(),
            vec![
                HistoryEventType::WorkflowStarted,
                HistoryEventType::SignalConsumed,
                HistoryEventType::WorkflowCompleted
            ]
        );
    });
}

#[test]
fn ambiguous_child_identity() {
    let fingerprint = |id, queue| {
        child_workflow_fingerprint(
            tree::workflow_type(),
            WorkflowId::new(id),
            "same".into(),
            TaskQueue::new(queue),
            ParentClosePolicy::Cancel,
        )
    };
    assert_eq!(fingerprint("x:task_queue=y", "z"), fingerprint("x", "y:task_queue=z"));
}

// In an isolated build, count calls from hydrate_payload_from_storage into
// load_payload_blob in src/sqlite.rs between REFILL and LAST for each size.
#[durust::activity(name = "probe.map_value")]
async fn map_value(i: Input) -> Result<u64> {
    let n = i.n;
    Ok(n)
}

#[durust::workflow(name = "probe.map", version = 1)]
async fn map_probe(i: Input) -> Result<()> {
    let inputs = (0..i.n).map(|n| encode_payload(&Input { n })).collect::<Result<Vec<_>>>()?;
    let root = encode_activity_map_input_manifest(inputs, 8)?;
    let op = activity_map(map_value).input_manifest(root).max_in_flight(1).spawn().await?;
    op.result_manifest().await?;
    Ok(())
}

#[test]
fn map_loads() {
    block_on(async {
        for n in [16, 32, 64, 128] {
            let dir = tempfile::tempdir().unwrap();
            let b = SqliteBackend::open_with_payload_storage(
                dir.path().join("map.db"),
                PayloadStorageConfig::new().inline_threshold_bytes(1),
            )
            .unwrap();
            let run = Client::new(b.clone())
                .start_workflow::<map_probe>("test", "default", Input { n })
                .await
                .unwrap();
            let mut w =
                Worker::builder(b.clone()).register_workflow(map_probe).register_activity(map_value).build();
            eprintln!("START n={n}");
            assert!(w.run_workflow_once().await.unwrap());
            eprintln!("REFILL");
            for _ in 1..n {
                assert!(w.run_activity_once().await.unwrap());
            }
            eprintln!("LAST");
            assert!(w.run_activity_once().await.unwrap());
            assert!(w.run_workflow_once().await.unwrap());
            let h = b.stream_history_for_replay(read(&run)).await.unwrap();
            assert_eq!(h.events.len(), 4);
        }
    });
}
