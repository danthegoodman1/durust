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
async fn race(input: Input) -> Result<String> {
    let selected = if input.n == 1 {
        durust::select_all([
            durust::call_activity!(value(number(2048))),
            durust::call_activity!(value(number(1))),
        ])
        .await?
        .value
    } else {
        durust::select! {
            a = durust::call_activity!(value(number(2048))) => { a? }
            b = durust::call_activity!(value(number(1))) => { b? }
        }
    };
    durust::signal::<String>("resume").await?;
    Ok(selected)
}

#[durust::workflow(name = "review.join", version = 1)]
async fn two_failures(input: Input) -> Result<String> {
    let error = if input.n == 1 {
        durust::join_all([
            durust::call_activity!(value(number(1))),
            durust::call_activity!(value(number(2))),
        ])
        .await
        .unwrap_err()
    } else {
        durust::join!(
            durust::call_activity!(value(number(1))),
            durust::call_activity!(value(number(2)))
        )
        .await
        .unwrap_err()
    };
    let kind = error.durable_failure().error_type;
    durust::side_effect(kind.clone(), || 0u32).await?;
    durust::signal::<String>("resume").await?;
    Ok(kind)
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
        failure: DurableFailure::non_retryable(
            format!("failed-{}", t.task.command_id.seq.0),
            "error",
        ),
        claim: t.claim,
    })
    .await
    .unwrap();
}

async fn probe_select<B: DurableBackend>(b: B, dynamic: u64, both: bool, chunk: usize) {
    let client = Client::new(b.clone());
    let run = client
        .start_workflow::<race>("test", "default", number(dynamic))
        .await
        .unwrap();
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
    client
        .signal_workflow("test", "resume", "one", "ok")
        .await
        .unwrap();
    let replay = worker(&b, chunk).run_workflow_once().await;
    assert_eq!(win, Some(0));
    assert!(replay.unwrap());
    let h = history(&b, &run).await;
    let HistoryEventData::WorkflowCompleted { result } = &h.last().unwrap().data else {
        panic!("{h:?}")
    };
    assert_eq!(decode_payload::<String>(result).unwrap().len(), 2048);
}

#[test]
fn select_blob() {
    block_on(async {
        for threshold in [4096, 64] {
            for both in [false, true] {
                for chunk in [256, 1] {
                    for dynamic in 0..2 {
                        probe_select(
                            MemoryBackend::with_payload_storage(
                                PayloadStorageConfig::new().inline_threshold_bytes(threshold),
                            ),
                            dynamic,
                            both,
                            chunk,
                        )
                        .await;
                    }
                }
            }
        }
    });
}

async fn probe_join<B: DurableBackend>(b: B, dynamic: u64, chunk: usize) {
    let client = Client::new(b.clone());
    let run = client
        .start_workflow::<two_failures>("test", "default", number(dynamic))
        .await
        .unwrap();
    let mut w = worker(&b, chunk);
    assert!(w.run_workflow_once().await.unwrap());
    let t1 = take(&b).await;
    let t2 = take(&b).await;
    assert_eq!(t1.task.command_id.seq.0, 1);
    fail(&b, t2).await;
    assert!(w.run_workflow_once().await.unwrap());
    fail(&b, t1).await;
    drop(w);
    client
        .signal_workflow("test", "resume", "two", "ok")
        .await
        .unwrap();
    let replay = worker(&b, chunk).run_workflow_once().await;
    assert!(replay.unwrap());
    let h = history(&b, &run).await;
    let HistoryEventData::WorkflowCompleted { result } = &h.last().unwrap().data else {
        panic!("{h:?}")
    };
    assert_eq!(decode_payload::<String>(result).unwrap(), "failed-2");
}

#[test]
fn join_error() {
    block_on(async {
        for chunk in [256, 1] {
            for dynamic in 0..2 {
                probe_join(MemoryBackend::new(), dynamic, chunk).await;
            }
        }
    });
}

async fn probe_inbox<B: DurableBackend>(b: B) {
    let c = Client::new(b.clone());
    let run = c
        .start_workflow::<inbox>("test", "default", number(0))
        .await
        .unwrap();
    c.signal_workflow("test", "a", "sa", "alpha").await.unwrap();
    c.signal_workflow("test", "b", "sb", "beta").await.unwrap();
    worker(&b, 256).run_until_idle().await.unwrap();
    let h = history(&b, &run).await;
    assert_eq!(
        h.iter().map(|e| e.event_type()).collect::<Vec<_>>(),
        vec![
            HistoryEventType::WorkflowStarted,
            HistoryEventType::SignalConsumed,
            HistoryEventType::SelectWinner,
            HistoryEventType::SignalConsumed,
            HistoryEventType::WorkflowCompleted
        ]
    );
    assert!(
        b.read_signal_inbox(ReadSignalInboxRequest {
            run_id: run,
            signal_name: SignalName::new("b")
        })
        .await
        .unwrap()
        .is_none()
    );
}

#[test]
fn losing_signal() {
    block_on(async {
        probe_inbox(MemoryBackend::new()).await;
        let dir = tempfile::tempdir().unwrap();
        probe_inbox(SqliteBackend::open(dir.path().join("inbox.db")).unwrap()).await;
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
        let run = c
            .start_workflow::<old_signal>("test", "default", number(0))
            .await
            .unwrap();
        c.signal_workflow("test", "first", "one", "first")
            .await
            .unwrap();
        Worker::builder(b.clone())
            .register_workflow(old_signal)
            .build()
            .run_workflow_once()
            .await
            .unwrap();
        c.signal_workflow("test", "second", "two", "second")
            .await
            .unwrap();
        let result = Worker::builder(b.clone())
            .register_workflow(new_signal)
            .build()
            .run_workflow_once()
            .await;
        assert!(matches!(result, Err(Error::Nondeterminism(m)) if m.contains("SignalConsumed")));
        assert_eq!(
            history(&b, &run)
                .await
                .iter()
                .map(|e| e.event_type())
                .collect::<Vec<_>>(),
            vec![
                HistoryEventType::WorkflowStarted,
                HistoryEventType::SignalConsumed,
            ]
        );
    });
}

#[test]
fn child_options_have_distinct_field_boundaries() {
    let fingerprint = |id, queue| {
        child_workflow_fingerprint(
            inbox::workflow_type(),
            WorkflowId::new(id),
            "same".into(),
            TaskQueue::new(queue),
            ParentClosePolicy::Cancel,
        )
    };
    assert_ne!(
        fingerprint("x:task_queue=y", "z"),
        fingerprint("x", "y:task_queue=z")
    );
    let map = |name: &str, prefix: &str| {
        child_workflow_map_fingerprint(
            inbox::workflow_type(),
            "same".into(),
            name.into(),
            prefix.into(),
            2,
            TaskQueue::default(),
            ParentClosePolicy::Cancel,
            ChildWorkflowMapFailureMode::FailFast,
        )
    };
    assert_ne!(map("x:prefix=y", "z"), map("x", "y:prefix=z"));
}

#[allow(unused_braces)]
#[durust::workflow(name = "review.handoff", version = 1)]
async fn portable(input: Input) -> Result<String> {
    let first = if input.n == 0 {
        durust::select! {
            a = durust::signal::<String>("a") => { a? }
            b = durust::signal::<String>("b") => { b? }
        }
    } else {
        durust::select_all([durust::signal::<String>("a"), durust::signal::<String>("b")])
            .await?
            .value
    };
    let echoed = durust::call_activity!(value(number(3)))
        .task_queue("echo")
        .retry(
            RetryPolicy::exponential()
                .backoff_coefficient(1.5)
                .non_retryable_error_types(["stop"]),
        )
        .timeout(Duration::from_secs(30))
        .heartbeat_timeout(Duration::from_secs(10))
        .await?;
    let items = (1..=3)
        .map(|n| encode_payload(&number(n)))
        .collect::<Result<Vec<_>>>()?;
    let handle = durust::activity_map(value)
        .input_manifest(encode_activity_map_input_manifest(items, 2)?)
        .task_queue("echo")
        .result_manifest("echoes")
        .max_in_flight(2)
        .spawn()
        .await?;
    let refs = decode_activity_map_result_refs(&handle.result_manifest().await?)?;
    let values = refs
        .iter()
        .map(decode_payload::<String>)
        .collect::<Result<Vec<_>>>()?
        .join(",");
    durust::sleep(Duration::ZERO).await?;
    let second = durust::signal::<String>("b").await?;
    Ok(format!("{first}/{echoed}/{values}/{second}"))
}

async fn handoff_case<B, F, Fut>(
    open: F,
    store: &str,
    codec: CodecId,
    dynamic: u64,
    rust_first: bool,
) where
    B: DurableBackend,
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = B>,
{
    let run = {
        let c = Client::new(open().await);
        let run = c
            .start_workflow::<portable>("inbox", "default", number(dynamic))
            .await
            .unwrap();
        c.signal_workflow("inbox", "a", "sa", "alpha")
            .await
            .unwrap();
        run
    };
    for writing in [true, false] {
        if !writing {
            let b = open().await;
            let h = history(&b, &run).await;
            assert!(
                matches!(h.last().unwrap().data, HistoryEventData::TimerStarted(_)),
                "{h:?}"
            );
            assert_eq!(worker(&b, 1).run_timers_once().await.unwrap(), 1);
            Client::new(b)
                .signal_workflow("inbox", "b", "sb", "beta")
                .await
                .unwrap();
        }
        if writing == rust_first {
            let mut w = Worker::builder(open().await)
                .register_workflow(portable)
                .register_activity(value)
                .activity_task_queue("echo")
                .history_chunk_events(1)
                .build();
            assert!(w.run_workflow_once().await.unwrap());
            if writing {
                assert!(w.run_activity_once().await.unwrap());
                assert!(w.run_workflow_once().await.unwrap());
                for _ in 0..3 {
                    assert!(w.run_activity_once().await.unwrap());
                }
                assert!(w.run_workflow_once().await.unwrap());
            }
        } else {
            let status = std::process::Command::new("node")
                .arg("tests/fixtures/worker-handoff.mjs")
                .arg(store)
                .arg(format!("{codec:?}"))
                .arg(if writing { "write" } else { "read" })
                .status()
                .unwrap();
            assert!(status.success());
        }
    }
    let h = history(&open().await, &run).await;
    let HistoryEventData::WorkflowCompleted { result } = &h.last().unwrap().data else {
        panic!("{h:?}")
    };
    assert_eq!(
        decode_payload::<String>(result).unwrap(),
        "alpha/xxx/x,xx,xxx/beta"
    );
    assert_eq!(result.codec(), codec);
    assert_eq!(
        h.iter()
            .filter(|e| matches!(e.data, HistoryEventData::ActivityScheduled(_)))
            .count(),
        1
    );
}

#[ignore = "requires built TypeScript packages and native modules"]
#[test]
fn sqlite_worker_handoff() {
    block_on(async {
        for codec in [CodecId::MessagePack, CodecId::Json] {
            for dynamic in [0, 1] {
                for rust_first in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let path = dir.path().join("handoff.db");
                    handoff_case(
                        || async {
                            SqliteBackend::open_with_payload_storage(
                                &path,
                                PayloadStorageConfig::new().codec(codec),
                            )
                            .unwrap()
                        },
                        path.to_str().unwrap(),
                        codec,
                        dynamic,
                        rust_first,
                    )
                    .await;
                    let db = rusqlite::Connection::open(&path).unwrap();
                    assert_eq!(
                        db.query_row("select count(*) from active_waits", [], |r| r
                            .get::<_, i64>(0))
                            .unwrap(),
                        0
                    );
                }
            }
        }
    });
}

#[cfg(feature = "postgres")]
#[ignore = "requires Postgres, built TypeScript packages and native modules"]
#[test]
fn postgres_worker_handoff() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let url = std::env::var("DURUST_POSTGRES_URL").unwrap();
            for codec in [CodecId::MessagePack, CodecId::Json] {
                for dynamic in [0, 1] {
                    for rust_first in [false, true] {
                        let schema = format!(
                            "handoff_{}_{dynamic}_{}_{rust_first}",
                            std::process::id(),
                            codec == CodecId::Json
                        );
                        let open = || async {
                            PostgresBackend::connect_with_config(
                                PostgresBackendConfig::new(url.clone())
                                    .schema(schema.clone())
                                    .payload_storage(PayloadStorageConfig::new().codec(codec)),
                            )
                            .await
                            .unwrap()
                        };
                        handoff_case(open, &schema, codec, dynamic, rust_first).await;
                        open().await.drop_schema().await.unwrap();
                    }
                }
            }
        });
}
