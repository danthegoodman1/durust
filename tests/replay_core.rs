use durust::provider::{
    ClaimActivityOptions, ClaimWorkflowTaskOptions, CompleteActivityRequest, DurableBackend,
    HistoryEventData, HistoryEventType,
};
use durust::{
    ActivityName, BoxSelectBranch, Client, DurableBranchExt, EventId, MemoryBackend, Namespace,
    PayloadRef, PayloadStorageConfig, SqliteBackend, TaskQueue, Worker, WorkerId, WorkflowType,
};
#[cfg(feature = "postgres")]
use durust::{PostgresBackend, PostgresBackendConfig};
use futures::executor::block_on;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(feature = "postgres")]
use std::time::{SystemTime, UNIX_EPOCH};

static FLAKY_ATTEMPTS: Mutex<u32> = Mutex::new(0);
static SIDE_EFFECT_COUNTER: Mutex<u64> = Mutex::new(0);
static PANICKING_ACTIVITY_ATTEMPTS: Mutex<u32> = Mutex::new(0);

/// The URL of the Postgres test database, or `None` when this run is not
/// expected to have one.
///
/// Every Postgres test here is environment-gated, and libtest **captures**
/// `eprintln!` on a passing test, so with `DURUST_POSTGRES_URL` unset the whole
/// Postgres suite reports `ok` and its skip notices are invisible unless the
/// run also passes `--nocapture`. That is how these tests ran vacuously in CI.
///
/// `DURUST_REQUIRE_POSTGRES` closes the hole: when it is set, a missing URL is
/// a panic instead of a skip, so a run that is *supposed* to exercise Postgres
/// fails loudly if the database or the variable goes away. CI sets it next to
/// its service container; a developer with no database leaves it unset and
/// still gets the skip.
#[cfg(feature = "postgres")]
fn postgres_url_or_skip(what: &str) -> Option<String> {
    if let Ok(url) = std::env::var("DURUST_POSTGRES_URL")
        && !url.trim().is_empty()
    {
        return Some(url);
    }
    assert!(
        !postgres_is_required(),
        "DURUST_REQUIRE_POSTGRES is set, so `{what}` must run, \
         but DURUST_POSTGRES_URL is unset or empty"
    );
    eprintln!("skipping {what}; set DURUST_POSTGRES_URL");
    None
}

/// `DURUST_REQUIRE_POSTGRES` is on for any value except empty, `0` and
/// `false`, so `=1` reads the obvious way and `=0` is a usable off switch.
#[cfg(feature = "postgres")]
fn postgres_is_required() -> bool {
    match std::env::var("DURUST_REQUIRE_POSTGRES") {
        Ok(value) => {
            let value = value.trim();
            !(value.is_empty() || value == "0" || value.eq_ignore_ascii_case("false"))
        }
        Err(_) => false,
    }
}

#[cfg(feature = "postgres")]
fn postgres_test_schema(prefix: &str) -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    format!("durust_{prefix}_{}_{}", std::process::id(), millis)
}

#[cfg(feature = "postgres")]
async fn drop_postgres_schema(database_url: &str, schema: &str) {
    let (client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&format!(
            "drop schema if exists {} cascade",
            quote_postgres_identifier(schema)
        ))
        .await
        .unwrap();
    connection.abort();
}

#[cfg(feature = "postgres")]
fn quote_postgres_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[cfg(feature = "postgres")]
fn block_on_tokio<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct NumberInput {
    value: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct UnitInput {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ValuesInput {
    values: Vec<u64>,
}

fn number(value: u64) -> NumberInput {
    NumberInput { value }
}

fn unit() -> UnitInput {
    UnitInput {}
}

fn values(values: Vec<u64>) -> ValuesInput {
    ValuesInput { values }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct QueryView {
    status: String,
    value: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ContinueInput {
    remaining: u32,
    total: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct LargePayload {
    bytes: Vec<u8>,
}

#[durust::activity(name = "tests.double")]
async fn double(input: NumberInput) -> durust::Result<u64> {
    Ok(input.value * 2)
}

#[durust::activity(name = "tests.map-double")]
async fn map_double(input: NumberInput) -> durust::Result<u64> {
    Ok(input.value * 2)
}

#[durust::activity(name = "tests.fail")]
async fn fail_activity(_: UnitInput) -> durust::Result<u64> {
    Err(durust::Error::Backend("boom".to_owned()))
}

#[durust::activity(name = "tests.non-retryable")]
async fn non_retryable_activity(_: UnitInput) -> durust::Result<u64> {
    Err(durust::Error::non_retryable(
        "tests.validation",
        "validation failed",
    ))
}

// Panics on every attempt. The panic sits in a branch so the handler body is
// not `!`-typed, matching how a real bug reaches this state.
#[durust::activity(name = "tests.panicking")]
async fn panicking_activity(input: NumberInput) -> durust::Result<u64> {
    *PANICKING_ACTIVITY_ATTEMPTS.lock().unwrap() += 1;
    if input.value == 0 {
        panic!("activity panicked on purpose");
    }
    Ok(input.value)
}

#[durust::activity(name = "tests.flaky")]
async fn flaky_activity(_: UnitInput) -> durust::Result<u64> {
    let mut attempts = FLAKY_ATTEMPTS.lock().unwrap();
    *attempts += 1;
    if *attempts == 1 {
        Err(durust::Error::Backend("transient".to_owned()))
    } else {
        Ok(7)
    }
}

#[durust::activity(name = "tests.heartbeat")]
async fn heartbeat_activity_test(input: NumberInput) -> durust::Result<u64> {
    durust::heartbeat_activity().await?;
    durust::heartbeat_activity().await?;
    Ok(input.value * 2)
}

#[durust::activity(name = "tests.large-payload-result")]
async fn large_payload_result(_: UnitInput) -> durust::Result<LargePayload> {
    Ok(LargePayload {
        bytes: vec![7; 64 * 1024],
    })
}

#[durust::activity(name = "tests.map-large-result")]
async fn map_large_result(input: NumberInput) -> durust::Result<String> {
    Ok(format!("{}:", input.value).repeat(2048))
}

#[durust::activity(name = "tests.version-a")]
async fn version_activity_a(_: UnitInput) -> durust::Result<String> {
    Ok("a".to_owned())
}

#[durust::activity(name = "tests.version-b")]
async fn version_activity_b(_: UnitInput) -> durust::Result<String> {
    Ok("b".to_owned())
}

#[durust::workflow(name = "tests.double-plus-one", version = 1)]
async fn double_plus_one(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let doubled = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .await?;
    Ok(doubled + 1)
}

#[durust::workflow(name = "tests.version-branch", version = 1)]
async fn version_original(_: UnitInput) -> durust::Result<String> {
    durust::call_activity!(version_activity_a(UnitInput {}))
        .task_queue("activities")
        .await
}

#[durust::workflow(name = "tests.version-branch", version = 1)]
async fn version_patched(_: UnitInput) -> durust::Result<String> {
    if durust::patched("replace-a-with-b").await? {
        durust::call_activity!(version_activity_b(UnitInput {}))
            .task_queue("activities")
            .await
    } else {
        durust::call_activity!(version_activity_a(UnitInput {}))
            .task_queue("activities")
            .await
    }
}

#[durust::workflow(name = "tests.version-branch", version = 1)]
async fn version_min_two(_: UnitInput) -> durust::Result<String> {
    let _ = durust::get_version("replace-a-with-b", 2, 2).await?;
    durust::call_activity!(version_activity_b(UnitInput {}))
        .task_queue("activities")
        .await
}

// One change id consulted twice, on either side of a task boundary. Each call
// records its own marker, so the history carries two `VersionMarker`s for
// `repeat`, which is what the TypeScript runtime commits for the same program.
#[durust::workflow(name = "tests.version-repeated", version = 1)]
async fn version_repeated(input: NumberInput) -> durust::Result<u64> {
    let first = durust::patched("repeat").await?;
    let doubled = durust::call_activity!(double(NumberInput { value: input.value }))
        .task_queue("activities")
        .await?;
    let second = durust::patched("repeat").await?;
    Ok(doubled + u64::from(first) + u64::from(second))
}

#[durust::workflow(name = "tests.version-branch", version = 1)]
async fn version_deprecated(_: UnitInput) -> durust::Result<String> {
    durust::deprecate_patch("replace-a-with-b").await?;
    durust::call_activity!(version_activity_b(UnitInput {}))
        .task_queue("activities")
        .await
}

#[durust::workflow(name = "tests.version-branch", version = 1)]
async fn version_removed(_: UnitInput) -> durust::Result<String> {
    durust::call_activity!(version_activity_b(UnitInput {}))
        .task_queue("activities")
        .await
}

#[durust::workflow(name = "tests.child-double", version = 1)]
async fn child_double_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    Ok(input * 2)
}

#[durust::workflow(name = "tests.child-triple", version = 1)]
async fn child_triple_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    Ok(input * 3)
}

#[durust::workflow(name = "tests.child-spawn-wait", version = 1)]
async fn child_spawn_wait_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/child-spawn-wait/{input}"))
        .spawn()
        .await?;
    child.result().await
}

#[cfg(feature = "postgres")]
#[durust::workflow(name = "tests.postgres-inline-child-signal-timer", version = 1)]
async fn postgres_inline_child_signal_timer(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/postgres-inline-child-signal-timer/{input}"))
        .spawn()
        .await?;
    let child_value = child.result().await?;
    let signal_value = durust::signal::<String>("ready").await?;
    durust::sleep(Duration::ZERO).await?;
    Ok(format!("{child_value}:{signal_value}"))
}

#[durust::workflow(name = "tests.child-spawn-abandon", version = 1)]
async fn child_spawn_abandon_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/child-spawn-abandon/{input}"))
        .parent_close_policy(durust::provider::ParentClosePolicy::Abandon)
        .spawn()
        .await?;
    Ok(child.run_id().0.clone())
}

#[durust::workflow(name = "tests.child-spawn-cancel", version = 1)]
async fn child_spawn_cancel_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/child-spawn-cancel/{input}"))
        .parent_close_policy(durust::provider::ParentClosePolicy::Cancel)
        .spawn()
        .await?;
    Ok(child.run_id().0.clone())
}

#[durust::workflow(name = "tests.select-child-result", version = 1)]
async fn select_child_result_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/select-child-result/{input}"))
        .spawn()
        .await?;
    let outcome = durust::select! {
        result = child.result() => {
            format!("child:{}", result?)
        }
        timer = durust::sleep(Duration::from_secs(60)) => {
            timer?;
            "timer".to_owned()
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-timer-before-child-result", version = 1)]
async fn select_timer_before_child_result_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let child = durust::child!(child_double_workflow(number(input)))
        .workflow_id(format!("wf/select-timer-before-child-result/{input}"))
        .parent_close_policy(durust::provider::ParentClosePolicy::Abandon)
        .spawn()
        .await?;
    let outcome = durust::select! {
        result = child.result() => {
            format!("child:{}", result?)
        }
        timer = durust::sleep(Duration::ZERO) => {
            timer?;
            format!("timer:{}", child.run_id().0)
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.activity-spawn-await-later", version = 1)]
async fn activity_spawn_await_later_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let first = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    let _second = durust::call_activity!(double(NumberInput { value: input + 1 }))
        .task_queue("activities")
        .spawn()
        .await?;
    first.result().await
}

const HELD_HANDLE_TEST_SLEEPS: u64 = 3;

#[durust::workflow(name = "tests.held-handle-sleeps", version = 1)]
async fn held_handle_sleeps_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let handle = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    for _ in 0..HELD_HANDLE_TEST_SLEEPS {
        durust::sleep(Duration::ZERO).await?;
    }
    handle.result().await
}

#[durust::workflow(name = "tests.timer-count-change", version = 1)]
async fn two_timers_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::sleep(Duration::from_millis(1)).await?;
    durust::sleep(Duration::from_millis(1)).await?;
    Ok(2)
}

#[durust::workflow(name = "tests.timer-count-change", version = 1)]
async fn one_timer_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::sleep(Duration::from_millis(1)).await?;
    Ok(1)
}

#[durust::workflow(name = "tests.timer-count-change", version = 1)]
async fn signal_instead_of_second_timer(_: UnitInput) -> durust::Result<u64> {
    durust::sleep(Duration::from_millis(1)).await?;
    durust::signal::<String>("inserted").await?;
    Ok(1)
}

#[durust::workflow(name = "tests.sleep-before-large-activity-result", version = 1)]
async fn sleep_before_large_activity_result(_: UnitInput) -> durust::Result<usize> {
    let handle = durust::call_activity!(large_payload_result(UnitInput {}))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let payload = handle.result().await?;
    Ok(payload.bytes.len())
}

#[durust::workflow(name = "tests.side-effect-then-sleep", version = 1)]
async fn side_effect_then_sleep_workflow(_: UnitInput) -> durust::Result<String> {
    let value = durust::side_effect("make-id", || {
        let mut counter = SIDE_EFFECT_COUNTER.lock().unwrap();
        *counter += 1;
        format!("side-effect-{}", *counter)
    })
    .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    Ok(value)
}

#[durust::workflow(name = "tests.oversized-side-effect", version = 1)]
async fn oversized_side_effect_workflow(_: UnitInput) -> durust::Result<()> {
    let _: String = durust::side_effect("too-large", || {
        "x".repeat(durust::MAX_SIDE_EFFECT_PAYLOAD_BYTES + 1)
    })
    .await?;
    Ok(())
}

// Emits a side-effect marker, an activity schedule, and a timer wait, then
// panics. Every one of those commands is still uncommitted in the runtime
// context when the panic unwinds, so none of them may reach history.
#[durust::workflow(name = "tests.commands-then-panic", version = 1)]
async fn commands_then_panic_workflow(input: NumberInput) -> durust::Result<u64> {
    let tag: u64 = durust::side_effect("pre-panic-marker", || 7).await?;
    let _handle = durust::call_activity!(double(NumberInput { value: tag }))
        .task_queue("activities")
        .spawn()
        .await?;
    if input.value == 0 {
        panic!("workflow panicked after emitting commands");
    }
    Ok(tag)
}

// The re-entrancy regression: a durable API called from inside a `side_effect`
// closure. `with_context` parks a borrow sentinel for the duration of the
// closure, so the nested `patched` panics instead of allocating the next
// command seq and pushing its `VersionMarker` ahead of the outer
// `SideEffectMarker`.
#[durust::workflow(name = "tests.durable-api-inside-side-effect", version = 1)]
async fn durable_api_inside_side_effect_workflow(_: UnitInput) -> durust::Result<bool> {
    let flag: bool = durust::side_effect("nested-durable-call", || {
        drop(durust::patched("nested-change"));
        false
    })
    .await?;
    Ok(flag)
}

#[durust::workflow(name = "tests.panicking-activity", version = 1)]
async fn panicking_activity_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::call_activity!(panicking_activity(number(0)))
        .task_queue("activities")
        .retry(durust::RetryPolicy::none().max_attempts(2))
        .await
}

#[durust::workflow(name = "tests.select-all-activity-handles", version = 1)]
async fn select_all_activity_handles_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let mut branches = Vec::new();
    for offset in 0..3_u64 {
        let handle = durust::call_activity!(double(NumberInput {
            value: input + offset,
        }))
        .task_queue("activities")
        .spawn()
        .await?;
        branches.push(handle.result().boxed());
    }
    let winner = durust::select_all(branches).await?;
    Ok(format!("{}:{}", winner.branch_index, winner.value))
}

#[durust::workflow(name = "tests.select-all-mixed-branches", version = 1)]
async fn select_all_mixed_branches_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let activity = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    let child = durust::child!(child_double_workflow(number(input + 10)))
        .workflow_id(format!("wf/select-all-mixed-child/{input}"))
        .parent_close_policy(durust::provider::ParentClosePolicy::Abandon)
        .spawn()
        .await?;

    let branches: Vec<BoxSelectBranch<String>> = vec![
        activity
            .result()
            .map_ok(|value| format!("activity:{value}"))
            .boxed(),
        child
            .result()
            .map_ok(|value| format!("child:{value}"))
            .boxed(),
        durust::sleep(Duration::ZERO)
            .map_ok(|_| "timer".to_owned())
            .boxed(),
    ];
    let winner = durust::select_all(branches).await?;
    Ok(format!("{}:{}", winner.branch_index, winner.value))
}

#[durust::workflow(name = "tests.join-all-activity-handles", version = 1)]
async fn join_all_activity_handles_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let mut branches = Vec::new();
    for offset in 0..3_u64 {
        let handle = durust::call_activity!(double(NumberInput {
            value: input + offset,
        }))
        .task_queue("activities")
        .spawn()
        .await?;
        branches.push(handle.result());
    }
    let results = durust::join_all(branches).await?;
    Ok(results
        .into_iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(","))
}

#[durust::workflow(name = "tests.join-all-mixed-branches", version = 1)]
async fn join_all_mixed_branches_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let activity = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    let branches: Vec<BoxSelectBranch<String>> = vec![
        activity
            .result()
            .map_ok(|value| format!("activity:{value}"))
            .boxed(),
        durust::sleep(Duration::ZERO)
            .map_ok(|_| "timer".to_owned())
            .boxed(),
    ];
    let results = durust::join_all(branches).await?;
    Ok(results.join("|"))
}

#[durust::workflow(name = "tests.child-first-select-then-timer", version = 1)]
async fn child_first_select_then_timer_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let activity = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    let child = durust::child!(child_double_workflow(number(input + 10)))
        .workflow_id(format!("wf/child-first-select/{input}"))
        .spawn()
        .await?;
    let branches: Vec<BoxSelectBranch<String>> = vec![
        child
            .result()
            .map_ok(|value| format!("child:{value}"))
            .boxed(),
        activity
            .result()
            .map_ok(|value| format!("activity:{value}"))
            .boxed(),
    ];
    let winner = durust::select_all(branches).await?;
    durust::sleep(Duration::ZERO).await?;
    Ok(format!("{}:{}", winner.branch_index, winner.value))
}

#[durust::workflow(name = "tests.timer-first-select-then-timer", version = 1)]
async fn timer_first_select_then_timer_workflow(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let activity = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .spawn()
        .await?;
    let branches: Vec<BoxSelectBranch<String>> = vec![
        durust::sleep(Duration::ZERO)
            .map_ok(|_| "timer".to_owned())
            .boxed(),
        activity
            .result()
            .map_ok(|value| format!("activity:{value}"))
            .boxed(),
    ];
    let winner = durust::select_all(branches).await?;
    durust::sleep(Duration::ZERO).await?;
    Ok(format!("{}:{}", winner.branch_index, winner.value))
}

#[durust::workflow(name = "tests.join-two-activities", version = 1)]
async fn join_two_activities(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let (left, right) = durust::join!(
        durust::call_activity!(double(NumberInput { value: input })).task_queue("activities"),
        durust::call_activity!(double(NumberInput { value: input + 1 })).task_queue("activities"),
    )
    .await?;
    Ok(left + right)
}

#[durust::workflow(name = "tests.join-four-activities", version = 1)]
async fn join_four_activities(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let (first, second, third, fourth) = durust::join!(
        durust::call_activity!(double(NumberInput { value: input })).task_queue("activities"),
        durust::call_activity!(double(NumberInput { value: input + 1 })).task_queue("activities"),
        durust::call_activity!(double(NumberInput { value: input + 2 })).task_queue("activities"),
        durust::call_activity!(double(NumberInput { value: input + 3 })).task_queue("activities"),
    )
    .await?;
    Ok(first + second + third + fourth)
}

#[durust::workflow(name = "tests.sequential-two-activities", version = 1)]
async fn sequential_two_activities(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let first = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .await?;
    let second = durust::call_activity!(double(NumberInput { value: input + 1 }))
        .task_queue("activities")
        .await?;
    Ok(first + second)
}

#[durust::workflow(name = "tests.join-signal-timer", version = 1)]
async fn join_signal_timer(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let (signal, _) = durust::join!(
        durust::signal::<String>("ready"),
        durust::sleep(Duration::from_millis(input)),
    )
    .await?;
    Ok(signal)
}

#[durust::workflow(name = "tests.join-signal-timer-then-timer", version = 1)]
async fn join_signal_timer_then_timer(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let (signal, _) = durust::join!(
        durust::signal::<String>("ready"),
        durust::sleep(Duration::from_millis(input)),
    )
    .await?;
    durust::sleep(Duration::ZERO).await?;
    Ok(signal)
}

#[durust::workflow(name = "tests.select-signal-timer", version = 1)]
async fn select_signal_timer(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let outcome = durust::select! {
        signal = durust::signal::<String>("ready") => {
            format!("signal:{}", signal?)
        }
        timer = durust::sleep(Duration::from_millis(input)) => {
            timer?;
            "timer".to_owned()
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-activity-timer", version = 1)]
async fn select_activity_timer(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let outcome = durust::select! {
        activity = durust::call_activity!(double(NumberInput { value: input })).task_queue("activities") => {
            activity?
        }
        timer = durust::sleep(Duration::from_millis(10)) => {
            timer?;
            0
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-timer-before-activity", version = 1)]
async fn select_timer_before_activity(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let outcome = durust::select! {
        activity = durust::call_activity!(double(NumberInput { value: input })).task_queue("activities") => {
            format!("activity:{}", activity?)
        }
        timer = durust::sleep(Duration::from_millis(10)) => {
            timer?;
            "timer".to_owned()
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-same-tick-timers", version = 1)]
async fn select_same_tick_timers(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let outcome = durust::select! {
        left = durust::sleep(Duration::from_millis(input)) => {
            left?;
            "left".to_owned()
        }
        right = durust::sleep(Duration::from_millis(input)) => {
            right?;
            "right".to_owned()
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-fourth-signal", version = 1)]
async fn select_fourth_signal(_: UnitInput) -> durust::Result<String> {
    let outcome = durust::select! {
        first = durust::sleep(Duration::from_secs(1)) => {
            first?;
            "first".to_owned()
        }
        second = durust::sleep(Duration::from_secs(2)) => {
            second?;
            "second".to_owned()
        }
        third = durust::sleep(Duration::from_secs(3)) => {
            third?;
            "third".to_owned()
        }
        signal = durust::signal::<String>("ready") => {
            format!("signal:{}", signal?)
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-two-signals", version = 1)]
async fn select_two_signals(_: UnitInput) -> durust::Result<String> {
    let outcome = durust::select! {
        left = durust::signal::<String>("left") => {
            format!("left:{}", left?)
        }
        right = durust::signal::<String>("right") => {
            format!("right:{}", right?)
        }
    };
    Ok(outcome)
}

#[durust::workflow(name = "tests.select-reorder", version = 1)]
async fn select_then_wait(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let first = durust::select! {
        signal = durust::signal::<String>("ready") => {
            format!("signal:{}", signal?)
        }
        timer = durust::sleep(Duration::from_millis(input)) => {
            timer?;
            "timer".to_owned()
        }
    };
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{first}:{after}"))
}

// Structurally identical to `select_then_wait` (same branches, same order,
// same commands) but with renamed bind patterns, a differently-spelled future
// expression, and different variable names inside the branch bodies. The
// select digest hashes only the branch count, so replaying a history recorded
// by `select_then_wait` against this refactor must succeed.
#[durust::workflow(name = "tests.select-reorder", version = 1)]
async fn select_then_wait_reformatted(input: NumberInput) -> durust::Result<String> {
    let millis = input.value;
    let first = durust::select! {
        sig = durust::signal::<String>("ready") => {
            let payload = sig?;
            format!("signal:{payload}")
        }
        t = durust::sleep(core::time::Duration::from_millis(millis)) => {
            t?;
            String::from("timer")
        }
    };
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{first}:{after}"))
}

// Same name and same first two branches as `select_then_wait`, plus a third
// branch appended after them. The appended branch leaves the select command
// id and every previously recorded branch command at its original sequence,
// so the branch-count digest is the only validation that can catch the
// change.
#[durust::workflow(name = "tests.select-reorder", version = 1)]
async fn select_then_wait_extra_branch(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let first = durust::select! {
        signal = durust::signal::<String>("ready") => {
            format!("signal:{}", signal?)
        }
        timer = durust::sleep(Duration::from_millis(input)) => {
            timer?;
            "timer".to_owned()
        }
        extra = durust::signal::<String>("extra") => {
            format!("extra:{}", extra?)
        }
    };
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{first}:{after}"))
}

#[durust::workflow(name = "tests.select-reorder", version = 1)]
async fn select_then_wait_reordered(input: NumberInput) -> durust::Result<String> {
    let input = input.value;
    let first = durust::select! {
        timer = durust::sleep(Duration::from_millis(input)) => {
            timer?;
            "timer".to_owned()
        }
        signal = durust::signal::<String>("ready") => {
            format!("signal:{}", signal?)
        }
    };
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{first}:{after}"))
}

#[durust::workflow(name = "tests.failing-activity", version = 1)]
async fn failing_activity_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::call_activity!(fail_activity(UnitInput {})).await
}

#[durust::workflow(name = "tests.retry-activity", version = 1)]
async fn retry_activity_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::call_activity!(flaky_activity(UnitInput {}))
        .retry(durust::RetryPolicy::exponential().max_attempts(2))
        .await
}

#[durust::workflow(name = "tests.non-retryable-activity", version = 1)]
async fn non_retryable_activity_workflow(_: UnitInput) -> durust::Result<u64> {
    durust::call_activity!(non_retryable_activity(UnitInput {}))
        .retry(durust::RetryPolicy::exponential().max_attempts(5))
        .await
}

#[durust::workflow(name = "tests.timeout-activity", version = 1)]
async fn timeout_activity_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("activities")
        .timeout(Duration::from_millis(10))
        .await
}

#[durust::workflow(name = "tests.heartbeat-activity", version = 1)]
async fn heartbeat_activity_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::call_activity!(heartbeat_activity_test(NumberInput { value: input }))
        .task_queue("activities")
        .heartbeat_timeout(Duration::from_secs(30))
        .await
}

#[durust::workflow(name = "tests.double-plus-one", version = 1)]
async fn double_plus_one_changed(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    let doubled = durust::call_activity!(double(NumberInput { value: input + 1 }))
        .task_queue("activities")
        .await?;
    Ok(doubled + 1)
}

#[durust::workflow(name = "tests.default-activity-options", version = 1)]
async fn default_activity_options_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::set_default_activity_options(
        durust::ActivityOptions::new()
            .task_queue("preferred-activities")
            .retry(durust::RetryPolicy::exponential().max_attempts(5)),
    );
    durust::call_activity!(double(NumberInput { value: input })).await
}

#[durust::workflow(name = "tests.override-activity-options", version = 1)]
async fn override_activity_options_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::set_default_activity_options(
        durust::ActivityOptions::new()
            .task_queue("default-activities")
            .retry(durust::RetryPolicy::exponential().max_attempts(5)),
    );
    durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("override-activities")
        .retry(durust::RetryPolicy::none())
        .await
}

#[durust::workflow(name = "tests.cached-default-activity-options", version = 1)]
async fn cached_default_activity_options_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::set_default_activity_options(
        durust::ActivityOptions::new()
            .task_queue("sticky-activities")
            .retry(durust::RetryPolicy::exponential().max_attempts(7)),
    );
    let first = durust::call_activity!(double(NumberInput { value: input })).await?;
    durust::call_activity!(double(NumberInput { value: first })).await
}

#[durust::workflow(name = "tests.query-projection", version = 1, query_state = QueryView)]
async fn query_projection_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::publish(&QueryView {
        status: "started".to_owned(),
        value: input,
    })?;
    let signal = durust::signal::<String>("advance").await?;
    durust::publish(&QueryView {
        status: signal,
        value: input + 1,
    })?;
    Ok(input + 1)
}

#[durust::query(workflow = query_projection_workflow)]
fn query_status(view: &QueryView) -> String {
    view.status.clone()
}

#[durust::workflow(name = "tests.provider-json-codec", version = 1, query_state = QueryView)]
async fn provider_json_codec_workflow(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::publish(&QueryView {
        status: "started".to_owned(),
        value: input,
    })?;
    let doubled = durust::call_activity!(double(NumberInput { value: input }))
        .task_queue("json-activities")
        .await?;
    let signal = durust::signal::<String>("advance").await?;
    durust::publish(&QueryView {
        status: signal,
        value: doubled,
    })?;
    Ok(doubled + 1)
}

#[durust::workflow(name = "tests.continue-as-new", version = 1)]
async fn continue_as_new_workflow(input: ContinueInput) -> durust::Result<u64> {
    if input.remaining > 0 {
        return durust::continue_as_new(ContinueInput {
            remaining: input.remaining - 1,
            total: input.total + 1,
        });
    }
    Ok(input.total)
}

#[durust::workflow(name = "tests.continue-query", version = 1, query_state = QueryView)]
async fn continue_query_workflow(input: ContinueInput) -> durust::Result<u64> {
    if input.remaining > 0 {
        durust::publish(&QueryView {
            status: "continuing".to_owned(),
            value: input.total,
        })?;
        return durust::continue_as_new(ContinueInput {
            remaining: input.remaining - 1,
            total: input.total + 1,
        });
    }
    durust::publish(&QueryView {
        status: "done".to_owned(),
        value: input.total,
    })?;
    Ok(input.total)
}

#[durust::workflow(name = "tests.continued-child", version = 1)]
async fn continued_child_workflow(input: ContinueInput) -> durust::Result<u64> {
    if input.remaining > 0 {
        return durust::continue_as_new(ContinueInput {
            remaining: input.remaining - 1,
            total: input.total + 1,
        });
    }
    Ok(input.total)
}

#[durust::workflow(name = "tests.parent-waits-continued-child", version = 1)]
async fn parent_waits_continued_child(input: ContinueInput) -> durust::Result<u64> {
    let child = durust::child!(continued_child_workflow(input))
        .workflow_id("wf/continued-child")
        .spawn()
        .await?;
    child.result().await
}

#[durust::workflow(name = "tests.sleep-then-return", version = 1)]
async fn sleep_then_return(input: NumberInput) -> durust::Result<u64> {
    let input = input.value;
    durust::sleep(Duration::from_millis(input)).await?;
    Ok(input + 1)
}

#[durust::workflow(name = "tests.await-signal", version = 1)]
async fn await_signal(_: UnitInput) -> durust::Result<String> {
    durust::signal::<String>("ready").await
}

/// Builds an activity map without its input manifest, catches the rejection,
/// and then schedules an ordinary activity.
///
/// The rejected builder still allocates a command seq — the seq is allocated
/// before the per-kind work that fails — so the activity that follows is
/// recorded at seq 2, not seq 1. That is a property of every history already
/// committed, which is why it is pinned here rather than changed.
#[durust::workflow(name = "tests.rejected-builder-then-activity", version = 1)]
async fn rejected_builder_then_activity(input: NumberInput) -> durust::Result<u64> {
    let rejected = durust::activity_map(map_double)
        .task_queue("map-activities")
        .max_in_flight(2)
        .result_manifest("doubled")
        .spawn()
        .await;
    let doubled = durust::call_activity!(double(NumberInput { value: input.value }))
        .task_queue("activities")
        .await?;
    Ok(if rejected.is_err() { doubled } else { 0 })
}

/// Row 6G's user-reachable stall, driven through the ordinary DSL: an activity
/// map and a child-workflow map over `std::iter::empty()`. Both awaits used to
/// block forever, because nothing was materialized and so nothing could ever
/// reach the completion check.
#[durust::workflow(name = "tests.empty-map-manifests", version = 1)]
async fn empty_map_manifests(_: UnitInput) -> durust::Result<u64> {
    let mapped = durust::activity_map(map_double)
        .task_queue("map-activities")
        .input_manifest(durust::activity_map_manifest(std::iter::empty::<
            NumberInput,
        >())?)
        .max_in_flight(2)
        .result_manifest("doubled")
        .spawn()
        .await?;
    let result_refs =
        durust::provider::decode_activity_map_result_refs(&mapped.result_manifest().await?)?;
    let child_mapped = durust::child_workflow_map::<double_plus_one>()
        .task_queue("workflows")
        .workflow_id_prefix("wf/empty-map/item")
        .input_manifest(durust::child_workflow_map_manifest(std::iter::empty::<
            NumberInput,
        >())?)
        .max_in_flight(2)
        .result_manifest("child-doubled")
        .spawn()
        .await?;
    let outcomes = durust::provider::decode_child_workflow_map_outcomes(
        &child_mapped.result_manifest().await?,
    )?;
    Ok((result_refs.len() + outcomes.len()) as u64)
}

/// Both map builders with `max_in_flight(0)`, which the scheduling boundary
/// rejects instead of clamping to one, then an ordinary activity so the test
/// can see which command seq the rejections left behind.
#[durust::workflow(name = "tests.zero-bound-map-rejections", version = 1)]
async fn zero_bound_map_rejections(_: UnitInput) -> durust::Result<String> {
    let activity_map_error = durust::activity_map(map_double)
        .task_queue("map-activities")
        .input_manifest(durust::activity_map_manifest([NumberInput { value: 1 }])?)
        .max_in_flight(0)
        .result_manifest("doubled")
        .spawn()
        .await
        .expect_err("a zero activity-map bound must be rejected, not clamped");
    let child_map_error = durust::child_workflow_map::<double_plus_one>()
        .task_queue("workflows")
        .workflow_id_prefix("wf/zero-bound/item")
        .input_manifest(durust::child_workflow_map_manifest([NumberInput {
            value: 1,
        }])?)
        .max_in_flight(0)
        .result_manifest("child-doubled")
        .spawn()
        .await
        .expect_err("a zero child-map bound must be rejected, not clamped");
    let doubled = durust::call_activity!(double(NumberInput { value: 21 }))
        .task_queue("activities")
        .await?;
    Ok(format!(
        "{}|{}|{doubled}",
        rejection_shape(activity_map_error),
        rejection_shape(child_map_error)
    ))
}

/// Renders the structured failure rather than `Display`, so the test pins the
/// machine-readable `error_type` and the non-retryable flag a caller would
/// actually match on, not a rendering.
fn rejection_shape(err: durust::Error) -> String {
    match err {
        durust::Error::Application(failure) => format!(
            "{}/{}/{}",
            failure.error_type, failure.message, failure.non_retryable
        ),
        other => format!("unexpected error kind: {other:?}"),
    }
}

#[durust::workflow(name = "tests.activity-map-sum", version = 1)]
async fn activity_map_sum(input: ValuesInput) -> durust::Result<u64> {
    let input_manifest =
        durust::activity_map_manifest(input.values.into_iter().map(|value| NumberInput { value }))?;
    let mapped = durust::activity_map(map_double)
        .task_queue("map-activities")
        .input_manifest(input_manifest)
        .max_in_flight(2)
        .result_manifest("doubled")
        .spawn()
        .await?;
    let result_manifest = mapped.result_manifest().await?;
    let result_refs = durust::provider::decode_activity_map_result_refs(&result_manifest)?;
    result_refs.iter().try_fold(0_u64, |sum, payload| {
        Ok(sum + durust::decode_payload::<u64>(payload)?)
    })
}

#[durust::workflow(name = "tests.activity-map-large-results", version = 1)]
async fn activity_map_large_results(input: ValuesInput) -> durust::Result<u64> {
    let input_manifest =
        durust::activity_map_manifest(input.values.into_iter().map(|value| NumberInput { value }))?;
    let mapped = durust::activity_map(map_large_result)
        .task_queue("map-activities")
        .input_manifest(input_manifest)
        .max_in_flight(2)
        .result_manifest("large-results")
        .spawn()
        .await?;
    let result_manifest = mapped.result_manifest().await?;
    let result_refs = durust::provider::decode_activity_map_result_refs(&result_manifest)?;
    result_refs.iter().try_fold(0_u64, |total, payload| {
        Ok(total + durust::decode_payload::<String>(payload)?.len() as u64)
    })
}

macro_rules! child_workflow_map_sum_body {
    (
        $input:expr,
        $workflow:ty,
        $workflow_id_prefix:expr,
        $task_queue:expr,
        $max_in_flight:expr,
        $parent_close_policy:expr,
        $failure_mode:expr,
        $input_offset:expr $(,)?
    ) => {{
        let input_manifest =
            durust::child_workflow_map_manifest($input.into_iter().map(|value| NumberInput {
                value: value + $input_offset,
            }))?;
        let mapped = durust::child_workflow_map::<$workflow>()
            .task_queue($task_queue)
            .workflow_id_prefix($workflow_id_prefix)
            .input_manifest(input_manifest)
            .max_in_flight($max_in_flight)
            .result_manifest("child-doubled")
            .parent_close_policy($parent_close_policy)
            .failure_mode($failure_mode)
            .spawn()
            .await?;
        let result_manifest = mapped.result_manifest().await?;
        let result_refs =
            durust::provider::decode_child_workflow_map_success_refs(&result_manifest)?;
        result_refs.iter().try_fold(0_u64, |sum, payload| {
            Ok(sum + durust::decode_payload::<u64>(payload)?)
        })
    }};
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_child_type(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_triple_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_input_manifest(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        1,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_prefix(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/changed-item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_task_queue(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "other-workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_max_in_flight(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        3,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_parent_close_policy(
    input: ValuesInput,
) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Abandon,
        durust::provider::ChildWorkflowMapFailureMode::FailFast,
        0,
    )
}

#[durust::workflow(name = "tests.child-workflow-map-sum", version = 1)]
async fn child_workflow_map_sum_changed_failure_mode(input: ValuesInput) -> durust::Result<u64> {
    let input = input.values;
    child_workflow_map_sum_body!(
        input,
        child_double_workflow,
        "wf/child-workflow-map-sum/item",
        "workflows",
        2,
        durust::provider::ParentClosePolicy::Cancel,
        durust::provider::ChildWorkflowMapFailureMode::CollectAll,
        0,
    )
}

// The reproduced replay bug: after the spawned activity completes before the
// first timer fires, the replay chunk is [ActivityCompleted, TimerFired] and
// the second sleep must schedule past the unconsumed completion at the cursor.
#[durust::workflow(name = "tests.spawn-sleep-sleep", version = 1)]
async fn spawn_sleep_sleep_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    durust::sleep(Duration::from_secs(1)).await?;
    handle.result().await
}

#[durust::workflow(name = "tests.spawn-sleep-then-activity", version = 1)]
async fn spawn_sleep_then_activity_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let second = durust::call_activity!(double(NumberInput { value: value + 1 }))
        .task_queue("activities")
        .await?;
    let first = handle.result().await?;
    Ok(first + second)
}

#[durust::workflow(name = "tests.spawn-sleep-then-side-effect", version = 1)]
async fn spawn_sleep_then_side_effect_workflow(input: NumberInput) -> durust::Result<String> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let tag: String = durust::side_effect("post-sleep-tag", || "tagged".to_owned()).await?;
    let first = handle.result().await?;
    Ok(format!("{tag}:{first}"))
}

#[durust::workflow(name = "tests.spawn-sleep-then-version", version = 1)]
async fn spawn_sleep_then_version_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let version = durust::get_version("post-sleep-change", 1, 1).await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let first = handle.result().await?;
    Ok(first + version as u64)
}

#[durust::workflow(name = "tests.spawn-sleep-then-child", version = 1)]
async fn spawn_sleep_then_child_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let child = durust::child!(child_double_workflow(number(value + 1)))
        .workflow_id(format!("wf/spawn-sleep-then-child/{value}"))
        .spawn()
        .await?;
    let child_result = child.result().await?;
    let first = handle.result().await?;
    Ok(first + child_result)
}

#[durust::workflow(name = "tests.select-two-signals-then-signal", version = 1)]
async fn select_two_signals_then_signal_workflow(_: UnitInput) -> durust::Result<String> {
    let first = durust::select! {
        left = durust::signal::<String>("left") => {
            format!("left:{}", left?)
        }
        right = durust::signal::<String>("right") => {
            format!("right:{}", right?)
        }
    };
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{first}:{after}"))
}

#[durust::workflow(name = "tests.same-signal-twice", version = 1)]
async fn same_signal_twice_workflow(_: UnitInput) -> durust::Result<String> {
    let first = durust::signal::<String>("gate").await?;
    let second = durust::signal::<String>("gate").await?;
    Ok(format!("{first}:{second}"))
}

#[durust::workflow(name = "tests.wide-signal-race", version = 1)]
async fn wide_signal_race(_: UnitInput) -> durust::Result<(usize, u64, u64, u64)> {
    let branches = (0..97).map(|i| durust::signal::<u64>(format!("gate-{i}")));
    let winner = durust::select_all(branches).await?;
    let released = durust::signal::<u64>("gate-95").await?;
    let next = durust::signal::<u64>("gate-4").await?;
    Ok((winner.branch_index, winner.value, released, next))
}

#[durust::workflow(name = "tests.same-signal-join", version = 1)]
async fn same_signal_join_workflow(_: UnitInput) -> durust::Result<String> {
    let (first, second) = durust::join!(
        durust::signal::<String>("gate"),
        durust::signal::<String>("gate"),
    )
    .await?;
    Ok(format!("{first}:{second}"))
}

#[durust::workflow(name = "tests.signal-fingerprint", version = 1)]
async fn signal_gate_then_after_workflow(_: UnitInput) -> durust::Result<String> {
    let gate = durust::signal::<String>("gate").await?;
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{gate}:{after}"))
}

#[durust::workflow(name = "tests.signal-fingerprint", version = 1)]
async fn signal_door_then_after_workflow(_: UnitInput) -> durust::Result<String> {
    let door = durust::signal::<String>("door").await?;
    let after = durust::signal::<String>("after").await?;
    Ok(format!("{door}:{after}"))
}

#[durust::workflow(name = "tests.signal-fingerprint", version = 1)]
async fn catch_renamed_receive(_: UnitInput) -> durust::Result<String> {
    Ok(durust::signal::<String>("door").await.unwrap_or_default())
}

#[test]
fn simple_workflow_schedules_activity_and_completes_from_cache() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/simple", "workflows", number(20))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("worker-a")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[0].data,
            HistoryEventData::WorkflowStarted { .. }
        ));
        let HistoryEventData::ActivityScheduled(scheduled) = &history[1].data else {
            panic!("workflow did not schedule activity");
        };
        assert_eq!(scheduled.heartbeat_timeout, None);
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 41);
    });
}

// Exercises the concurrent/batched workflow-task fork. With prefetch and commit
// batching above one, `run_until_idle` drives `run_workflow_batch_once`, which
// claims, prepares, and batch-commits several runs' tasks together rather than
// taking the single-claim shortcut. Both callers now share one prepare/commit
// path, so this guards the previously untested batched fork against regressions.
#[test]
fn batched_workflow_tasks_commit_multiple_runs_together() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let mut run_ids = Vec::new();
        for index in 0..3u32 {
            let run_id = client
                .start_workflow::<double_plus_one>(
                    format!("wf/batch-{index}"),
                    "workflows",
                    number(20),
                )
                .await
                .unwrap();
            run_ids.push(run_id);
        }

        let mut worker = Worker::builder(backend.clone())
            .worker_id("batch-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .max_concurrent_workflow_tasks(4)
            .workflow_task_prefetch_limit(4)
            .workflow_task_commit_batch_size(4)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        // The first batch must claim, prepare, and commit all three runs' schedule
        // tasks together. The single-claim fallback (taken only when the effective
        // limit collapses to one) could commit at most one per call, so committing 3
        // here proves the batched fork actually ran.
        let scheduled = worker.run_workflow_batch_once().await.unwrap();
        assert_eq!(
            scheduled, 3,
            "all three schedule tasks should commit in one batch"
        );
        let stats = worker.run_until_idle().await.unwrap();
        // The first batch plus the three completion tasks account for every commit.
        assert_eq!(scheduled + stats.workflow_tasks, 6);

        for run_id in &run_ids {
            let history = stream_all(&backend, run_id).await;
            let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
            else {
                panic!("batched workflow run did not complete");
            };
            assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 41);
        }
    });
}

#[test]
fn replay_hydrates_large_activity_result_only_when_workflow_observes_it() {
    block_on(async {
        let inner = MemoryBackend::new();
        let blob_store = CountingBlobStore::default();
        let backend = durust::provider::PayloadBackend::with_payload_storage(
            inner.clone(),
            blob_store.clone(),
            durust::PayloadStorageConfig::new().inline_threshold_bytes(1024),
        );
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<sleep_before_large_activity_result>(
                "wf/lazy-large-activity-result",
                "workflows",
                unit(),
            )
            .await
            .unwrap();

        let mut worker = lazy_payload_worker(backend.clone(), "lazy-worker-a");
        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        assert_eq!(
            blob_store.get_count(),
            0,
            "activity completion upload should not read the blob"
        );

        let mut replay_before_timer = lazy_payload_worker(backend.clone(), "lazy-worker-b");
        assert!(replay_before_timer.run_workflow_once().await.unwrap());
        assert_eq!(
            blob_store.get_count(),
            0,
            "cold replay streamed the completed activity result but the workflow was still blocked on the timer"
        );

        inner.advance_time(Duration::from_secs(1));
        assert_eq!(replay_before_timer.run_timers_once().await.unwrap(), 1);

        let mut replay_after_timer = lazy_payload_worker(backend.clone(), "lazy-worker-c");
        assert!(replay_after_timer.run_workflow_once().await.unwrap());
        assert_eq!(
            blob_store.get_count(),
            1,
            "the activity result should hydrate exactly when handle.result() observes it"
        );

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[5].data else {
            panic!("workflow did not complete after timer and activity result");
        };
        assert_eq!(durust::decode_payload::<usize>(result).unwrap(), 64 * 1024);
    });
}

// Bug C pin: manifest levels offload independently, so an activity-map result
// manifest can have an inline root while its item results are blob refs. The
// pre-fix runtime short-circuited any inline payload past hydration, handing
// the workflow raw blob refs that fail decode; the manifest hydrator must run
// even for inline roots.
#[test]
fn inline_result_manifest_root_with_blob_item_results_hydrates_for_the_workflow() {
    block_on(async {
        let inner = MemoryBackend::new();
        let blob_store = CountingBlobStore::default();
        // Item results (~4 KiB) offload; pages and root hold compact refs and
        // stay inline under the 2 KiB threshold.
        let backend = durust::provider::PayloadBackend::with_payload_storage(
            inner.clone(),
            blob_store.clone(),
            durust::PayloadStorageConfig::new().inline_threshold_bytes(2048),
        );
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_map_large_results>(
                "wf/inline-root-blob-items",
                "workflows",
                values(vec![1, 2, 3]),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("inline-root-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .register_workflow(activity_map_large_results)
            .register_activity(map_large_result)
            .build();
        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.activity_tasks, 3);

        // Shape guard: the recorded manifest must actually be the Bug C shape
        // (inline root and pages, blob item results); otherwise this test
        // stops pinning the inline short-circuit.
        let raw_events = backend
            .stream_history_for_replay(durust::provider::StreamHistoryRequest {
                run_id: run_id.clone(),
                after_event_id: EventId::ZERO,
                up_to_event_id: EventId(1_000_000),
                max_events: 100,
                max_bytes: usize::MAX,
            })
            .await
            .unwrap()
            .events;
        let completed = raw_events
            .iter()
            .find_map(|event| match &event.data {
                HistoryEventData::ActivityMapCompleted(completed) => Some(completed),
                _ => None,
            })
            .expect("activity map completed event");
        assert!(
            matches!(completed.result_manifest, durust::PayloadRef::Inline { .. }),
            "result manifest root should be inline, got {:?}",
            completed.result_manifest
        );
        let manifest: durust::provider::ActivityMapResultManifest =
            durust::decode_payload(&completed.result_manifest).unwrap();
        for page in &manifest.pages {
            assert!(
                matches!(page, durust::PayloadRef::Inline { .. }),
                "manifest page should be inline, got {page:?}"
            );
            let page: durust::provider::ActivityMapResultPage =
                durust::decode_payload(page).unwrap();
            for result in &page.results {
                assert!(
                    matches!(result, durust::PayloadRef::Blob { uri, .. } if uri.starts_with("memory-blob://payload/")),
                    "item result should be an offloaded blob ref, got {result:?}"
                );
            }
        }

        // The workflow observed every blob-backed item result and summed the
        // decoded lengths: three single-digit values at "N:" x 2048.
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
        else {
            panic!("activity map workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 3 * 4096);
    });
}

// Perf pin: committing a ref that is already offloaded validates it with a
// cheap existence probe instead of downloading and re-hashing the blob.
#[test]
fn commit_validates_already_offloaded_refs_without_downloading() {
    block_on(async {
        let inner = MemoryBackend::new();
        let blob_store = CountingBlobStore::default();
        let backend = durust::provider::PayloadBackend::with_payload_storage(
            inner,
            blob_store.clone(),
            durust::PayloadStorageConfig::new().inline_threshold_bytes(1024),
        );
        let run_id = backend
            .start_workflow(durust::provider::StartWorkflowRequest {
                namespace: Namespace::default(),
                workflow_id: durust::WorkflowId::new("wf/offloaded-ref-commit"),
                workflow_type: WorkflowType::new("tests.double-plus-one", 1),
                task_queue: TaskQueue::new("workflows"),
                input: durust::encode_payload(&"x".repeat(8 * 1024)).unwrap(),
            })
            .await
            .unwrap()
            .run_id()
            .clone();
        let raw_events = backend
            .stream_history_for_replay(durust::provider::StreamHistoryRequest {
                run_id,
                after_event_id: EventId::ZERO,
                up_to_event_id: EventId(1),
                max_events: 100,
                max_bytes: usize::MAX,
            })
            .await
            .unwrap()
            .events;
        let HistoryEventData::WorkflowStarted { input, .. } = &raw_events[0].data else {
            panic!("expected workflow start event");
        };
        assert!(matches!(input, durust::PayloadRef::Blob { .. }));

        let claimed = backend
            .claim_workflow_task(
                WorkerId::new("offloaded-ref-committer"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap()
            .expect("workflow task");
        backend
            .commit_workflow_task(
                claimed.claim,
                durust::provider::WorkflowTaskCommit {
                    append_events: Vec::new(),
                    upsert_waits: Vec::new(),
                    schedule_activities: Vec::new(),
                    schedule_activity_maps: Vec::new(),
                    schedule_child_workflow_maps: Vec::new(),
                    start_child_workflows: Vec::new(),
                    consume_signals: Vec::new(),
                    delete_waits: Vec::new(),
                    cancel_commands: Vec::new(),
                    query_projection: Some(input.clone()),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            blob_store.get_count(),
            0,
            "commit must not download already-offloaded refs"
        );
        assert!(
            blob_store.exists_probe_count() >= 1,
            "commit should validate the offloaded ref with an existence probe"
        );
    });
}

// Perf pin: the scheduling commit carries each map input manifest twice (the
// history event and the operational task) but must rebuild and upload each
// distinct blob at most once.
#[test]
fn activity_map_schedule_commit_uploads_each_manifest_blob_once() {
    block_on(async {
        let inner = MemoryBackend::new();
        let blob_store = CountingBlobStore::default();
        let backend = durust::provider::PayloadBackend::with_payload_storage(
            inner,
            blob_store.clone(),
            durust::PayloadStorageConfig::new().inline_threshold_bytes(1),
        );
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_map_sum>(
                "wf/map-put-once",
                "workflows",
                values(vec![1, 2, 3]),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("map-put-once-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .register_workflow(activity_map_sum)
            .register_activity(map_double)
            .build();
        worker.run_until_idle().await.unwrap();

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
        else {
            panic!("activity map workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 12);
        assert_eq!(
            blob_store.max_puts_for_one_digest(),
            1,
            "each manifest item, page, and root must upload at most once"
        );
        assert!(blob_store.put_count() >= 5);
    });
}

#[test]
fn side_effect_replays_recorded_marker_without_rerunning_closure() {
    block_on(async {
        *SIDE_EFFECT_COUNTER.lock().unwrap() = 0;
        let backend = MemoryBackend::with_payload_storage(
            durust::PayloadStorageConfig::new().inline_threshold_bytes(1),
        );
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<side_effect_then_sleep_workflow>(
                "wf/side-effect-replay",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("side-effect-first")
            .workflow_task_queue("workflows")
            .register_workflow(side_effect_then_sleep_workflow)
            .build();

        assert!(first_worker.run_workflow_once().await.unwrap());
        assert_eq!(*SIDE_EFFECT_COUNTER.lock().unwrap(), 1);

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::SideEffectMarker(marker) = &history[1].data else {
            panic!("workflow did not record a side effect marker");
        };
        assert!(matches!(marker.value, durust::PayloadRef::Inline { .. }));
        assert_eq!(backend.payload_blob_count(), 0);

        backend.advance_time(Duration::from_secs(1));
        let mut recovered_worker = Worker::builder(backend.clone())
            .worker_id("side-effect-recovered")
            .workflow_task_queue("workflows")
            .register_workflow(side_effect_then_sleep_workflow)
            .build();
        assert_eq!(recovered_worker.run_timers_once().await.unwrap(), 1);
        assert!(recovered_worker.run_workflow_once().await.unwrap());
        assert_eq!(*SIDE_EFFECT_COUNTER.lock().unwrap(), 1);

        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("side effect workflow did not complete after replay");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "side-effect-1"
        );
    });
}

// An oversized side-effect payload is refused by the durable API, which is a
// workflow-code fault: the task fails without committing (no marker, no
// terminal event) and the run keeps its history for a fixed redeploy.
#[test]
fn oversized_side_effect_fails_the_task_without_committing() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<oversized_side_effect_workflow>(
                "wf/oversized-side-effect",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("oversized-side-effect-worker")
            .workflow_task_queue("workflows")
            .register_workflow(oversized_side_effect_workflow)
            .build();

        let err = worker.run_workflow_once().await.unwrap_err();
        assert!(
            matches!(&err, durust::Error::PayloadEncode(message) if message.contains("side effect payload")),
            "{err:?}"
        );
        assert_eq!(worker.metrics().workflow_tasks_faulted, 1);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .map(|event| event.data.event_type())
                .collect::<Vec<_>>(),
            vec![HistoryEventType::WorkflowStarted]
        );
    });
}

// No partial commit: a workflow that emits a side-effect marker, an activity
// schedule, and a timer wait and *then* panics must commit none of them. The
// caught panic returns before `prepare_workflow_poll` reads the context, so the
// whole in-progress attempt is dropped and history is byte-for-byte unchanged.
#[test]
fn panicking_workflow_commits_nothing_from_the_failed_attempt() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<commands_then_panic_workflow>(
                "wf/commands-then-panic",
                "workflows",
                number(0),
            )
            .await
            .unwrap();
        let before = stream_all(&backend, &run_id).await;
        let mut worker = Worker::builder(backend.clone())
            .worker_id("commands-then-panic-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(commands_then_panic_workflow)
            .register_activity(double)
            .build();

        let err = worker.run_workflow_once().await.unwrap_err();
        // `TaskPanic`, not `Nondeterminism`: routed identically (nothing
        // committed, claim released with the retry backoff) but distinguishable
        // from genuine history divergence, which needs a different operator
        // response than a workflow bug.
        let durust::Error::TaskPanic(message) = &err else {
            panic!("a workflow panic must fail the task, got {err:?}");
        };
        assert!(
            message.contains("workflow task panicked")
                && message.contains("workflow panicked after emitting commands"),
            "{message}"
        );

        // History is unchanged: no marker, no schedule, no terminal event.
        let after = stream_all(&backend, &run_id).await;
        assert_eq!(after, before);
        assert_eq!(after.len(), 1);
        assert!(matches!(
            after[0].data,
            HistoryEventData::WorkflowStarted { .. }
        ));
        // The activity the panicking attempt spawned was never scheduled, so
        // no worker can claim it.
        assert!(!worker.run_activity_once().await.unwrap());
        // The future is in an unknown state after the unwind, so the cache
        // must not hold it; the next attempt cold-replays from history.
        assert_eq!(worker.cached_workflow_count(), 0);
    });
}

// Phase 1 re-entrancy regression: a durable API called from inside a
// `side_effect` closure fails the task and records nothing. Before the
// `with_context` borrow guard this committed the out-of-order pair
// `[VersionMarker(seq N+1), SideEffectMarker(seq N)]`, which poisons replay of
// the side effect forever; before the workflow-poll `catch_unwind` the guard's
// panic killed `Worker::run` instead of failing the task.
#[test]
fn durable_api_inside_side_effect_fails_the_task_without_recording_markers() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<durable_api_inside_side_effect_workflow>(
                "wf/nested-durable-call",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let before = stream_all(&backend, &run_id).await;
        let mut worker = Worker::builder(backend.clone())
            .worker_id("nested-durable-call-worker")
            .workflow_task_queue("workflows")
            .register_workflow(durable_api_inside_side_effect_workflow)
            .build();

        let err = worker.run_workflow_once().await.unwrap_err();
        // The re-entrancy guard reports by panicking, so this arrives through
        // the workflow-poll `catch_unwind` as `TaskPanic`. Both contract
        // strings survive that reclassification.
        let durust::Error::TaskPanic(message) = &err else {
            panic!("a nested durable API call must fail the task, got {err:?}");
        };
        assert!(
            message.contains("workflow task panicked")
                && message.contains("durable APIs are not re-entrant"),
            "{message}"
        );

        let after = stream_all(&backend, &run_id).await;
        assert_eq!(after, before);
        assert_eq!(after.len(), 1);
        // Neither half of the out-of-order pair reached history.
        assert!(!after.iter().any(|event| matches!(
            event.data,
            HistoryEventData::VersionMarker(_) | HistoryEventData::SideEffectMarker(_)
        )));
        assert!(
            backend
                .workflow_change_versions(durust::provider::WorkflowChangeVersionsRequest {
                    namespace: Namespace::default(),
                    workflow_id: None,
                    run_id: Some(run_id),
                    change_id: Some("nested-change".to_owned()),
                })
                .await
                .unwrap()
                .records
                .is_empty()
        );
        assert_eq!(worker.cached_workflow_count(), 0);
    });
}

// A panicking activity fails that attempt with a retryable failure, so the
// stored retry policy decides the outcome: two attempts, then one terminal
// `ActivityFailed` carrying the panic message for the operator.
#[test]
fn panicking_activity_exhausts_its_retry_policy_and_records_the_panic_message() {
    block_on(async {
        *PANICKING_ACTIVITY_ATTEMPTS.lock().unwrap() = 0;
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<panicking_activity_workflow>(
                "wf/panicking-activity",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("panicking-activity-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(panicking_activity_workflow)
            .register_activity(panicking_activity)
            .build();

        worker.run_until_idle().await.unwrap();

        assert_eq!(
            *PANICKING_ACTIVITY_ATTEMPTS.lock().unwrap(),
            2,
            "the panic must consume exactly the policy's attempt budget"
        );
        let history = stream_all(&backend, &run_id).await;
        let failed = history
            .iter()
            .find_map(|event| match &event.data {
                HistoryEventData::ActivityFailed(failed) => Some(failed),
                _ => None,
            })
            .expect("the exhausted activity must record one failure");
        assert_eq!(failed.failure.error_type, "durust.activity_panic");
        assert!(
            failed
                .failure
                .message
                .contains("activity panicked on purpose"),
            "{}",
            failed.failure.message
        );
        let HistoryEventData::WorkflowFailed { failure } = &history[history.len() - 1].data else {
            panic!("the workflow must observe the failed activity: {history:?}");
        };
        assert!(failure.message.contains("activity panicked on purpose"));
    });
}

#[test]
fn activity_can_heartbeat_through_worker_context() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<heartbeat_activity_workflow>(
                "wf/heartbeat-activity",
                "workflows",
                number(20),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("heartbeat-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(heartbeat_activity_workflow)
            .register_activity(heartbeat_activity_test)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 2);
        assert_eq!(stats.activity_tasks, 1);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        let HistoryEventData::ActivityScheduled(scheduled) = &history[1].data else {
            panic!("workflow did not schedule activity");
        };
        assert_eq!(scheduled.heartbeat_timeout, Some(Duration::from_secs(30)));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 40);
    });
}

#[test]
fn child_workflow_spawn_and_wait_completes_from_public_api() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_spawn_wait_workflow>(
                "wf/child-wait-parent",
                "workflows",
                number(11),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_spawn_wait_workflow)
            .register_workflow(child_double_workflow)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        // Children start inside the commit that requests them; the drain finds none.
        assert_eq!(stats.child_workflow_starts_dispatched, 0);

        let history = stream_all(&backend, &run_id).await;
        assert!(history.iter().any(|event| {
            matches!(event.data, HistoryEventData::ChildWorkflowStartRequested(_))
        }));
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowStarted(_)))
        );
        assert!(
            history
                .iter()
                .any(|event| { matches!(event.data, HistoryEventData::ChildWorkflowCompleted(_)) })
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("parent history").data
        else {
            panic!("parent workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 22);
    });
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_inline_child_wake_does_not_advance_cache_past_unobserved_events_when_configured() {
    block_on_tokio(async {
        let Some(url) = postgres_url_or_skip("Postgres inline child cache regression") else {
            return;
        };
        let schema = postgres_test_schema("inline_child_cache");
        let backend = PostgresBackend::connect_with_config(
            PostgresBackendConfig::new(url.clone()).schema(schema.clone()),
        )
        .await
        .unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<postgres_inline_child_signal_timer>(
                "wf/postgres-inline-child-cache",
                "workflows",
                number(11),
            )
            .await
            .unwrap();
        client
            .signal_workflow(
                "wf/postgres-inline-child-cache",
                "ready",
                "signal/postgres-inline-child-cache/ready",
                "go",
            )
            .await
            .unwrap();

        let mut worker = Worker::builder(backend.clone())
            .worker_id("postgres-inline-child-cache-worker")
            .workflow_task_queue("workflows")
            .register_workflow(postgres_inline_child_signal_timer)
            .register_workflow(child_double_workflow)
            .build();
        let stats = worker.run_until_idle().await.unwrap();
        assert!(
            stats.workflow_tasks >= 4,
            "worker should make progress through parent, child, signal, and timer wakes"
        );

        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowCompleted(_)))
        );
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::SignalConsumed(_)))
        );
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::TimerFired(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("parent history").data
        else {
            panic!("parent workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "22:go");

        drop_postgres_schema(&url, &schema).await;
    });
}

#[test]
fn child_workflow_abandon_lets_child_continue_after_parent_exit() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_spawn_abandon_workflow>(
                "wf/child-abandon-parent",
                "workflows",
                number(12),
            )
            .await
            .unwrap();
        let mut parent_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_spawn_abandon_workflow)
            .build();
        parent_worker.run_until_idle().await.unwrap();

        let parent_history = stream_all(&backend, &run_id).await;
        let child_run_id = parent_history
            .iter()
            .find_map(|event| match &event.data {
                HistoryEventData::ChildWorkflowStarted(started) => Some(started.run_id.clone()),
                _ => None,
            })
            .expect("child started");
        assert!(matches!(
            parent_history.last().expect("parent terminal").data,
            HistoryEventData::WorkflowCompleted { .. }
        ));

        let mut child_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_double_workflow)
            .build();
        assert!(child_worker.run_workflow_once().await.unwrap());
        let child_history = stream_all(&backend, &child_run_id).await;
        assert!(matches!(
            child_history.last().expect("child terminal").data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    });
}

#[test]
fn child_workflow_cancel_policy_cancels_child_on_parent_exit() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_spawn_cancel_workflow>(
                "wf/child-cancel-parent",
                "workflows",
                number(13),
            )
            .await
            .unwrap();
        let mut parent_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_spawn_cancel_workflow)
            .build();
        parent_worker.run_until_idle().await.unwrap();

        let parent_history = stream_all(&backend, &run_id).await;
        let child_run_id = parent_history
            .iter()
            .find_map(|event| match &event.data {
                HistoryEventData::ChildWorkflowStarted(started) => Some(started.run_id.clone()),
                _ => None,
            })
            .expect("child started");
        let child_claim = backend
            .claim_workflow_task(
                WorkerId::new("cancelled-child-worker"),
                ClaimWorkflowTaskOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("workflows"),
                    registered_workflow_types: vec![WorkflowType::new("tests.child-double", 1)],
                    lease_duration: Duration::from_secs(30),
                    shard_filter: None,
                },
            )
            .await
            .unwrap();
        assert!(child_claim.is_none());
        let child_history = stream_all(&backend, &child_run_id).await;
        assert!(
            child_history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowCancelled { .. }))
        );
    });
}

#[test]
fn child_workflow_result_can_win_select() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_child_result_workflow>(
                "wf/select-child-result-parent",
                "workflows",
                number(14),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_child_result_workflow)
            .register_workflow(child_double_workflow)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        // Children start inside the commit that requests them; the drain finds none.
        assert_eq!(stats.child_workflow_starts_dispatched, 0);

        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowCompleted(_)))
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::TimerFired(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("parent terminal").data
        else {
            panic!("parent workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "child:28"
        );
    });
}

#[test]
fn losing_child_workflow_result_select_branch_does_not_cancel_child() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_timer_before_child_result_workflow>(
                "wf/select-child-result-loses-parent",
                "workflows",
                number(15),
            )
            .await
            .unwrap();
        let mut parent_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_timer_before_child_result_workflow)
            .build();

        let stats = parent_worker.run_until_idle().await.unwrap();
        // Children start inside the commit that requests them; the drain finds none.
        assert_eq!(stats.child_workflow_starts_dispatched, 0);

        let parent_history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &parent_history.last().expect("parent terminal").data
        else {
            panic!("parent workflow did not complete");
        };
        let result = durust::decode_payload::<String>(result).unwrap();
        let child_run_id = result
            .strip_prefix("timer:")
            .map(durust::RunId::new)
            .expect("timer branch should win before child is claimed");
        assert!(
            !parent_history
                .iter()
                .any(|event| { matches!(event.data, HistoryEventData::ChildWorkflowCancelled(_)) })
        );

        let mut child_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_double_workflow)
            .build();
        assert!(child_worker.run_workflow_once().await.unwrap());
        let child_history = stream_all(&backend, &child_run_id).await;
        assert!(matches!(
            child_history.last().expect("child terminal").data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    });
}

#[test]
fn activity_spawn_handle_launches_before_result_is_awaited() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_spawn_await_later_workflow>(
                "wf/activity-spawn-await-later",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(activity_spawn_await_later_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::ActivityScheduled(_)))
                .count(),
            2
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityCompleted(_)))
        );

        let activity_opts = ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::new("activities"),
            registered_activity_names: vec![ActivityName::new("tests.double")],
            lease_duration: Duration::from_secs(30),
        };
        let first = backend
            .claim_activity_task(WorkerId::new("spawn-worker-1"), activity_opts.clone())
            .await
            .unwrap()
            .expect("first spawned activity");
        let second = backend
            .claim_activity_task(WorkerId::new("spawn-worker-2"), activity_opts.clone())
            .await
            .unwrap()
            .expect("second spawned activity");
        assert_ne!(first.task.command_id, second.task.command_id);

        backend
            .complete_activity(CompleteActivityRequest {
                claim: first.claim,
                result: durust::encode_payload(&20_u64).unwrap(),
            })
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let late_second = backend
            .complete_activity(CompleteActivityRequest {
                claim: second.claim,
                result: durust::encode_payload(&22_u64).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(
            late_second,
            durust::provider::CompleteActivityOutcome::AlreadyCompleted
        );

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 20);
    });
}

#[test]
fn select_all_races_spawned_activity_handles_and_cancels_pending_losers() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_all_activity_handles_workflow>(
                "wf/select-all-activity-handles",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(select_all_activity_handles_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let activity_opts = ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::new("activities"),
            registered_activity_names: vec![ActivityName::new("tests.double")],
            lease_duration: Duration::from_secs(30),
        };
        let first = backend
            .claim_activity_task(WorkerId::new("race-worker-1"), activity_opts.clone())
            .await
            .unwrap()
            .expect("first spawned activity");
        let second = backend
            .claim_activity_task(WorkerId::new("race-worker-2"), activity_opts.clone())
            .await
            .unwrap()
            .expect("second spawned activity");
        let third = backend
            .claim_activity_task(WorkerId::new("race-worker-3"), activity_opts.clone())
            .await
            .unwrap()
            .expect("third spawned activity");

        backend
            .complete_activity(CompleteActivityRequest {
                claim: second.claim,
                result: durust::encode_payload(&22_u64).unwrap(),
            })
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::SelectWinner(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "1:22");

        for claim in [first.claim, third.claim] {
            let late = backend
                .complete_activity(CompleteActivityRequest {
                    claim,
                    result: durust::encode_payload(&999_u64).unwrap(),
                })
                .await
                .unwrap();
            assert_eq!(
                late,
                durust::provider::CompleteActivityOutcome::AlreadyCompleted
            );
        }
        assert!(
            backend
                .claim_activity_task(WorkerId::new("race-worker-4"), activity_opts)
                .await
                .unwrap()
                .is_none()
        );
    });
}

#[test]
fn select_all_can_mix_activity_child_and_timer_branches() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_all_mixed_branches_workflow>(
                "wf/select-all-mixed-branches",
                "workflows",
                number(8),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(select_all_mixed_branches_workflow)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        // Children start inside the commit that requests them; the drain finds none.
        assert_eq!(stats.child_workflow_starts_dispatched, 0);
        assert!(stats.timers_fired >= 1);

        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityScheduled(_)))
        );
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowStarted(_)))
        );
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::TimerFired(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "2:timer");
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowCancelled(_)))
        );

        let remaining_activity = backend
            .claim_activity_task(
                WorkerId::new("mixed-activity-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap();
        assert!(remaining_activity.is_none());
    });
}

#[test]
fn replay_skips_child_start_consumed_out_of_order_before_later_timer_command() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_all_mixed_branches_workflow>(
                "wf/out-of-order-child-start",
                "workflows",
                number(8),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(select_all_mixed_branches_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let activity = backend
            .claim_activity_task(
                WorkerId::new("out-of-order-child-start-activity"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("scheduled activity");
        backend
            .complete_activity(CompleteActivityRequest {
                claim: activity.claim,
                result: durust::encode_payload(&16_u64).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(worker.run_child_workflow_starts_once().await.unwrap(), 0);

        // The child started inside the commit that requested it, so its
        // start precedes the activity's completion in history.
        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history[3].data,
            HistoryEventData::ChildWorkflowStarted(_)
        ));
        assert!(matches!(
            history[4].data,
            HistoryEventData::ActivityCompleted(_)
        ));

        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "0:activity:16"
        );
    });
}

#[test]
fn replay_skips_child_completion_consumed_out_of_order_before_later_timer_command() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_first_select_then_timer_workflow>(
                "wf/out-of-order-child-completion",
                "workflows",
                number(9),
            )
            .await
            .unwrap();
        let mut parent_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(child_first_select_then_timer_workflow)
            .build();
        let mut child_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(child_double_workflow)
            .build();

        assert!(parent_worker.run_workflow_once().await.unwrap());
        let activity = backend
            .claim_activity_task(
                WorkerId::new("out-of-order-child-completion-activity"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("scheduled activity");
        backend
            .complete_activity(CompleteActivityRequest {
                claim: activity.claim,
                result: durust::encode_payload(&18_u64).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(
            parent_worker
                .run_child_workflow_starts_once()
                .await
                .unwrap(),
            0
        );
        assert!(child_worker.run_workflow_once().await.unwrap());

        // The child started inside the commit that requested it, so its
        // start precedes the activity's completion in history.
        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history[3].data,
            HistoryEventData::ChildWorkflowStarted(_)
        ));
        assert!(matches!(
            history[4].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        assert!(matches!(
            history[5].data,
            HistoryEventData::ChildWorkflowCompleted(_)
        ));

        assert!(parent_worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::ZERO);
        assert_eq!(parent_worker.run_timers_once().await.unwrap(), 1);
        assert!(parent_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "1:activity:18"
        );
    });
}

#[test]
fn replay_skips_timer_fired_consumed_out_of_order_before_later_timer_command() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<timer_first_select_then_timer_workflow>(
                "wf/out-of-order-timer-fired",
                "workflows",
                number(7),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(timer_first_select_then_timer_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let activity = backend
            .claim_activity_task(
                WorkerId::new("out-of-order-timer-activity"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("scheduled activity");
        backend
            .complete_activity(CompleteActivityRequest {
                claim: activity.claim,
                result: durust::encode_payload(&14_u64).unwrap(),
            })
            .await
            .unwrap();
        backend.advance_time(Duration::ZERO);
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);

        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history[3].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        assert!(matches!(history[4].data, HistoryEventData::TimerFired(_)));

        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::ZERO);
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "1:activity:14"
        );
    });
}

// A recorded command event must be *matched* on the following replay, never
// re-appended. Asserting only that the first task appended it leaves the
// matcher's replay branch uncovered for that kind — an always-append mutation
// of the matcher survives it.
fn assert_command_event_recorded_once(
    history: &[durust::provider::HistoryEvent],
    label: &str,
    is_kind: impl Fn(&HistoryEventData) -> bool,
) {
    let count = history.iter().filter(|event| is_kind(&event.data)).count();
    assert_eq!(
        count,
        1,
        "the recorded {label} command must be matched on replay, not re-appended; history: {:?}",
        history
            .iter()
            .map(|event| event.event_type())
            .collect::<Vec<_>>()
    );
}

fn out_of_order_worker<W>(
    backend: MemoryBackend,
    workflow: W,
    chunk_events: Option<usize>,
) -> Worker<MemoryBackend>
where
    W: durust::Workflow + Default,
{
    let mut builder = Worker::builder(backend)
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .register_workflow(workflow)
        .register_activity(double);
    if let Some(chunk_events) = chunk_events {
        builder = builder.history_chunk_events(chunk_events);
    }
    builder.build()
}

// Drives the verified repro ordering for the spawn/sleep workflows: the first
// workflow task commits ActivityScheduled(cmd 1) + TimerStarted(cmd 2), the
// activity completes, and the timer fires, so the run's next replay chunk is
// [ActivityCompleted, TimerFired] with the unconsumed completion sitting at
// the replay cursor head when the post-sleep command schedules.
async fn drive_completion_before_timer_fired(
    backend: &MemoryBackend,
    worker: &mut Worker<MemoryBackend>,
    run_id: &durust::RunId,
) {
    assert!(worker.run_workflow_once().await.unwrap());
    assert!(worker.run_activity_once().await.unwrap());
    backend.advance_time(Duration::from_secs(1));
    assert_eq!(worker.run_timers_once().await.unwrap(), 1);

    let history = stream_all(backend, run_id).await;
    assert!(matches!(
        history[3].data,
        HistoryEventData::ActivityCompleted(_)
    ));
    assert!(matches!(history[4].data, HistoryEventData::TimerFired(_)));
}

// `cold_chunk_events` = None runs the critical task against the scheduling
// worker's cached future; Some(n) drops that worker first so a fresh worker
// cold-replays the full history in n-event chunks.
async fn run_spawn_sleep_sleep_out_of_order_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_sleep_workflow>(
            "wf/spawn-sleep-sleep",
            "workflows",
            number(21),
        )
        .await
        .unwrap();
    let mut worker = out_of_order_worker(backend.clone(), spawn_sleep_sleep_workflow, None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = out_of_order_worker(
            backend.clone(),
            spawn_sleep_sleep_workflow,
            Some(chunk_events),
        );
    }

    // The critical task: the second sleep's TimerStarted must be scheduled
    // past the unconsumed ActivityCompleted at the replay cursor head instead
    // of failing with Nondeterminism("expected TimerStarted ... found
    // ActivityCompleted").
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(history[5].data, HistoryEventData::TimerStarted(_)));

    // Cold-replay both recorded TimerStarted events past the unconsumed
    // completion.
    drop(worker);
    let mut worker = out_of_order_worker(backend.clone(), spawn_sleep_sleep_workflow, Some(1));
    backend.advance_time(Duration::from_secs(1));
    assert_eq!(worker.run_timers_once().await.unwrap(), 1);
    assert!(worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.data, HistoryEventData::TimerStarted(_)))
            .count(),
        2,
        "both recorded timer commands must be matched on replay, not re-appended"
    );
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("spawn-sleep-sleep workflow did not complete");
    };
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
}

#[test]
fn spawn_sleep_sleep_schedules_second_timer_past_out_of_order_completion_cached() {
    block_on(run_spawn_sleep_sleep_out_of_order_case(None));
}

#[test]
fn spawn_sleep_sleep_schedules_second_timer_past_out_of_order_completion_cold() {
    block_on(run_spawn_sleep_sleep_out_of_order_case(Some(100)));
}

#[test]
fn spawn_sleep_sleep_schedules_second_timer_past_out_of_order_completion_multi_chunk() {
    block_on(run_spawn_sleep_sleep_out_of_order_case(Some(1)));
}

async fn run_out_of_order_completion_before_new_activity_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_activity_workflow>(
            "wf/spawn-sleep-then-activity",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let mut worker = out_of_order_worker(backend.clone(), spawn_sleep_then_activity_workflow, None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = out_of_order_worker(
            backend.clone(),
            spawn_sleep_then_activity_workflow,
            Some(chunk_events),
        );
    }

    // The second activity's ActivityScheduled must schedule past the
    // unconsumed first completion at the cursor head.
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::ActivityScheduled(_)
    ));

    // Cold-replay the two recorded ActivityScheduled events past the still
    // unconsumed first completion, so the matcher's replay branch is covered
    // for this kind and not just its append branch.
    drop(worker);
    let mut worker =
        out_of_order_worker(backend.clone(), spawn_sleep_then_activity_workflow, Some(1));
    assert!(worker.run_activity_once().await.unwrap());
    assert!(worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.data, HistoryEventData::ActivityScheduled(_)))
            .count(),
        2,
        "both recorded activity commands must be matched on replay, not re-appended"
    );
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("spawn-sleep-then-activity workflow did not complete");
    };
    // 2*10 from the spawned activity plus 2*11 from the sequential one.
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
}

#[test]
fn out_of_order_completion_before_new_activity_command_cached() {
    block_on(run_out_of_order_completion_before_new_activity_case(None));
}

#[test]
fn out_of_order_completion_before_new_activity_command_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_new_activity_case(Some(
        1,
    )));
}

async fn run_out_of_order_completion_before_side_effect_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_side_effect_workflow>(
            "wf/spawn-sleep-then-side-effect",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let mut worker =
        out_of_order_worker(backend.clone(), spawn_sleep_then_side_effect_workflow, None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = out_of_order_worker(
            backend.clone(),
            spawn_sleep_then_side_effect_workflow,
            Some(chunk_events),
        );
    }

    // The side effect marker records past the unconsumed completion; the
    // pending activity result then resolves through the index, completing the
    // workflow in the same task.
    assert!(worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::SideEffectMarker(_)
    ));
    assert_command_event_recorded_once(&history, "side effect", |data| {
        matches!(data, HistoryEventData::SideEffectMarker(_))
    });
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("spawn-sleep-then-side-effect workflow did not complete");
    };
    assert_eq!(
        durust::decode_payload::<String>(result).unwrap(),
        "tagged:20"
    );
}

#[test]
fn out_of_order_completion_before_side_effect_cached() {
    block_on(run_out_of_order_completion_before_side_effect_case(None));
}

#[test]
fn out_of_order_completion_before_side_effect_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_side_effect_case(Some(1)));
}

async fn run_out_of_order_completion_before_version_marker_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_version_workflow>(
            "wf/spawn-sleep-then-version",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let mut worker = out_of_order_worker(backend.clone(), spawn_sleep_then_version_workflow, None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = out_of_order_worker(
            backend.clone(),
            spawn_sleep_then_version_workflow,
            Some(chunk_events),
        );
    }

    // get_version must record its marker past the unconsumed completion.
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::VersionMarker(_)
    ));
    assert!(matches!(history[6].data, HistoryEventData::TimerStarted(_)));

    // Cold-replay the recorded VersionMarker past the unconsumed completion.
    drop(worker);
    let mut worker =
        out_of_order_worker(backend.clone(), spawn_sleep_then_version_workflow, Some(1));
    backend.advance_time(Duration::from_secs(1));
    assert_eq!(worker.run_timers_once().await.unwrap(), 1);
    assert!(worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    assert_command_event_recorded_once(&history, "version marker", |data| {
        matches!(data, HistoryEventData::VersionMarker(_))
    });
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("spawn-sleep-then-version workflow did not complete");
    };
    // 2*10 from the spawned activity plus version 1.
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 21);
}

#[test]
fn out_of_order_completion_before_version_marker_cached() {
    block_on(run_out_of_order_completion_before_version_marker_case(None));
}

#[test]
fn out_of_order_completion_before_version_marker_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_version_marker_case(
        Some(1),
    ));
}

// Crashes after the version marker committed, so the single-event chunks of
// the cold replay end before the marker while an out-of-order completion sits
// at the cursor head: `get_version` overruns the window, the worker replays
// with the full history, and the recorded version is matched positionally.
#[test]
fn recorded_version_marker_beyond_loaded_window_streams_in_order() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<spawn_sleep_then_version_workflow>(
                "wf/spawn-sleep-then-version-preconsume",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker =
            out_of_order_worker(backend.clone(), spawn_sleep_then_version_workflow, None);
        drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
        assert!(worker.run_workflow_once().await.unwrap());
        drop(worker);

        backend.advance_time(Duration::from_secs(1));
        let mut replay_worker =
            out_of_order_worker(backend.clone(), spawn_sleep_then_version_workflow, Some(1));
        assert_eq!(replay_worker.run_timers_once().await.unwrap(), 1);
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("spawn-sleep-then-version workflow did not complete after cold replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 21);
    });
}

async fn run_out_of_order_completion_before_child_spawn_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_child_workflow>(
            "wf/spawn-sleep-then-child",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let build_worker = |chunk_events: Option<usize>| {
        let mut builder = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(spawn_sleep_then_child_workflow)
            .register_workflow(child_double_workflow)
            .register_activity(double);
        if let Some(chunk_events) = chunk_events {
            builder = builder.history_chunk_events(chunk_events);
        }
        builder.build()
    };
    let mut worker = build_worker(None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = build_worker(Some(chunk_events));
    }

    // The child start request must schedule past the unconsumed completion.
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::ChildWorkflowStartRequested(_)
    ));

    // Cold-replay the recorded ChildWorkflowStartRequested past the still
    // unconsumed activity completion. Without this the case only proves the
    // append branch, which is why plain ChildWorkflow sat at one covering test.
    drop(worker);
    let mut worker = build_worker(Some(1));
    let stats = worker.run_until_idle().await.unwrap();
    // Children start inside the commit that requests them; the drain finds none.
    assert_eq!(stats.child_workflow_starts_dispatched, 0);

    let history = stream_all(&backend, &run_id).await;
    assert_command_event_recorded_once(&history, "child workflow start", |data| {
        matches!(data, HistoryEventData::ChildWorkflowStartRequested(_))
    });
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("spawn-sleep-then-child workflow did not complete");
    };
    // 2*10 from the spawned activity plus 2*11 from the child workflow.
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
}

#[test]
fn out_of_order_completion_before_child_spawn_cached() {
    block_on(run_out_of_order_completion_before_child_spawn_case(None));
}

#[test]
fn out_of_order_completion_before_child_spawn_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_child_spawn_case(Some(1)));
}

// Cold replay of a two-signal select where the SECOND branch won: the
// recorded SignalConsumed for the later branch sits at the cursor head when
// the first branch replays, and must be skipped instead of reported as a
// command sequence mismatch.
async fn run_cold_replay_of_second_branch_signal_select_case(chunk_events: usize) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<select_two_signals_then_signal_workflow>(
            "wf/select-two-signals-then-signal",
            "workflows",
            unit(),
        )
        .await
        .unwrap();
    let mut worker = Worker::builder(backend.clone())
        .workflow_task_queue("workflows")
        .register_workflow(select_two_signals_then_signal_workflow)
        .build();

    assert!(worker.run_workflow_once().await.unwrap());
    client
        .signal_workflow(
            "wf/select-two-signals-then-signal",
            "right",
            "signal/select-two/right",
            "go",
        )
        .await
        .unwrap();
    assert!(worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[1].data,
        HistoryEventData::SignalConsumed(_)
    ));
    assert!(matches!(history[2].data, HistoryEventData::SelectWinner(_)));
    drop(worker);

    client
        .signal_workflow(
            "wf/select-two-signals-then-signal",
            "after",
            "signal/select-two/after",
            "done",
        )
        .await
        .unwrap();
    let mut replay_worker = Worker::builder(backend.clone())
        .workflow_task_queue("workflows")
        .history_chunk_events(chunk_events)
        .register_workflow(select_two_signals_then_signal_workflow)
        .build();
    assert!(replay_worker.run_workflow_once().await.unwrap());

    let history = stream_all(&backend, &run_id).await;
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("select-two-signals workflow did not complete after cold replay");
    };
    assert_eq!(
        durust::decode_payload::<String>(result).unwrap(),
        "right:go:done"
    );
}

#[test]
fn cold_replay_of_two_signal_select_with_second_branch_winner() {
    block_on(run_cold_replay_of_second_branch_signal_select_case(100));
}

#[test]
fn cold_replay_of_two_signal_select_with_second_branch_winner_multi_chunk() {
    block_on(run_cold_replay_of_second_branch_signal_select_case(1));
}

fn consumed_signal_ids(history: &[durust::provider::HistoryEvent]) -> Vec<durust::SignalId> {
    history
        .iter()
        .filter_map(|event| match &event.data {
            HistoryEventData::SignalConsumed(consumed) => Some(consumed.signal_id.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn wide_signal_race_withdraws_losers_and_replays_the_same_deliveries() {
    block_on(async {
        for cold in [false, true] {
            let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
            let client = Client::new(backend.clone());
            let id = client
                .start_workflow::<wide_signal_race>("wf/race", "workflows", unit())
                .await
                .unwrap();
            let build = || {
                Worker::builder(backend.clone())
                    .workflow_task_queue("workflows")
                    .register_workflow(wide_signal_race)
                    .history_chunk_events(1)
                    .build()
            };
            let mut worker = build();
            // Both offers arrive in one poll. Branch order breaks the tie.
            for (name, signal_id, value) in [("gate-95", "late", 95_u64), ("gate-4", "early", 4)] {
                client
                    .signal_workflow("wf/race", name, signal_id, value)
                    .await
                    .unwrap();
            }
            assert!(worker.run_workflow_once().await.unwrap());
            let requests = backend.signal_batch_requests();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[0].requests.len(), 97);
            for (batch, name) in requests[1..].iter().zip(["gate-95", "gate-4"]) {
                assert_eq!(batch.requests.len(), 1, "withdrawn waiter reached provider");
                assert_eq!(batch.requests[0].signal_name.0, name);
            }
            // Neither an abandoned waiter nor a duplicate can wake this run.
            client
                .signal_workflow("wf/race", "gate-94", "unused", 94_u64)
                .await
                .unwrap();
            client
                .signal_workflow("wf/race", "gate-4", "early", 999_u64)
                .await
                .unwrap();
            assert!(!worker.run_workflow_once().await.unwrap());
            if cold {
                worker = build();
            }
            client
                .signal_workflow("wf/race", "gate-4", "fresh", 44_u64)
                .await
                .unwrap();
            assert!(worker.run_workflow_once().await.unwrap());
            let history = stream_all(&backend.inner, &id).await;
            assert_eq!(
                consumed_signal_ids(&history),
                ["early", "late", "fresh"].map(durust::SignalId::new)
            );
            let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data
            else {
                panic!("signal race failed to resume, cold={cold}");
            };
            assert_eq!(
                durust::decode_payload::<(usize, u64, u64, u64)>(result).unwrap(),
                (4, 4, 95, 44)
            );
        }
    });
}

// One live delivery must satisfy at most one waiter: signal consumption only
// commits with the task, so the second sequential wait re-reads the same
// inbox record mid-task and must stay pending until a distinct delivery.
#[test]
fn one_signal_delivery_is_consumed_once_by_sequential_same_name_waits() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<same_signal_twice_workflow>(
                "wf/same-signal-twice",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(same_signal_twice_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow("wf/same-signal-twice", "gate", "gate/1", "one")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            consumed_signal_ids(&history),
            vec![durust::SignalId::new("gate/1")],
            "one delivery must produce exactly one SignalConsumed"
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowCompleted { .. })),
            "second wait must stay pending until a distinct delivery"
        );

        client
            .signal_workflow("wf/same-signal-twice", "gate", "gate/2", "two")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            consumed_signal_ids(&history),
            vec![
                durust::SignalId::new("gate/1"),
                durust::SignalId::new("gate/2")
            ],
            "each wait must consume a distinct delivery"
        );
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("same-signal-twice workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "one:two");
    });
}

// Concurrent same-name waiters in one poll batch both read the same
// min-sequence inbox record; exactly one branch may resolve per delivery.
#[test]
fn one_signal_delivery_resolves_exactly_one_concurrent_same_name_waiter() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<same_signal_join_workflow>("wf/same-signal-join", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(same_signal_join_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow("wf/same-signal-join", "gate", "gate/1", "one")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            consumed_signal_ids(&history),
            vec![durust::SignalId::new("gate/1")],
            "one delivery must resolve exactly one of the joined waiters"
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowCompleted { .. })),
            "join must stay pending until the second delivery"
        );

        client
            .signal_workflow("wf/same-signal-join", "gate", "gate/2", "two")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            consumed_signal_ids(&history),
            vec![
                durust::SignalId::new("gate/1"),
                durust::SignalId::new("gate/2")
            ],
            "the joined waiters must consume distinct deliveries"
        );
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("same-signal-join workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "one:two");
    });
}

// Replay a recorded "gate" consumption against code awaiting "door" at the
// same position. The retry must still have both values available.
fn assert_signal_drift_rejected(replacement: impl durust::Workflow + Default) {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<signal_gate_then_after_workflow>(
                "wf/signal-fingerprint-changed",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(signal_gate_then_after_workflow)
            .build();

        // Record SignalConsumed("gate") at command 1, then leave the run
        // non-terminal blocked on the "after" wait.
        assert!(original_worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow(
                "wf/signal-fingerprint-changed",
                "gate",
                "signal/fingerprint/gate",
                "go",
            )
            .await
            .unwrap();
        assert!(original_worker.run_workflow_once().await.unwrap());
        drop(original_worker);

        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history[1].data,
            HistoryEventData::SignalConsumed(_)
        ));

        // Wake the run so the changed worker cold-replays the recorded
        // consumption against code awaiting "door" at the same position.
        client
            .signal_workflow(
                "wf/signal-fingerprint-changed",
                "after",
                "signal/fingerprint/after",
                "done",
            )
            .await
            .unwrap();
        let mut changed_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(replacement)
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .build();
        let err = changed_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Nondeterminism(_)));

        assert_eq!(stream_all(&backend, &run_id).await, history);
        let mut fixed = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(signal_gate_then_after_workflow)
            .build();
        assert!(!fixed.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(25));
        assert!(fixed.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("original workflow did not recover");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "go:done");
    });
}

#[test]
fn changed_signal_name_at_recorded_consumption_is_detected_as_nondeterminism() {
    assert_signal_drift_rejected(signal_door_then_after_workflow);
}

#[test]
fn caught_signal_drift_cannot_commit_a_fallback() {
    assert_signal_drift_rejected(catch_renamed_receive);
}

#[test]
fn join_all_collects_spawned_activity_results_in_input_order_after_crash() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_all_activity_handles_workflow>(
                "wf/join-all-activity-handles",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut scheduling_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(join_all_activity_handles_workflow)
            .build();

        assert!(scheduling_worker.run_workflow_once().await.unwrap());
        let activity_opts = ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::new("activities"),
            registered_activity_names: vec![ActivityName::new("tests.double")],
            lease_duration: Duration::from_secs(30),
        };
        let first = backend
            .claim_activity_task(WorkerId::new("join-all-worker-1"), activity_opts.clone())
            .await
            .unwrap()
            .expect("first join_all activity");
        let second = backend
            .claim_activity_task(WorkerId::new("join-all-worker-2"), activity_opts.clone())
            .await
            .unwrap()
            .expect("second join_all activity");
        let third = backend
            .claim_activity_task(WorkerId::new("join-all-worker-3"), activity_opts)
            .await
            .unwrap()
            .expect("third join_all activity");

        for (claim, result) in [
            (third.claim, 24_u64),
            (first.claim, 20_u64),
            (second.claim, 22_u64),
        ] {
            backend
                .complete_activity(CompleteActivityRequest {
                    claim,
                    result: durust::encode_payload(&result).unwrap(),
                })
                .await
                .unwrap();
        }
        drop(scheduling_worker);

        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(join_all_activity_handles_workflow)
            .build();
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::ActivityScheduled(_)))
                .count(),
            3
        );
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::ActivityCompleted(_)))
                .count(),
            3
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::SelectWinner(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "20,22,24"
        );
    });
}

#[test]
fn join_all_can_collect_boxed_mixed_durable_branches() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_all_mixed_branches_workflow>(
                "wf/join-all-mixed-branches",
                "workflows",
                number(9),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(join_all_mixed_branches_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::ZERO);
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        let activity = backend
            .claim_activity_task(
                WorkerId::new("join-all-mixed-activity"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("mixed join_all activity");
        backend
            .complete_activity(CompleteActivityRequest {
                claim: activity.claim,
                result: durust::encode_payload(&18_u64).unwrap(),
            })
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::TimerFired(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "activity:18|timer"
        );
    });
}

#[test]
fn cancelling_pending_workflow_cleans_activity_without_workflow_failure() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/cancel-pending", "workflows", number(20))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let claimed_activity = backend
            .claim_activity_task(
                WorkerId::new("late-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("activity task");

        let cancelled = client
            .cancel_workflow("wf/cancel-pending", "test cancellation")
            .await
            .unwrap();
        assert_eq!(
            cancelled,
            durust::provider::CancelWorkflowOutcome::Cancelled {
                run_id: run_id.clone(),
                event_id: EventId(3)
            }
        );
        let late_completion = backend
            .complete_activity(CompleteActivityRequest {
                claim: claimed_activity.claim,
                result: durust::encode_payload(&40_u64).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(
            late_completion,
            durust::provider::CompleteActivityOutcome::AlreadyCompleted
        );
        assert!(!worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::WorkflowCancelled { .. }
        ));
        assert!(!history.iter().any(|event| matches!(
            event.data,
            HistoryEventData::ActivityCompleted(_)
                | HistoryEventData::WorkflowCompleted { .. }
                | HistoryEventData::WorkflowFailed { .. }
        )));
    });
}

#[test]
fn join_registers_all_branches_before_waiting() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_two_activities>("wf/join-register", "workflows", number(10))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(join_two_activities)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityScheduled(_)
        ));

        let activity_opts = ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::new("activities"),
            registered_activity_names: vec![ActivityName::new("tests.double")],
            lease_duration: Duration::from_secs(30),
        };
        let first = backend
            .claim_activity_task(WorkerId::new("join-worker-1"), activity_opts.clone())
            .await
            .unwrap()
            .expect("first joined activity");
        let second = backend
            .claim_activity_task(WorkerId::new("join-worker-2"), activity_opts)
            .await
            .unwrap()
            .expect("second joined activity");
        assert_ne!(first.task.command_id.seq, second.task.command_id.seq);
    });
}

#[test]
fn sequential_awaits_do_not_register_later_activity_before_waiting() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<sequential_two_activities>(
                "wf/sequential-awaits",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(sequential_two_activities)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 2);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
    });
}

#[test]
fn join_accepts_more_than_three_branches() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_four_activities>("wf/join-four", "workflows", number(10))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(join_four_activities)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 5);
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::ActivityScheduled(_)))
                .count(),
            4
        );
    });
}

#[test]
fn join_waits_for_signal_and_timer_branches() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_signal_timer>("wf/join-signal-timer", "workflows", number(10))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(join_signal_timer)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow("wf/join-signal-timer", "ready", "signal/join/1", "joined")
            .await
            .unwrap();
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 5);
        assert!(matches!(history[1].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[2].data, HistoryEventData::TimerFired(_)));
        assert!(matches!(
            history[3].data,
            HistoryEventData::SignalConsumed(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("join signal/timer workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "joined");
    });
}

#[test]
fn join_replays_signal_consumed_after_timer_fired_before_later_timer_command() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_signal_timer_then_timer>(
                "wf/join-signal-timer-replay-order",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(join_signal_timer_then_timer)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow(
                "wf/join-signal-timer-replay-order",
                "ready",
                "signal/join/replay-order",
                "joined",
            )
            .await
            .unwrap();
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 5);
        assert!(matches!(history[1].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[2].data, HistoryEventData::TimerFired(_)));
        assert!(matches!(
            history[3].data,
            HistoryEventData::SignalConsumed(_)
        ));
        assert!(matches!(history[4].data, HistoryEventData::TimerStarted(_)));

        drop(worker);
        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(join_signal_timer_then_timer)
            .build();
        backend.advance_time(Duration::ZERO);
        assert_eq!(replay_worker.run_timers_once().await.unwrap(), 1);
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("workflow terminal").data
        else {
            panic!("workflow did not complete after replay");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "joined");
    });
}

#[test]
fn join_replays_interleaved_branch_completions_after_crash() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<join_two_activities>("wf/join-replay", "workflows", number(10))
            .await
            .unwrap();
        let mut scheduling_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(join_two_activities)
            .register_activity(double)
            .build();

        assert!(scheduling_worker.run_workflow_once().await.unwrap());
        let activity_opts = ClaimActivityOptions {
            namespace: Namespace::default(),
            task_queue: TaskQueue::new("activities"),
            registered_activity_names: vec![ActivityName::new("tests.double")],
            lease_duration: Duration::from_secs(30),
        };
        let first = backend
            .claim_activity_task(WorkerId::new("join-worker-1"), activity_opts.clone())
            .await
            .unwrap()
            .expect("first joined activity");
        let second = backend
            .claim_activity_task(WorkerId::new("join-worker-2"), activity_opts)
            .await
            .unwrap()
            .expect("second joined activity");
        backend
            .complete_activity(CompleteActivityRequest {
                claim: second.claim,
                result: durust::encode_payload(&22_u64).unwrap(),
            })
            .await
            .unwrap();
        backend
            .complete_activity(CompleteActivityRequest {
                claim: first.claim,
                result: durust::encode_payload(&20_u64).unwrap(),
            })
            .await
            .unwrap();
        drop(scheduling_worker);

        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(join_two_activities)
            .register_activity(double)
            .build();
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 6);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history[3].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        assert!(matches!(
            history[4].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[5].data else {
            panic!("join workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
    });
}

#[test]
fn select_chooses_earliest_ready_event_before_lexical_order() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_timer_before_activity>(
                "wf/select-event-order",
                "workflows",
                number(20),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(select_timer_before_activity)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let claimed_activity = backend
            .claim_activity_task(
                WorkerId::new("activity-after-timer"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("activity task");
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        backend
            .complete_activity(CompleteActivityRequest {
                claim: claimed_activity.claim,
                result: durust::encode_payload(&40_u64).unwrap(),
            })
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 7);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(history[2].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[3].data, HistoryEventData::TimerFired(_)));
        assert!(matches!(
            history[4].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        let HistoryEventData::SelectWinner(winner) = &history[5].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 1);
        let HistoryEventData::WorkflowCompleted { result } = &history[6].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "timer");
    });
}

#[test]
fn select_same_tick_timer_race_is_deterministic() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_same_tick_timers>(
                "wf/select-same-tick",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_same_tick_timers)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(worker.run_timers_once().await.unwrap(), 2);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 7);
        assert!(matches!(history[1].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[2].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[3].data, HistoryEventData::TimerFired(_)));
        assert!(matches!(history[4].data, HistoryEventData::TimerFired(_)));
        let HistoryEventData::SelectWinner(winner) = &history[5].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 0);
        let HistoryEventData::WorkflowCompleted { result } = &history[6].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "left");
    });
}

#[test]
fn select_signal_winner_cancels_losing_timer_wait() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_signal_timer>("wf/select-signal", "workflows", number(50))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_signal_timer)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow("wf/select-signal", "ready", "signal/select/1", "go")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(50));
        assert_eq!(worker.run_timers_once().await.unwrap(), 0);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 5);
        assert!(matches!(history[1].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(
            history[2].data,
            HistoryEventData::SignalConsumed(_)
        ));
        let HistoryEventData::SelectWinner(winner) = &history[3].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 0);
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "signal:go"
        );
    });
}

#[test]
fn worker_batches_multiple_live_signal_requests_from_one_poll() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_two_signals>("wf/select-two-signals", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_two_signals)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow(
                "wf/select-two-signals",
                "right",
                "signal/select/right",
                "go",
            )
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let batch_requests = backend.signal_batch_requests();
        assert!(
            batch_requests
                .iter()
                .any(|request| request.requests.len() == 2),
            "expected one batched signal inbox read with two requests, got {batch_requests:?}"
        );

        let history = stream_all(&backend.inner, &run_id).await;
        assert_eq!(history.len(), 4);
        let HistoryEventData::SignalConsumed(consumed) = &history[1].data else {
            panic!("expected SignalConsumed");
        };
        assert_eq!(
            consumed.signal_id,
            durust::SignalId::new("signal/select/right")
        );
        let HistoryEventData::SelectWinner(winner) = &history[2].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 1);
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "right:go"
        );
    });
}

#[test]
fn select_timer_winner_cancels_in_flight_activity() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_activity_timer>(
                "wf/select-activity-timer",
                "workflows",
                number(20),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(select_activity_timer)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let claimed_activity = backend
            .claim_activity_task(
                WorkerId::new("late-activity-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("activity task");
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        assert!(worker.run_workflow_once().await.unwrap());

        let late_completion = backend
            .complete_activity(CompleteActivityRequest {
                claim: claimed_activity.claim,
                result: durust::encode_payload(&40_u64).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(
            late_completion,
            durust::provider::CompleteActivityOutcome::AlreadyCompleted
        );

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 6);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(history[2].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[3].data, HistoryEventData::TimerFired(_)));
        let HistoryEventData::SelectWinner(winner) = &history[4].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 1);
        let HistoryEventData::WorkflowCompleted { result } = &history[5].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 0);
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityCompleted(_)))
        );
    });
}

#[test]
fn select_accepts_more_than_three_branches() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_fourth_signal>("wf/select-four", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_fourth_signal)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow("wf/select-four", "ready", "signal/select/four", "go")
            .await
            .unwrap();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 7);
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::TimerStarted(_)))
                .count(),
            3
        );
        let HistoryEventData::SelectWinner(winner) = &history[5].data else {
            panic!("expected SelectWinner");
        };
        assert_eq!(winner.branch_ordinal, 3);
        let HistoryEventData::WorkflowCompleted { result } = &history[6].data else {
            panic!("select workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "signal:go"
        );
    });
}

#[test]
fn select_replays_recorded_winner_after_worker_crash() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_then_wait>("wf/select-replay-winner", "workflows", number(10))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait)
            .build();

        assert!(original_worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(original_worker.run_timers_once().await.unwrap(), 1);
        assert!(original_worker.run_workflow_once().await.unwrap());
        drop(original_worker);

        client
            .signal_workflow(
                "wf/select-replay-winner",
                "after",
                "signal/select/replay-after",
                "done",
            )
            .await
            .unwrap();
        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(select_then_wait)
            .build();
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::SelectWinner(_)))
                .count(),
            1
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("completed event").data
        else {
            panic!("select replay workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "timer:done"
        );
    });
}

// Regression: the select digest must not hash branch source text. A benign
// refactor (renamed bind patterns, reformatted future expressions, renamed
// body locals) replays a recorded SelectWinner cleanly because the digest
// pins only the branch count; the stored form is asserted directly.
#[test]
fn select_branch_source_refactor_replays_recorded_winner() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_then_wait>("wf/select-refactor", "workflows", number(10))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait)
            .build();

        assert!(original_worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(original_worker.run_timers_once().await.unwrap(), 1);
        assert!(original_worker.run_workflow_once().await.unwrap());
        drop(original_worker);

        let history = stream_all(&backend, &run_id).await;
        let winner = history
            .iter()
            .find_map(|event| match &event.data {
                HistoryEventData::SelectWinner(winner) => Some(winner.clone()),
                _ => None,
            })
            .expect("recorded SelectWinner");
        assert_eq!(winner.branches_digest, "select:2");

        client
            .signal_workflow(
                "wf/select-refactor",
                "after",
                "signal/select/refactor-after",
                "done",
            )
            .await
            .unwrap();
        // Cold replay (single-event chunks) through the refactored workflow
        // must accept the recorded winner and complete.
        let mut refactored_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(select_then_wait_reformatted)
            .build();
        assert!(refactored_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("completed event").data
        else {
            panic!("refactored select workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "timer:done"
        );
    });
}

// Regression for the count-only select digest: a branch appended after the
// recorded ones keeps the select command id and all prior command
// fingerprints valid, so the `select:{count}` digest is the sole check that
// can detect the change. Replay must fail with the digest's nondeterminism
// error and must not append a terminal event.
#[test]
fn select_branch_count_change_is_detected_on_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<select_then_wait>("wf/select-count-change", "workflows", number(10))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait)
            .build();

        assert!(original_worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(original_worker.run_timers_once().await.unwrap(), 1);
        assert!(original_worker.run_workflow_once().await.unwrap());
        drop(original_worker);

        client
            .signal_workflow(
                "wf/select-count-change",
                "after",
                "signal/select/count-after",
                "done",
            )
            .await
            .unwrap();
        let mut changed_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait_extra_branch)
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .build();
        let err = changed_worker.run_workflow_once().await.unwrap_err();
        let durust::Error::Nondeterminism(message) = err else {
            panic!("expected nondeterminism error, got {err:?}");
        };
        assert!(
            message.contains("select branch set changed"),
            "unexpected nondeterminism message: {message}"
        );

        // The failed replay left the run open: no terminal event appended.
        let history = stream_all(&backend, &run_id).await;
        assert!(!history.iter().any(|event| matches!(
            event.data,
            HistoryEventData::WorkflowCompleted { .. }
                | HistoryEventData::WorkflowFailed { .. }
                | HistoryEventData::WorkflowCancelled { .. }
        )));
    });
}

#[test]
fn select_branch_reorder_is_detected_on_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        client
            .start_workflow::<select_then_wait>("wf/select-reorder", "workflows", number(10))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait)
            .build();

        assert!(original_worker.run_workflow_once().await.unwrap());
        backend.advance_time(Duration::from_millis(10));
        assert_eq!(original_worker.run_timers_once().await.unwrap(), 1);
        assert!(original_worker.run_workflow_once().await.unwrap());
        drop(original_worker);

        client
            .signal_workflow("wf/select-reorder", "after", "signal/select/after", "done")
            .await
            .unwrap();
        let mut changed_worker = Worker::builder(backend)
            .workflow_task_queue("workflows")
            .register_workflow(select_then_wait_reordered)
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .build();
        let err = changed_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Nondeterminism(_)));
    });
}

fn held_handle_worker(backend: RecordingBackend) -> Worker<RecordingBackend> {
    Worker::builder(backend)
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .register_workflow(held_handle_sleeps_workflow)
        .register_activity(double)
        .build()
}

// A workflow holding an unawaited handle across tasks (spawn early, await
// late) leaves the activity completion unconsumed in every intermediate
// task. The unconsumed index entries are carried in the workflow cache, so
// only the initial task may replay from the beginning of history.
#[test]
fn held_handle_across_sleeps_completes_without_cold_replay_when_cached() {
    block_on(async {
        // Claim prefetch is disabled so every task must stream history,
        // making a cold replay visible as a from-zero stream request.
        let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<held_handle_sleeps_workflow>(
                "wf/held-handle",
                "workflows",
                number(21),
            )
            .await
            .unwrap();
        let mut worker = held_handle_worker(backend.clone());

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.activity_tasks, 1);
        assert_eq!(stats.timers_fired, HELD_HANDLE_TEST_SLEEPS as usize);

        let from_zero = backend
            .stream_requests()
            .iter()
            .filter(|req| req.after_event_id == EventId::ZERO)
            .count();
        assert_eq!(
            from_zero,
            1,
            "only the initial task may replay from the beginning, got {:?}",
            backend.stream_requests()
        );

        let history = stream_all(&backend.inner, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("held-handle workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
    });
}

// The cold variant: a worker crash mid-pattern forces one full recovery
// replay, after which the rebuilt unconsumed indexes are carried again and
// the remaining tasks stay cached.
#[test]
fn held_handle_across_sleeps_recovers_with_one_cold_replay_after_crash() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<held_handle_sleeps_workflow>(
                "wf/held-handle-cold",
                "workflows",
                number(21),
            )
            .await
            .unwrap();
        let mut crashed_worker = held_handle_worker(backend.clone());
        // Spawn the activity and the first sleep, land the out-of-order
        // completion, then crash before the next workflow task.
        assert!(crashed_worker.run_workflow_once().await.unwrap());
        assert!(crashed_worker.run_activity_once().await.unwrap());
        drop(crashed_worker);
        backend.clear_stream_requests();

        let mut recovered_worker = held_handle_worker(backend.clone());
        let stats = recovered_worker.run_until_idle().await.unwrap();
        assert_eq!(stats.timers_fired, HELD_HANDLE_TEST_SLEEPS as usize);

        let from_zero = backend
            .stream_requests()
            .iter()
            .filter(|req| req.after_event_id == EventId::ZERO)
            .count();
        assert_eq!(
            from_zero,
            1,
            "recovery replays the full history once and then stays cached, got {:?}",
            backend.stream_requests()
        );

        let history = stream_all(&backend.inner, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("held-handle workflow did not complete after recovery");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 42);
    });
}

// Drives three interleaved two-timer workflows (initial task plus one task
// per timer fire) under a given cache bound and reports how many replay
// streams started from the beginning of history plus the largest cache size
// observed at pass boundaries. Claim prefetch is disabled so every cold
// replay is visible as a from-zero stream request.
async fn run_interleaved_two_timer_workflows_with_cache_bound(
    max_cached_workflows: usize,
) -> (usize, usize) {
    let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
    let client = Client::new(backend.clone());
    let mut run_ids = Vec::new();
    for i in 0..3 {
        run_ids.push(
            client
                .start_workflow::<two_timers_workflow>(
                    format!("wf/cache-bound-{i}"),
                    "workflows",
                    unit(),
                )
                .await
                .unwrap(),
        );
    }
    let mut worker = Worker::builder(backend.clone())
        .workflow_task_queue("workflows")
        .max_cached_workflows(max_cached_workflows)
        .register_workflow(two_timers_workflow)
        .build();

    let mut max_cache_len = 0usize;
    for _ in 0..3 {
        worker.run_until_idle().await.unwrap();
        max_cache_len = max_cache_len.max(worker.cached_workflow_count());
        backend.inner.advance_time(Duration::from_millis(1));
    }
    worker.run_until_idle().await.unwrap();

    for run_id in &run_ids {
        let history = stream_all(&backend.inner, run_id).await;
        assert!(
            matches!(
                history.last().unwrap().data,
                HistoryEventData::WorkflowCompleted { .. }
            ),
            "workflow {run_id:?} did not complete under cache bound {max_cached_workflows}"
        );
    }
    let from_zero = backend
        .stream_requests()
        .iter()
        .filter(|req| req.after_event_id == EventId::ZERO)
        .count();
    (from_zero, max_cache_len)
}

// With room for one cached run, three interleaved runs evict each other on
// almost every task: eight of the nine workflow tasks (three per run)
// cold-replay from the beginning of history. The single warm task is the
// last run's terminal task: earlier tasks in that round are terminal and do
// not re-enter the cache, so its round-two entry survives until claimed.
#[test]
fn cache_bound_of_one_forces_cold_replays_for_interleaved_runs() {
    block_on(async {
        let (from_zero, max_cache_len) =
            run_interleaved_two_timer_workflows_with_cache_bound(1).await;
        assert_eq!(
            from_zero, 8,
            "all but the sole cache-resident task must cold-replay under a bound of one"
        );
        assert!(max_cache_len <= 1, "cache exceeded its bound of 1");
    });
}

// With a bound above the run count the same scenario replays from zero only
// for each run's initial task; timer tasks resume the cached futures.
#[test]
fn cache_bound_above_run_count_keeps_interleaved_runs_cached() {
    block_on(async {
        let (from_zero, max_cache_len) =
            run_interleaved_two_timer_workflows_with_cache_bound(1_000).await;
        assert_eq!(
            from_zero, 3,
            "only the initial task per run may replay from the beginning"
        );
        // All three non-terminal runs were cached simultaneously.
        assert_eq!(max_cache_len, 3);
    });
}

// Cold-replay from a crash after the second timer fired. Disable claim
// prefetch so a one-event chunk really does leave later commands unloaded.
async fn assert_skipped_timer_rejected(chunk: usize, replacement: impl durust::Workflow + Default) {
    let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
    let run = Client::new(backend.clone())
        .start_workflow::<two_timers_workflow>("wf/blocked", "workflows", unit())
        .await
        .unwrap();
    let build = || {
        Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .history_chunk_events(chunk)
            .nondeterminism_retry_backoff(Duration::from_millis(25))
    };
    let mut original = build().register_workflow(two_timers_workflow).build();
    for _ in 0..2 {
        assert!(original.run_workflow_once().await.unwrap());
        backend.inner.advance_time(Duration::from_millis(1));
        assert_eq!(original.run_timers_once().await.unwrap(), 1);
    }
    drop(original);
    let before = stream_all(&backend.inner, &run).await;
    let mut changed = build().register_workflow(replacement).build();
    let result = changed.run_workflow_once().await;
    assert!(
        matches!(&result, Err(durust::Error::Nondeterminism(m)) if m.contains("TimerStarted")),
        "{result:?}"
    );
    assert_eq!(stream_all(&backend.inner, &run).await, before);
    assert!(backend.signal_batch_requests().is_empty());
    let mut fixed = build().register_workflow(two_timers_workflow).build();
    assert!(!fixed.run_workflow_once().await.unwrap());
    backend.inner.advance_time(Duration::from_millis(25));
    assert!(fixed.run_workflow_once().await.unwrap());
    assert!(matches!(
        stream_all(&backend.inner, &run).await.last().unwrap().data,
        HistoryEventData::WorkflowCompleted { .. }
    ));
}

#[test]
fn terminal_with_leftover_command_events_is_nondeterminism() {
    block_on(assert_skipped_timer_rejected(128, one_timer_workflow));
}

#[test]
fn terminal_with_leftover_command_events_in_unloaded_chunks_is_nondeterminism() {
    block_on(assert_skipped_timer_rejected(1, one_timer_workflow));
}

#[test]
fn blocked_replay_cannot_skip_a_recorded_command() {
    for chunk in [1, 128] {
        block_on(assert_skipped_timer_rejected(
            chunk,
            signal_instead_of_second_timer,
        ));
    }
}

#[test]
fn get_version_returns_default_for_old_history_without_marker() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_original>("wf/version-old", "workflows", unit())
            .await
            .unwrap();
        let mut old_worker = version_worker(backend.clone(), version_original);
        assert!(old_worker.run_workflow_once().await.unwrap());
        assert!(old_worker.run_activity_once().await.unwrap());
        drop(old_worker);

        let mut patched_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(version_patched)
            .register_activity(version_activity_a)
            .register_activity(version_activity_b)
            .build();
        assert!(patched_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::VersionMarker(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("expected workflow completion");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "a");
    });
}

#[test]
fn patched_records_marker_and_takes_new_branch_for_new_history() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_patched>("wf/version-new", "workflows", unit())
            .await
            .unwrap();
        let mut worker = version_worker(backend.clone(), version_patched);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::VersionMarker(marker) = &history[1].data else {
            panic!("expected VersionMarker");
        };
        assert_eq!(marker.change_id, "replace-a-with-b");
        assert_eq!(marker.version, 1);
        assert_eq!(marker.command_id.seq, durust::CommandSeq(1));
        let scheduled = scheduled_activity(&history, 2);
        assert_eq!(
            scheduled.activity_name,
            ActivityName::new("tests.version-b")
        );
        assert_eq!(scheduled.command_id.seq, durust::CommandSeq(2));

        let versions = backend
            .workflow_change_versions(durust::provider::WorkflowChangeVersionsRequest {
                namespace: Namespace::default(),
                workflow_id: None,
                run_id: Some(run_id),
                change_id: Some("replace-a-with-b".to_owned()),
            })
            .await
            .unwrap();
        assert_eq!(versions.records.len(), 1);
        assert_eq!(
            versions.records[0].marker_kind,
            durust::provider::WorkflowChangeMarkerKind::Version
        );
        assert!(!versions.safe_to_remove());
    });
}

// `durust::now()` records the provider clock as a side-effect marker, so the
// value a task observed is the value every replay returns, and a later call
// records its own marker with the later clock.
#[durust::workflow(name = "tests.now-twice", version = 1)]
async fn now_twice_workflow(input: NumberInput) -> durust::Result<Vec<i64>> {
    let first = durust::now().await?;
    let doubled = durust::call_activity!(double(NumberInput { value: input.value }))
        .task_queue("activities")
        .await?;
    let second = durust::now().await?;
    Ok(vec![first.0, second.0, doubled as i64])
}

#[test]
fn now_is_recorded_once_per_call_and_stable_across_cold_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<now_twice_workflow>("wf/now-twice", "workflows", number(3))
            .await
            .unwrap();
        let mut worker = out_of_order_worker(backend.clone(), now_twice_workflow, None);
        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        backend.advance_time(Duration::from_secs(5));
        drop(worker);
        let mut replay_worker = out_of_order_worker(backend.clone(), now_twice_workflow, Some(1));
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let kinds = history
            .iter()
            .map(|event| event.data.event_type())
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            vec![
                HistoryEventType::WorkflowStarted,
                HistoryEventType::SideEffectMarker,
                HistoryEventType::ActivityScheduled,
                HistoryEventType::ActivityCompleted,
                HistoryEventType::SideEffectMarker,
                HistoryEventType::WorkflowCompleted,
            ]
        );
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!("expected WorkflowCompleted");
        };
        let values = durust::decode_payload::<Vec<i64>>(result).unwrap();
        assert_eq!(values[2], 6);
        assert_eq!(
            values[1] - values[0],
            5_000,
            "the second call observed the advanced clock"
        );
        // The recorded markers carry exactly the values the workflow returned.
        let recorded = history
            .iter()
            .filter_map(|event| match &event.data {
                HistoryEventData::SideEffectMarker(marker) => Some(
                    durust::decode_payload::<durust::TimestampMs>(&marker.value)
                        .unwrap()
                        .0,
                ),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(recorded, vec![values[0], values[1]]);
    });
}

// A durable API refusing the workflow's own value is a workflow-code fault,
// as it is in TypeScript: the task fails without committing and the run
// keeps its history.
#[durust::workflow(name = "tests.empty-side-effect-key", version = 1)]
async fn empty_side_effect_key_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = durust::side_effect("", move || input.value).await?;
    Ok(value)
}

#[test]
fn durable_api_refusing_a_value_fails_the_task_without_committing() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<empty_side_effect_key_workflow>(
                "wf/empty-side-effect-key",
                "workflows",
                number(4),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(empty_side_effect_key_workflow)
            .build();
        let err = worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::PayloadEncode(_)), "{err:?}");
        let metrics = worker.metrics();
        assert_eq!(metrics.workflow_tasks_faulted, 1);
        assert_eq!(metrics.workflow_tasks_committed, 0);
        let kinds = stream_all(&backend, &run_id)
            .await
            .iter()
            .map(|event| event.data.event_type())
            .collect::<Vec<_>>();
        assert_eq!(kinds, vec![HistoryEventType::WorkflowStarted]);
    });
}

// A marker past the first loaded chunk suspends without restarting replay.
#[durust::workflow(name = "tests.marker-after-activity-then-timer", version = 1)]
async fn marker_after_activity_then_timer_workflow(input: NumberInput) -> durust::Result<u64> {
    let doubled = durust::call_activity!(double(NumberInput { value: input.value }))
        .task_queue("activities")
        .await?;
    let bumped = durust::patched("after-activity").await?;
    durust::sleep(Duration::from_secs(1)).await?;
    Ok(doubled + u64::from(bumped))
}

#[test]
fn budgeted_recovery_streams_markers_without_restarting() {
    block_on(async {
        let inner = MemoryBackend::new();
        let backend = RecordingBackend::new(inner.clone()).without_claim_prefetch();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<marker_after_activity_then_timer_workflow>(
                "wf/budgeted-overrun",
                "workflows",
                number(5),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(marker_after_activity_then_timer_workflow)
            .register_activity(double)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        assert!(worker.run_workflow_once().await.unwrap());
        inner.advance_time(Duration::from_secs(1));
        assert_eq!(worker.run_timers_once().await.unwrap(), 1);
        drop(worker);
        backend.clear_stream_requests();

        // Six events of history with one-event quanta: the marker is event
        // four and must suspend across several loaded windows.
        let mut recovery_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(3)
            .recovery_replay_event_budget(1)
            .recovery_defer_delay(Duration::from_millis(1))
            .register_workflow(marker_after_activity_then_timer_workflow)
            .register_activity(double)
            .build();
        assert!(
            recovery_worker.run_workflow_once().await.unwrap(),
            "the recovery replay must commit, not defer"
        );
        let requests = backend.stream_requests();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.after_event_id == EventId::ZERO)
                .count(),
            1,
            "marker suspension must not restart at event zero: {requests:?}"
        );
        assert!(requests.iter().all(|r| r.max_events == 1));
        assert_eq!(requests.len(), 6, "each recorded event is read once");
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
            panic!(
                "expected WorkflowCompleted, found {:?}",
                history.last().unwrap().data
            );
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 11);
    });
}

// The output's `Serialize` impl reaches a durable API. Rust encodes the
// output under the context borrow, so the call trips the re-entrancy guard:
// the task fails without committing and the run keeps its history, which is
// what TypeScript commits for the same program.
#[derive(Clone, Debug, Deserialize)]
struct ReentrantOutput {
    value: u64,
}

impl Serialize for ReentrantOutput {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        drop(durust::patched("output-reentrant"));
        let bumped = self.value;
        serializer.serialize_u64(bumped)
    }
}

#[durust::workflow(name = "tests.output-reentrant", version = 1)]
async fn output_reentrant_workflow(input: NumberInput) -> durust::Result<ReentrantOutput> {
    Ok(ReentrantOutput { value: input.value })
}

#[test]
fn durable_call_from_output_serialize_fails_the_task_without_committing() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<output_reentrant_workflow>(
                "wf/output-reentrant",
                "workflows",
                number(4),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(output_reentrant_workflow)
            .build();
        let err = worker.run_workflow_once().await.unwrap_err();
        assert!(
            matches!(err, durust::Error::TaskPanic(ref message) if message.contains("not re-entrant")),
            "expected the re-entrancy guard, found {err:?}"
        );
        let metrics = worker.metrics();
        assert_eq!(metrics.workflow_tasks_panicked, 1);
        assert_eq!(metrics.workflow_tasks_committed, 0);
        let kinds = stream_all(&backend, &run_id)
            .await
            .iter()
            .map(|event| event.data.event_type())
            .collect::<Vec<_>>();
        assert_eq!(kinds, vec![HistoryEventType::WorkflowStarted]);
    });
}

async fn run_repeated_change_id_case(replay_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<version_repeated>("wf/version-repeated", "workflows", number(10))
        .await
        .unwrap();
    let mut worker = out_of_order_worker(backend.clone(), version_repeated, None);
    assert!(worker.run_workflow_once().await.unwrap());
    assert!(worker.run_activity_once().await.unwrap());
    if let Some(chunk_events) = replay_chunk_events {
        drop(worker);
        worker = out_of_order_worker(backend.clone(), version_repeated, Some(chunk_events));
    }
    assert!(worker.run_workflow_once().await.unwrap());
    let metrics = worker.metrics();
    assert_eq!(metrics.workflow_tasks_nondeterministic, 0);
    assert_eq!(metrics.workflow_tasks_panicked, 0);

    let history = stream_all(&backend, &run_id).await;
    let kinds = history
        .iter()
        .map(|event| event.data.event_type())
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            HistoryEventType::WorkflowStarted,
            HistoryEventType::VersionMarker,
            HistoryEventType::ActivityScheduled,
            HistoryEventType::ActivityCompleted,
            HistoryEventType::VersionMarker,
            HistoryEventType::WorkflowCompleted,
        ]
    );
    let markers = history
        .iter()
        .filter_map(|event| match &event.data {
            HistoryEventData::VersionMarker(marker) => Some((
                marker.change_id.as_str(),
                marker.command_id.seq.0,
                marker.version,
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(markers, vec![("repeat", 1, 1), ("repeat", 3, 1)]);
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("expected WorkflowCompleted");
    };
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 22);
}

#[test]
fn repeated_change_id_across_task_boundary_cached() {
    block_on(run_repeated_change_id_case(None));
}

#[test]
fn repeated_change_id_across_task_boundary_cold() {
    block_on(run_repeated_change_id_case(Some(usize::MAX)));
}

// Chunk size one puts the second marker's position at the end of every
// loaded window, so the replay overruns, reloads the full history, and still
// commits the same second marker.
#[test]
fn repeated_change_id_across_task_boundary_cold_single_event_chunks() {
    block_on(run_repeated_change_id_case(Some(1)));
}

#[test]
fn recorded_version_is_stable_across_streamed_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_patched>("wf/version-replay", "workflows", unit())
            .await
            .unwrap();
        let mut first_worker = version_worker(backend.clone(), version_patched);
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);

        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(version_patched)
            .register_activity(version_activity_a)
            .register_activity(version_activity_b)
            .build();
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .filter(|event| matches!(event.data, HistoryEventData::VersionMarker(_)))
                .count(),
            1
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("expected workflow completion");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "b");
    });
}

#[test]
fn unsupported_min_version_aborts_task_without_workflow_failed() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_patched>("wf/version-unsupported", "workflows", unit())
            .await
            .unwrap();
        let mut first_worker = version_worker(backend.clone(), version_patched);
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);

        let mut min_two_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .register_workflow(version_min_two)
            .register_activity(version_activity_b)
            .build();
        let err = min_two_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(
            err,
            durust::Error::UnsupportedWorkflowVersion { .. }
        ));
        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );
    });
}

#[test]
fn deprecate_patch_bridges_existing_patched_histories() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_patched>("wf/version-deprecated", "workflows", unit())
            .await
            .unwrap();
        let mut first_worker = version_worker(backend.clone(), version_patched);
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);

        let mut deprecated_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(version_deprecated)
            .register_activity(version_activity_b)
            .build();
        assert!(deprecated_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::DeprecatedPatchMarker(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("expected workflow completion");
        };
        assert_eq!(durust::decode_payload::<String>(result).unwrap(), "b");
    });
}

#[test]
fn deprecate_patch_records_bridge_marker_for_new_histories() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_deprecated>("wf/version-deprecated-new", "workflows", unit())
            .await
            .unwrap();
        let mut worker = version_worker(backend.clone(), version_deprecated);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::DeprecatedPatchMarker(marker) = &history[1].data else {
            panic!("expected DeprecatedPatchMarker");
        };
        assert_eq!(marker.patch_id, "replace-a-with-b");
        assert_eq!(marker.command_id.seq, durust::CommandSeq(1));
        let scheduled = scheduled_activity(&history, 2);
        assert_eq!(
            scheduled.activity_name,
            ActivityName::new("tests.version-b")
        );

        let versions = backend
            .workflow_change_versions(durust::provider::WorkflowChangeVersionsRequest {
                namespace: Namespace::default(),
                workflow_id: None,
                run_id: Some(run_id),
                change_id: Some("replace-a-with-b".to_owned()),
            })
            .await
            .unwrap();
        assert_eq!(
            versions.records[0].marker_kind,
            durust::provider::WorkflowChangeMarkerKind::DeprecatedPatch
        );
    });
}

#[test]
fn removing_patch_bridge_too_early_is_nondeterministic() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<version_patched>("wf/version-removed-too-early", "workflows", unit())
            .await
            .unwrap();
        let mut first_worker = version_worker(backend.clone(), version_patched);
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);

        let mut removed_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .register_workflow(version_removed)
            .register_activity(version_activity_b)
            .build();
        let err = removed_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Nondeterminism(_)));
        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );
    });
}

#[test]
fn workflow_default_activity_options_apply_to_scheduled_activity() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<default_activity_options_workflow>(
                "wf/default-activity-options",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("preferred-activities")
            .register_workflow(default_activity_options_workflow)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let scheduled = scheduled_activity(&history, 1);
        assert_eq!(scheduled.task_queue, TaskQueue::new("preferred-activities"));
        assert_eq!(
            scheduled.retry_policy,
            durust::RetryPolicy::exponential().max_attempts(5)
        );

        let unclaimable_on_worker_fallback = backend
            .claim_activity_task(
                WorkerId::new("fallback-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap();
        assert!(unclaimable_on_worker_fallback.is_none());
    });
}

#[test]
fn per_call_activity_options_override_workflow_defaults() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<override_activity_options_workflow>(
                "wf/override-activity-options",
                "workflows",
                number(10),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("fallback-activities")
            .register_workflow(override_activity_options_workflow)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let scheduled = scheduled_activity(&history, 1);
        assert_eq!(scheduled.task_queue, TaskQueue::new("override-activities"));
        assert_eq!(scheduled.retry_policy, durust::RetryPolicy::none());
    });
}

#[test]
fn durust_errors_are_serializable_with_failure_details() {
    let error = durust::Error::non_retryable("tests.validation", "validation failed")
        .with_details(&NumberInput { value: 42 })
        .unwrap();
    let bytes = rmp_serde::to_vec_named(&error).unwrap();
    let decoded: durust::Error = rmp_serde::from_slice(&bytes).unwrap();
    assert_eq!(decoded, error);

    let durust::Error::Application(failure) = decoded else {
        panic!("expected application failure");
    };
    assert!(failure.non_retryable);
    let details = failure.details.expect("failure details");
    assert_eq!(
        durust::decode_payload::<NumberInput>(&details).unwrap(),
        NumberInput { value: 42 }
    );
}

#[test]
fn workflow_default_activity_options_survive_cached_wake_and_crash_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<cached_default_activity_options_workflow>(
                "wf/cached-default-activity-options",
                "workflows",
                number(4),
            )
            .await
            .unwrap();
        let mut cached_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("sticky-activities")
            .register_workflow(cached_default_activity_options_workflow)
            .register_activity(double)
            .build();

        assert!(cached_worker.run_workflow_once().await.unwrap());
        assert!(cached_worker.run_activity_once().await.unwrap());
        assert!(cached_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let second = scheduled_activity(&history, 3);
        assert_eq!(second.task_queue, TaskQueue::new("sticky-activities"));
        assert_eq!(
            second.retry_policy,
            durust::RetryPolicy::exponential().max_attempts(7)
        );

        drop(cached_worker);
        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("sticky-activities")
            .history_chunk_events(1)
            .register_workflow(cached_default_activity_options_workflow)
            .register_activity(double)
            .build();
        assert!(replay_worker.run_activity_once().await.unwrap());
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 6);
        let HistoryEventData::WorkflowCompleted { result } = &history[5].data else {
            panic!("workflow did not complete after replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 16);
    });
}

#[test]
fn query_projection_reads_latest_committed_publish_without_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<query_projection_workflow>(
                "wf/query-projection",
                "workflows",
                number(41),
            )
            .await
            .unwrap();
        assert_eq!(
            client
                .query_projection::<query_projection_workflow>("wf/query-projection")
                .await
                .unwrap(),
            None
        );

        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(query_projection_workflow)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());

        let view = client
            .query_projection::<query_projection_workflow>("wf/query-projection")
            .await
            .unwrap()
            .expect("committed projection");
        assert_eq!(
            view,
            QueryView {
                status: "started".to_owned(),
                value: 41,
            }
        );
        assert_eq!(query_status(&view), "started");

        client
            .signal_workflow(
                "wf/query-projection",
                "advance",
                "signal/query/advance",
                "done",
            )
            .await
            .unwrap();
        let claimed = backend
            .claim_workflow_task(
                WorkerId::new("query-concurrent-reader"),
                ClaimWorkflowTaskOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("workflows"),
                    registered_workflow_types: vec![WorkflowType::new("tests.query-projection", 1)],
                    lease_duration: Duration::from_secs(30),
                    shard_filter: None,
                },
            )
            .await
            .unwrap()
            .expect("signal-ready workflow task");
        let still_committed = client
            .query_projection::<query_projection_workflow>("wf/query-projection")
            .await
            .unwrap()
            .expect("committed projection");
        assert_eq!(still_committed.status, "started");
        backend
            .release_workflow_task(
                claimed.claim,
                durust::provider::WorkflowTaskRelease::immediate(),
            )
            .await
            .unwrap();

        assert!(worker.run_workflow_once().await.unwrap());
        let view = client
            .query_projection::<query_projection_workflow>("wf/query-projection")
            .await
            .unwrap()
            .expect("updated projection");
        assert_eq!(
            view,
            QueryView {
                status: "done".to_owned(),
                value: 42,
            }
        );

        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history.last().expect("terminal event").data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    });
}

#[test]
fn provider_configured_json_codec_round_trips_typed_runtime_apis() {
    block_on(async {
        let backend = MemoryBackend::with_payload_storage(
            durust::PayloadStorageConfig::new().codec(durust::CodecId::Json),
        );
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<provider_json_codec_workflow>(
                "wf/provider-json-codec",
                "json-workflows",
                number(21),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("json-workflows")
            .activity_task_queue("json-activities")
            .register_workflow(provider_json_codec_workflow)
            .register_activity(double)
            .build();

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowStarted { input, .. } = &history[0].data else {
            panic!("expected WorkflowStarted");
        };
        assert_eq!(input.codec(), durust::CodecId::Json);
        assert_eq!(
            durust::decode_payload::<NumberInput>(input).unwrap(),
            NumberInput { value: 21 }
        );

        assert!(worker.run_workflow_once().await.unwrap());
        let query = backend
            .query_projection(durust::provider::QueryProjectionRequest {
                namespace: Namespace::default(),
                workflow_id: durust::WorkflowId::new("wf/provider-json-codec"),
            })
            .await
            .unwrap();
        let durust::provider::QueryProjectionOutcome::Found { payload, .. } = query else {
            panic!("expected started query projection");
        };
        assert_eq!(payload.codec(), durust::CodecId::Json);
        assert_eq!(
            durust::decode_payload::<QueryView>(&payload).unwrap(),
            QueryView {
                status: "started".to_owned(),
                value: 21,
            }
        );
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::ActivityScheduled(scheduled) = &history[1].data else {
            panic!("expected ActivityScheduled");
        };
        assert_eq!(scheduled.input.codec(), durust::CodecId::Json);
        assert_eq!(
            durust::decode_payload::<NumberInput>(&scheduled.input).unwrap(),
            NumberInput { value: 21 }
        );

        assert!(worker.run_activity_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::ActivityCompleted(completed) = &history[2].data else {
            panic!("expected ActivityCompleted");
        };
        assert_eq!(completed.result.codec(), durust::CodecId::Json);
        assert_eq!(
            durust::decode_payload::<u64>(&completed.result).unwrap(),
            42
        );

        assert!(worker.run_workflow_once().await.unwrap());
        client
            .signal_workflow(
                "wf/provider-json-codec",
                "advance",
                "signal/provider-json-codec/advance",
                "done",
            )
            .await
            .unwrap();
        let signal = backend
            .read_signal_inbox(durust::provider::ReadSignalInboxRequest {
                run_id: run_id.clone(),
                signal_name: durust::SignalName::new("advance"),
            })
            .await
            .unwrap()
            .expect("signal payload");
        assert_eq!(signal.payload.codec(), durust::CodecId::Json);
        assert_eq!(
            durust::decode_payload::<String>(&signal.payload).unwrap(),
            "done"
        );

        assert!(worker.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::SignalConsumed(consumed) = &history[3].data else {
            panic!("expected SignalConsumed");
        };
        assert_eq!(consumed.payload.codec(), durust::CodecId::Json);
        let HistoryEventData::WorkflowCompleted { result } = &history[4].data else {
            panic!("expected WorkflowCompleted");
        };
        assert_eq!(result.codec(), durust::CodecId::Json);
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 43);

        let view = client
            .query_projection::<provider_json_codec_workflow>("wf/provider-json-codec")
            .await
            .unwrap()
            .expect("updated projection");
        assert_eq!(
            view,
            QueryView {
                status: "done".to_owned(),
                value: 42,
            }
        );
    });
}

#[test]
fn continue_as_new_starts_fresh_run_with_compacted_input() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let first_run_id = client
            .start_workflow::<continue_as_new_workflow>(
                "wf/continue-as-new",
                "workflows",
                ContinueInput {
                    remaining: 2,
                    total: 10,
                },
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(continue_as_new_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let second_run_id = client
            .start_workflow::<continue_as_new_workflow>(
                "wf/continue-as-new",
                "workflows",
                ContinueInput {
                    remaining: 99,
                    total: 99,
                },
            )
            .await
            .unwrap();
        assert_ne!(first_run_id, second_run_id);

        assert!(worker.run_workflow_once().await.unwrap());
        let third_run_id = client
            .start_workflow::<continue_as_new_workflow>(
                "wf/continue-as-new",
                "workflows",
                ContinueInput {
                    remaining: 99,
                    total: 99,
                },
            )
            .await
            .unwrap();
        assert_ne!(second_run_id, third_run_id);

        assert!(worker.run_workflow_once().await.unwrap());
        assert!(!worker.run_workflow_once().await.unwrap());

        let first_history = stream_all(&backend, &first_run_id).await;
        assert_eq!(first_history.len(), 2);
        let HistoryEventData::WorkflowContinuedAsNew { input } = &first_history[1].data else {
            panic!("expected first run to continue as new");
        };
        assert_eq!(
            durust::decode_payload::<ContinueInput>(input).unwrap(),
            ContinueInput {
                remaining: 1,
                total: 11
            }
        );

        let final_history = stream_all(&backend, &third_run_id).await;
        assert_eq!(final_history.len(), 2);
        let HistoryEventData::WorkflowStarted { input, .. } = &final_history[0].data else {
            panic!("expected compacted start input");
        };
        assert_eq!(
            durust::decode_payload::<ContinueInput>(input).unwrap(),
            ContinueInput {
                remaining: 0,
                total: 12
            }
        );
        let HistoryEventData::WorkflowCompleted { result } = &final_history[1].data else {
            panic!("expected final run completion");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 12);
    });
}

#[test]
fn query_projection_survives_until_continued_run_publishes_replacement() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        client
            .start_workflow::<continue_query_workflow>(
                "wf/continue-query",
                "workflows",
                ContinueInput {
                    remaining: 1,
                    total: 20,
                },
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(continue_query_workflow)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let continuing = client
            .query_projection::<continue_query_workflow>("wf/continue-query")
            .await
            .unwrap()
            .expect("projection from continued run");
        assert_eq!(
            continuing,
            QueryView {
                status: "continuing".to_owned(),
                value: 20,
            }
        );

        assert!(worker.run_workflow_once().await.unwrap());
        let done = client
            .query_projection::<continue_query_workflow>("wf/continue-query")
            .await
            .unwrap()
            .expect("replacement projection");
        assert_eq!(
            done,
            QueryView {
                status: "done".to_owned(),
                value: 21,
            }
        );
    });
}

#[test]
fn parent_waits_for_child_that_continues_as_new() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let parent_run_id = client
            .start_workflow::<parent_waits_continued_child>(
                "wf/parent-continued-child",
                "workflows",
                ContinueInput {
                    remaining: 1,
                    total: 30,
                },
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(parent_waits_continued_child)
            .register_workflow(continued_child_workflow)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.child_workflow_starts_dispatched, 0);
        assert!(stats.workflow_tasks >= 4);

        let parent_history = stream_all(&backend, &parent_run_id).await;
        assert!(
            parent_history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ChildWorkflowCompleted(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } =
            &parent_history.last().expect("parent terminal").data
        else {
            panic!("parent did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 31);
    });
}

#[test]
fn timer_fires_after_virtual_time_and_replays_after_worker_crash() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<sleep_then_return>("wf/timer-recovery", "workflows", number(50))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(sleep_then_return)
            .build();

        assert!(first_worker.run_workflow_once().await.unwrap());
        assert_eq!(first_worker.run_timers_once().await.unwrap(), 0);
        backend.advance_time(Duration::from_millis(49));
        assert_eq!(first_worker.run_timers_once().await.unwrap(), 0);
        drop(first_worker);

        backend.advance_time(Duration::from_millis(1));
        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(sleep_then_return)
            .build();
        assert_eq!(recovered_worker.run_timers_once().await.unwrap(), 1);
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(history[1].data, HistoryEventData::TimerStarted(_)));
        assert!(matches!(history[2].data, HistoryEventData::TimerFired(_)));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("timer workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 51);
    });
}

#[test]
fn failed_activity_records_failure_and_workflow_failure_on_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<failing_activity_workflow>("wf/activity-failure", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(failing_activity_workflow)
            .register_activity(fail_activity)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        drop(worker);

        let mut replay_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(failing_activity_workflow)
            .register_activity(fail_activity)
            .build();
        assert!(replay_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        let HistoryEventData::ActivityFailed(failed) = &history[2].data else {
            panic!("expected ActivityFailed");
        };
        assert!(failed.failure.message.contains("boom"));
        let HistoryEventData::WorkflowFailed { failure } = &history[3].data else {
            panic!("expected WorkflowFailed");
        };
        assert!(failure.message.contains("boom"));
    });
}

#[test]
fn retryable_activity_failure_does_not_append_failure_history() {
    block_on(async {
        *FLAKY_ATTEMPTS.lock().unwrap() = 0;
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<retry_activity_workflow>("wf/activity-retry", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(retry_activity_workflow)
            .register_activity(flaky_activity)
            .build();

        // The first attempt fails; the exponential backoff hides the retry
        // until virtual time passes its visibility deadline, so the worker
        // goes idle after one activity task.
        let first_pass = worker.run_until_idle().await.unwrap();
        assert_eq!(first_pass.activity_tasks, 1);
        assert_eq!(*FLAKY_ATTEMPTS.lock().unwrap(), 1);
        backend.advance_time(Duration::from_secs(1));
        let second_pass = worker.run_until_idle().await.unwrap();
        assert_eq!(
            first_pass.workflow_tasks + second_pass.workflow_tasks,
            2,
            "one scheduling task and one completion task"
        );
        assert_eq!(second_pass.activity_tasks, 1);
        assert_eq!(*FLAKY_ATTEMPTS.lock().unwrap(), 2);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        assert!(!history.iter().any(|event| matches!(
            event.data,
            HistoryEventData::ActivityFailed(_) | HistoryEventData::WorkflowFailed { .. }
        )));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("retry workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 7);
    });
}

#[test]
fn non_retryable_activity_failure_skips_retries_and_restores_failure() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<non_retryable_activity_workflow>(
                "wf/activity-non-retryable",
                "workflows",
                unit(),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(non_retryable_activity_workflow)
            .register_activity(non_retryable_activity)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 2);
        assert_eq!(stats.activity_tasks, 1);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        let HistoryEventData::ActivityFailed(failed) = &history[2].data else {
            panic!("expected ActivityFailed");
        };
        assert_eq!(failed.failure.error_type, "tests.validation");
        assert_eq!(failed.failure.message, "validation failed");
        assert!(failed.failure.non_retryable);
        let HistoryEventData::WorkflowFailed { failure } = &history[3].data else {
            panic!("expected WorkflowFailed");
        };
        assert_eq!(failure.error_type, "tests.validation");
        assert_eq!(failure.message, "validation failed");
        assert!(failure.non_retryable);
    });
}

#[test]
fn activity_timeout_records_timeout_and_fails_workflow_on_replay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<timeout_activity_workflow>(
                "wf/activity-timeout",
                "workflows",
                number(5),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(timeout_activity_workflow)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        // Start-to-close is measured from the claim, so the attempt is claimed
        // (and left running) before its deadline can lapse.
        backend
            .claim_activity_task(
                WorkerId::new("timeout-holder"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("tests.double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("scheduled activity");
        backend.advance_time(Duration::from_millis(9));
        assert_eq!(worker.run_activity_timeouts_once().await.unwrap(), 0);
        backend.advance_time(Duration::from_millis(1));
        assert_eq!(worker.run_activity_timeouts_once().await.unwrap(), 1);
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        let HistoryEventData::ActivityTimedOut(timed_out) = &history[2].data else {
            panic!("expected ActivityTimedOut");
        };
        assert!(timed_out.message.contains("timed out"));
        let HistoryEventData::WorkflowFailed { failure } = &history[3].data else {
            panic!("expected WorkflowFailed");
        };
        assert!(failure.message.contains("timed out"));
    });
}

#[test]
fn signal_before_wait_buffers_and_completes_without_extra_task() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<await_signal>("wf/signal-before", "workflows", unit())
            .await
            .unwrap();
        let outcome = client
            .signal_workflow("wf/signal-before", "ready", "signal-before-1", "buffered")
            .await
            .unwrap();
        assert_eq!(outcome, durust::provider::SignalWorkflowOutcome::Accepted);
        let duplicate = client
            .signal_workflow("wf/signal-before", "ready", "signal-before-1", "ignored")
            .await
            .unwrap();
        assert_eq!(
            duplicate,
            durust::provider::SignalWorkflowOutcome::Duplicate
        );

        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(await_signal)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(matches!(
            history[1].data,
            HistoryEventData::SignalConsumed(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[2].data else {
            panic!("signal workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "buffered"
        );
    });
}

#[test]
fn signal_after_wait_wakes_and_consumes_atomically() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<await_signal>("wf/signal-after", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .register_workflow(await_signal)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        let waiting_history = stream_all(&backend, &run_id).await;
        assert_eq!(waiting_history.len(), 1);

        let outcome = client
            .signal_workflow("wf/signal-after", "ready", "signal-after-1", "delivered")
            .await
            .unwrap();
        assert_eq!(outcome, durust::provider::SignalWorkflowOutcome::Accepted);
        assert!(worker.run_workflow_once().await.unwrap());
        assert!(!worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        let HistoryEventData::SignalConsumed(consumed) = &history[1].data else {
            panic!("expected SignalConsumed");
        };
        assert_eq!(consumed.signal_id, durust::SignalId::new("signal-after-1"));
        let HistoryEventData::WorkflowCompleted { result } = &history[2].data else {
            panic!("signal workflow did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "delivered"
        );
    });
}

#[test]
fn worker_loop_runs_workflow_and_activity_until_idle() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/loop", "workflows", number(8))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("loop-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 2);
        assert_eq!(stats.activity_tasks, 1);

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 17);
    });
}

#[test]
fn configured_local_activity_preference_runs_before_remote_worker_can_claim() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/local-activity", "workflows", number(5))
            .await
            .unwrap();
        let mut workflow_worker = Worker::builder(backend.clone())
            .worker_id("workflow-with-local-activity")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .max_local_activities_per_workflow_task(1)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        let mut remote_worker = Worker::builder(backend.clone())
            .worker_id("remote-activity-worker")
            .workflow_task_queue("unused")
            .activity_task_queue("activities")
            .register_activity(double)
            .build();

        assert!(workflow_worker.run_workflow_once().await.unwrap());
        let history_after_local = stream_all(&backend, &run_id).await;
        assert_eq!(history_after_local.len(), 3);
        assert!(matches!(
            history_after_local[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(matches!(
            history_after_local[2].data,
            HistoryEventData::ActivityCompleted(_)
        ));
        assert!(!remote_worker.run_activity_once().await.unwrap());

        assert!(workflow_worker.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete after local activity");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 11);
    });
}

#[test]
fn zero_local_activity_capacity_falls_back_to_remote_worker() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/remote-fallback", "workflows", number(6))
            .await
            .unwrap();
        let mut workflow_worker = Worker::builder(backend.clone())
            .worker_id("workflow-without-local-capacity")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .max_local_activities_per_workflow_task(0)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        let mut remote_worker = Worker::builder(backend.clone())
            .worker_id("remote-fallback-worker")
            .workflow_task_queue("unused")
            .activity_task_queue("activities")
            .register_activity(double)
            .build();

        assert!(workflow_worker.run_workflow_once().await.unwrap());
        let history_after_schedule = stream_all(&backend, &run_id).await;
        assert_eq!(history_after_schedule.len(), 2);
        assert!(matches!(
            history_after_schedule[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));
        assert!(remote_worker.run_activity_once().await.unwrap());
        assert!(workflow_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete after remote fallback");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 13);
    });
}

#[test]
fn activity_map_workflow_runs_with_compact_history() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_map_sum>(
                "wf/activity-map-sum",
                "workflows",
                values(vec![1, 2, 3]),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .register_workflow(activity_map_sum)
            .register_activity(map_double)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 2);
        assert_eq!(stats.activity_tasks, 3);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityMapScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityMapCompleted(_)
        ));
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityCompleted(_)))
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("activity map workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 12);
    });
}

#[test]
fn child_workflow_map_runs_with_compact_parent_history() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_workflow_map_sum>(
                "wf/child-workflow-map-sum",
                "workflows",
                values(vec![1, 2, 3]),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(child_workflow_map_sum)
            .register_workflow(child_double_workflow)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 5);
        assert_eq!(stats.activity_tasks, 0);

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ChildWorkflowMapScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ChildWorkflowMapCompleted(_)
        ));
        assert!(!history.iter().any(|event| matches!(
            event.data,
            HistoryEventData::ChildWorkflowStarted(_)
                | HistoryEventData::ChildWorkflowCompleted(_)
                | HistoryEventData::ChildWorkflowFailed(_)
                | HistoryEventData::ChildWorkflowCancelled(_)
        )));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("child workflow map workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 12);
    });
}

#[test]
fn child_workflow_map_replay_rejects_changed_fingerprint_fields() {
    block_on(async {
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "child-type",
            child_workflow_map_sum_changed_child_type,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "input-manifest",
            child_workflow_map_sum_changed_input_manifest,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "prefix",
            child_workflow_map_sum_changed_prefix,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "task-queue",
            child_workflow_map_sum_changed_task_queue,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "max-in-flight",
            child_workflow_map_sum_changed_max_in_flight,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "parent-close-policy",
            child_workflow_map_sum_changed_parent_close_policy,
        )
        .await;
        assert_child_workflow_map_replay_change_is_nondeterministic(
            "failure-mode",
            child_workflow_map_sum_changed_failure_mode,
        )
        .await;
    });
}

async fn assert_child_workflow_map_replay_change_is_nondeterministic<W>(
    case: &str,
    changed_workflow: W,
) where
    W: durust::Workflow<Input = ValuesInput, Output = u64> + Default,
{
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<child_workflow_map_sum>(
            format!("wf/child-workflow-map-replay/{case}"),
            "workflows",
            values(vec![1, 2]),
        )
        .await
        .unwrap();
    let mut original_worker = Worker::builder(backend.clone())
        .worker_id(format!("original-child-map-{case}"))
        .workflow_task_queue("workflows")
        .register_workflow(child_workflow_map_sum)
        .build();
    assert!(original_worker.run_workflow_once().await.unwrap());

    let after_schedule = stream_all(&backend, &run_id).await;
    assert_eq!(after_schedule.len(), 2);
    assert!(matches!(
        after_schedule[1].data,
        HistoryEventData::ChildWorkflowMapScheduled(_)
    ));

    // Both admitted children started inside the scheduling commit.
    assert_eq!(
        original_worker
            .run_child_workflow_starts_once()
            .await
            .unwrap(),
        0
    );
    drop(original_worker);

    let mut child_worker = Worker::builder(backend.clone())
        .worker_id(format!("child-map-child-{case}"))
        .workflow_task_queue("workflows")
        .register_workflow(child_double_workflow)
        .build();
    let child_stats = child_worker.run_until_idle().await.unwrap();
    assert_eq!(child_stats.workflow_tasks, 2);
    drop(child_worker);

    let before_changed_replay = stream_all(&backend, &run_id).await;
    assert!(
        before_changed_replay
            .iter()
            .any(|event| { matches!(event.data, HistoryEventData::ChildWorkflowMapCompleted(_)) })
    );
    assert!(
        !before_changed_replay
            .iter()
            .any(|event| matches!(event.data, HistoryEventData::WorkflowCompleted { .. }))
    );

    let mut changed_worker = Worker::builder(backend.clone())
        .worker_id(format!("changed-child-map-{case}"))
        .workflow_task_queue("workflows")
        .history_chunk_events(1)
        .register_workflow(changed_workflow)
        .build();
    let err = changed_worker.run_workflow_once().await.unwrap_err();
    assert!(
        matches!(err, durust::Error::Nondeterminism(_)),
        "{case} should be nondeterministic, got {err:?}"
    );

    let history = stream_all(&backend, &run_id).await;
    assert!(
        !history
            .iter()
            .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
    );
    assert!(
        !history
            .iter()
            .any(|event| matches!(event.data, HistoryEventData::WorkflowCompleted { .. }))
    );
}

#[test]
fn configured_local_activity_preference_applies_to_activity_map_items() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_map_sum>(
                "wf/local-activity-map",
                "workflows",
                values(vec![1, 2, 3]),
            )
            .await
            .unwrap();
        let mut workflow_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .max_local_activities_per_workflow_task(2)
            .register_workflow(activity_map_sum)
            .register_activity(map_double)
            .build();

        assert!(workflow_worker.run_workflow_once().await.unwrap());
        let remote_item = backend
            .claim_activity_task(
                WorkerId::new("remote-map-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("map-activities"),
                    registered_activity_names: vec![ActivityName::new("tests.map-double")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap()
            .expect("remaining map item after local slots");
        let map_item = remote_item.task.map_item.as_ref().expect("map item");
        assert_eq!(map_item.item_ordinal, 2);
        assert_eq!(
            durust::decode_payload::<NumberInput>(&remote_item.task.input)
                .unwrap()
                .value,
            3
        );

        backend
            .complete_activity(CompleteActivityRequest {
                claim: remote_item.claim,
                result: durust::encode_payload(&6_u64).unwrap(),
            })
            .await
            .unwrap();
        assert!(workflow_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("activity map workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 12);
    });
}

#[test]
fn worker_crash_recovers_by_streaming_history() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/replay", "workflows", number(7))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("worker-before-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);

        let mut recovered_worker = Worker::builder(backend.clone())
            .worker_id("worker-after-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("workflow did not complete after replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 15);
    });
}

#[test]
fn recovery_replays_prefetched_history_in_configured_chunks() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/chunked-replay", "workflows", number(5))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        backend.clear_stream_requests();

        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());
        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
    });
}

#[test]
fn cached_workflow_wake_uses_prefetched_tail() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/cached-wake", "workflows", number(6))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        backend.clear_stream_requests();

        assert!(worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());
        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
    });
}

#[test]
fn cached_workflow_wake_ignores_cold_recovery_saturation() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>(
                "wf/cached-recovery-saturated",
                "workflows",
                number(6),
            )
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .max_concurrent_recoveries(0)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        assert!(worker.run_workflow_once().await.unwrap());
        assert!(worker.run_activity_once().await.unwrap());
        backend.clear_stream_requests();

        assert!(worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());
        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
    });
}

#[test]
fn cold_recovery_defers_before_streaming_when_admission_is_unavailable() {
    block_on(async {
        let inner = MemoryBackend::new();
        let backend = RecordingBackend::new(inner.clone());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/recovery-admission", "workflows", number(7))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        backend.clear_stream_requests();

        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .max_concurrent_recoveries(0)
            .recovery_defer_delay(Duration::from_millis(25))
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());
        let hidden = backend
            .claim_workflow_task(
                WorkerId::new("before-recovery-admission-delay"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(hidden.is_none());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );

        inner.advance_time(Duration::from_millis(40));
        let visible = backend
            .claim_workflow_task(
                WorkerId::new("after-recovery-admission-delay"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(visible.is_some());
    });
}

#[test]
fn cold_recovery_event_quantum_preserves_progress() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/recovery-event-budget", "workflows", number(5))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        backend.clear_stream_requests();

        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .recovery_replay_event_budget(1)
            .recovery_defer_delay(Duration::from_millis(25))
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );

        let hidden = backend
            .claim_workflow_task(
                WorkerId::new("before-recovery-budget-delay"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(hidden.is_none());
    });
}

#[test]
fn cold_recovery_byte_quantum_preserves_progress() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/recovery-byte-budget", "workflows", number(5))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        backend.clear_stream_requests();

        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_bytes(usize::MAX)
            .recovery_replay_byte_budget(1)
            .recovery_defer_delay(Duration::from_millis(25))
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        assert!(backend.stream_requests().is_empty());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );
    });
}

#[test]
fn provider_backpressure_defers_cold_recovery_without_workflow_failure() {
    block_on(async {
        let inner = MemoryBackend::new();
        let backend = RecordingBackend::new(inner.clone()).without_claim_prefetch();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/recovery-backpressure", "workflows", number(9))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        backend.clear_stream_requests();
        backend.backpressure_next_replay_stream(Duration::from_millis(25));

        let mut recovered_worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );

        let hidden = backend
            .claim_workflow_task(
                WorkerId::new("before-provider-backpressure-delay"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(hidden.is_none());

        inner.advance_time(Duration::from_millis(40));
        let visible = backend
            .claim_workflow_task(
                WorkerId::new("after-provider-backpressure-delay"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(visible.is_some());
    });
}

// Builds a two-slot batch worker so run_workflow_batch_once takes the batched
// claim/prepare/commit path instead of delegating to run_workflow_once.
fn batch_error_worker(backend: RecordingBackend) -> Worker<RecordingBackend> {
    Worker::builder(backend)
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .max_concurrent_workflow_tasks(2)
        .workflow_task_prefetch_limit(2)
        .workflow_task_commit_batch_size(2)
        .register_workflow(double_plus_one)
        .register_activity(double)
        .build()
}

#[test]
fn claim_is_released_when_current_time_fails_before_prepare() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/current-time-error", "workflows", number(9))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        backend.fail_next_current_time();
        let err = worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Backend(_)));

        // The failed prepare released its claim immediately: the task is
        // claimable again without waiting for lease expiry.
        let reclaimed = backend
            .claim_workflow_task(
                WorkerId::new("after-current-time-error"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap()
            .expect("claim released by failed prepare");
        backend
            .release_workflow_task(
                reclaimed.claim,
                durust::provider::WorkflowTaskRelease::immediate(),
            )
            .await
            .unwrap();

        worker.run_until_idle().await.unwrap();
        let history = stream_all(&backend, &run_id).await;
        assert!(matches!(
            history.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    });
}

// Drives a workflow through its first task and activity with one worker, then
// injects `inject` before a fresh worker's cold recovery and asserts the error
// surfaced without stranding the claim or the single recovery slot: the same
// worker must afterwards recover and complete the run unaided.
async fn cold_recovery_error_releases_claim_and_recovery_slot(
    inject: impl FnOnce(&RecordingBackend),
    chunk_events: usize,
    claim_prefetch: bool,
) {
    let mut backend = RecordingBackend::new(MemoryBackend::new());
    if !claim_prefetch {
        backend = backend.without_claim_prefetch();
    }
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<double_plus_one>("wf/cold-recovery-error", "workflows", number(9))
        .await
        .unwrap();
    let mut first_worker = Worker::builder(backend.clone())
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .register_workflow(double_plus_one)
        .register_activity(double)
        .build();
    assert!(first_worker.run_workflow_once().await.unwrap());
    assert!(first_worker.run_activity_once().await.unwrap());
    drop(first_worker);

    let mut recovered_worker = Worker::builder(backend.clone())
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .history_chunk_events(chunk_events)
        .max_concurrent_recoveries(1)
        .recovery_defer_delay(Duration::from_millis(1))
        .register_workflow(double_plus_one)
        .register_activity(double)
        .build();

    inject(&backend);
    let err = recovered_worker.run_workflow_once().await.unwrap_err();
    assert!(matches!(err, durust::Error::Backend(_)));

    // A leaked claim would keep the run unclaimable (its lease never expires
    // under virtual time) and a leaked recovery slot would defer every future
    // cold recovery, so completing here proves both were released.
    recovered_worker.run_until_idle().await.unwrap();
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history.last().unwrap().data,
        HistoryEventData::WorkflowCompleted { .. }
    ));
}

#[test]
fn cold_recovery_stream_error_releases_claim_and_recovery_slot() {
    block_on(async {
        // Without claim prefetch every chunk is streamed, so the fault fires
        // on the first history read of the cold recovery.
        cold_recovery_error_releases_claim_and_recovery_slot(
            |backend| backend.fail_next_replay_stream(),
            1,
            false,
        )
        .await;
    });
}

#[test]
fn cold_recovery_hydrate_error_releases_claim_and_recovery_slot() {
    block_on(async {
        cold_recovery_error_releases_claim_and_recovery_slot(
            |backend| backend.fail_hydrate_payload_calls(1),
            128,
            true,
        )
        .await;
    });
}

#[test]
fn batch_prepare_error_releases_failed_claim_and_still_commits_neighbors() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_a = client
            .start_workflow::<double_plus_one>("wf/batch-prepare-a", "workflows", number(1))
            .await
            .unwrap();
        let run_b = client
            .start_workflow::<double_plus_one>("wf/batch-prepare-b", "workflows", number(2))
            .await
            .unwrap();
        let mut worker = batch_error_worker(backend.clone());

        // The first claimed task (run a, lowest run id) fails its input
        // hydration during prepare; its batch neighbor must still commit.
        backend.fail_hydrate_payload_calls(1);
        let err = worker.run_workflow_batch_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Backend(_)));

        let history_a = stream_all(&backend, &run_a).await;
        assert_eq!(history_a.len(), 1);
        let history_b = stream_all(&backend, &run_b).await;
        assert_eq!(history_b.len(), 2);
        assert!(matches!(
            history_b[1].data,
            HistoryEventData::ActivityScheduled(_)
        ));

        // The failed task's claim was released, so the worker finishes both
        // workflows without any lease expiry.
        worker.run_until_idle().await.unwrap();
        for run_id in [&run_a, &run_b] {
            let history = stream_all(&backend, run_id).await;
            assert!(matches!(
                history.last().unwrap().data,
                HistoryEventData::WorkflowCompleted { .. }
            ));
        }
    });
}

#[test]
fn pending_read_cannot_block_its_own_batch_commit_or_claim_release() {
    #[derive(Clone, Copy, Debug)]
    enum Outcome {
        Commit,
        RejectItem,
        RejectBatch,
    }

    for outcome in [Outcome::Commit, Outcome::RejectItem, Outcome::RejectBatch] {
        for delayed in 0..2 {
            block_on(async {
                let mut backend =
                    RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
                let client = Client::new(backend.clone());
                let mut ids = vec![];
                for i in 0..2 {
                    ids.push(
                        client
                            .start_workflow::<double_plus_one>(
                                format!("wf/pool-{i}"),
                                "workflows",
                                number(i),
                            )
                            .await
                            .unwrap(),
                    );
                }
                let pool = Arc::new(tokio::sync::Semaphore::new(1));
                backend.delayed_read = Some((ids[delayed].clone(), pool.clone()));
                match outcome {
                    Outcome::Commit => {}
                    Outcome::RejectItem => {
                        backend.fail_batch_commit_for_run(ids[1 - delayed].clone())
                    }
                    Outcome::RejectBatch => backend.fail_next_commit_batch(),
                }
                let mut worker = batch_error_worker(backend.clone());
                // The slow read holds the only permit when the fast neighbor
                // submits its commit. A commit or release that waits without
                // polling the slow read can never acquire that permit.
                let result = {
                    let mut batch = std::pin::pin!(worker.run_workflow_batch_once());
                    assert!(futures::poll!(&mut batch).is_pending());
                    assert_eq!(pool.available_permits(), 0);
                    let mut result = None;
                    for _ in 0..4 {
                        if let std::task::Poll::Ready(value) = futures::poll!(&mut batch) {
                            result = Some(value);
                            break;
                        }
                    }
                    result.unwrap_or_else(|| {
                        panic!("pool stalled for {outcome:?}, delayed={delayed}")
                    })
                };
                match outcome {
                    Outcome::Commit => assert_eq!(result.unwrap(), 2),
                    _ => assert!(matches!(result, Err(durust::Error::Backend(_)))),
                }
                assert_eq!(pool.available_permits(), 1);
                for (i, id) in ids.iter().enumerate() {
                    let committed = match outcome {
                        Outcome::Commit => true,
                        Outcome::RejectItem => i == delayed,
                        Outcome::RejectBatch => false,
                    };
                    assert_eq!(
                        stream_all(&backend, id).await.len(),
                        1 + usize::from(committed)
                    );
                }
                // No lease expiry or clock advance can rescue a leaked claim.
                worker.run_until_idle().await.unwrap();
                for id in ids {
                    assert!(matches!(
                        stream_all(&backend, &id).await.last().unwrap().data,
                        HistoryEventData::WorkflowCompleted { .. }
                    ));
                }
            });
        }
    }
}

#[test]
fn batch_commit_rpc_error_releases_every_claim_in_the_batch() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_a = client
            .start_workflow::<double_plus_one>("wf/batch-rpc-a", "workflows", number(1))
            .await
            .unwrap();
        let run_b = client
            .start_workflow::<double_plus_one>("wf/batch-rpc-b", "workflows", number(2))
            .await
            .unwrap();
        let mut worker = batch_error_worker(backend.clone());

        backend.fail_next_commit_batch();
        let err = worker.run_workflow_batch_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Backend(_)));

        // Nothing committed, and both claims were released.
        for run_id in [&run_a, &run_b] {
            assert_eq!(stream_all(&backend, run_id).await.len(), 1);
        }
        worker.run_until_idle().await.unwrap();
        for run_id in [&run_a, &run_b] {
            let history = stream_all(&backend, run_id).await;
            assert!(matches!(
                history.last().unwrap().data,
                HistoryEventData::WorkflowCompleted { .. }
            ));
        }
    });
}

#[test]
fn batch_commit_failure_releases_pending_recovery_claims_and_slots() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new()).without_claim_prefetch();
        let client = Client::new(backend.clone());
        let cold = client
            .start_workflow::<double_plus_one>("wf/pending-cold", "workflows", number(1))
            .await
            .unwrap();
        let mut recorder = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recorder.run_workflow_once().await.unwrap());
        assert!(recorder.run_activity_once().await.unwrap());
        drop(recorder);
        // A newly started neighbor prepares immediately, while the old run
        // yields after reading its first history event.
        let ready = client
            .start_workflow::<double_plus_one>("wf/pending-ready", "workflows", number(2))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .recovery_replay_event_budget(1)
            .max_concurrent_recoveries(1)
            .max_concurrent_workflow_tasks(2)
            .workflow_task_prefetch_limit(2)
            .workflow_task_commit_batch_size(2)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        backend.clear_stream_requests();
        backend.fail_next_commit_batch();
        assert!(matches!(
            worker.run_workflow_batch_once().await,
            Err(durust::Error::Backend(_))
        ));
        assert_eq!(
            backend
                .stream_requests()
                .iter()
                .filter(|r| r.run_id == cold)
                .count(),
            1,
            "commit failure must occur while cold replay remains pending"
        );
        assert_eq!(stream_all(&backend, &cold).await.len(), 3);
        assert_eq!(stream_all(&backend, &ready).await.len(), 1);
        // No virtual-time advance: stranded claims or recovery admission
        // would prevent these runs from completing under the same worker.
        worker.run_until_idle().await.unwrap();
        for run in [&cold, &ready] {
            assert!(matches!(
                stream_all(&backend, run).await.last().unwrap().data,
                HistoryEventData::WorkflowCompleted { .. }
            ));
        }
    });
}

#[test]
fn activity_lease_duration_knob_bounds_default_option_activity_runtime() {
    block_on(async {
        // An activity with default options (no timeout, no heartbeat, no
        // retries) whose virtual runtime exceeds the worker's configured
        // activity lease is reclaimed mid-flight: the maintenance scan turns
        // it into a permanent ActivityTimedOut, the late completion is
        // idempotently rejected, and the workflow observes the timeout.
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/lease-too-short", "workflows", number(4))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .activity_task_lease_duration(Duration::from_secs(1))
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_and_scan_before_activity_completion(Duration::from_secs(2));
        assert!(worker.run_activity_once().await.unwrap());
        worker.run_until_idle().await.unwrap();
        let history = stream_all(&backend, &run_id).await;
        assert!(
            history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityTimedOut(_)))
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityCompleted(_)))
        );
        assert!(matches!(
            history.last().unwrap().data,
            HistoryEventData::WorkflowFailed { .. }
        ));

        // The same activity under a lease longer than its runtime completes
        // normally and the workflow finishes.
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/lease-long-enough", "workflows", number(4))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .activity_task_lease_duration(Duration::from_secs(60))
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());
        backend.advance_and_scan_before_activity_completion(Duration::from_secs(2));
        assert!(worker.run_activity_once().await.unwrap());
        worker.run_until_idle().await.unwrap();
        let history = stream_all(&backend, &run_id).await;
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::ActivityTimedOut(_)))
        );
        assert!(matches!(
            history.last().unwrap().data,
            HistoryEventData::WorkflowCompleted { .. }
        ));
    });
}

#[test]
fn batch_per_item_commit_error_does_not_abort_the_rest_of_the_chunk() {
    block_on(async {
        let backend = RecordingBackend::new(MemoryBackend::new());
        let client = Client::new(backend.clone());
        let run_a = client
            .start_workflow::<double_plus_one>("wf/batch-commit-error-a", "workflows", number(1))
            .await
            .unwrap();
        let run_b = client
            .start_workflow::<double_plus_one>("wf/batch-commit-error-b", "workflows", number(2))
            .await
            .unwrap();
        let mut worker = batch_error_worker(backend.clone());

        // One item of the batch fails to commit. Its claim is released and the
        // fault surfaces, but its neighbour in the same chunk still commits.
        backend.fail_batch_commit_for_run(run_a.clone());
        let err = worker.run_workflow_batch_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Backend(_)));

        let history_a = stream_all(&backend, &run_a).await;
        assert_eq!(history_a.len(), 1);
        let history_b = stream_all(&backend, &run_b).await;
        assert_eq!(history_b.len(), 2);

        worker.run_until_idle().await.unwrap();
        for run_id in [&run_a, &run_b] {
            let history = stream_all(&backend, run_id).await;
            assert!(matches!(
                history.last().unwrap().data,
                HistoryEventData::WorkflowCompleted { .. }
            ));
        }
    });
}

#[test]
fn replay_detects_changed_activity_input_without_appending_failure() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/nondeterminism", "workflows", number(7))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .worker_id("worker-original")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(original_worker.run_workflow_once().await.unwrap());
        assert!(original_worker.run_activity_once().await.unwrap());
        drop(original_worker);

        let mut changed_worker = Worker::builder(backend.clone())
            .worker_id("worker-changed")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(double_plus_one_changed)
            .register_activity(double)
            .build();
        let err = changed_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Nondeterminism(_)));

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(history.len(), 3);
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.data, HistoryEventData::WorkflowFailed { .. }))
        );

        let immediately_claimable = backend
            .claim_workflow_task(
                WorkerId::new("after-nondeterminism"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(immediately_claimable.is_none());
    });
}

#[test]
fn configured_nondeterminism_backoff_releases_workflow_after_delay() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        client
            .start_workflow::<double_plus_one>("wf/nondeterminism-backoff", "workflows", number(7))
            .await
            .unwrap();
        let mut original_worker = Worker::builder(backend.clone())
            .worker_id("worker-original")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(original_worker.run_workflow_once().await.unwrap());
        assert!(original_worker.run_activity_once().await.unwrap());
        drop(original_worker);

        let mut changed_worker = Worker::builder(backend.clone())
            .worker_id("worker-changed")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .nondeterminism_retry_backoff(Duration::from_millis(25))
            .register_workflow(double_plus_one_changed)
            .register_activity(double)
            .build();
        let err = changed_worker.run_workflow_once().await.unwrap_err();
        assert!(matches!(err, durust::Error::Nondeterminism(_)));

        let hidden = backend
            .claim_workflow_task(
                WorkerId::new("before-backoff"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(hidden.is_none());

        backend.advance_time(Duration::from_millis(40));
        let visible = backend
            .claim_workflow_task(
                WorkerId::new("after-backoff"),
                double_plus_one_claim_options(),
            )
            .await
            .unwrap();
        assert!(visible.is_some());
    });
}

#[test]
fn provider_claims_only_registered_workflow_and_activity_types() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        client
            .start_workflow::<double_plus_one>("wf/filtering", "workflows", number(1))
            .await
            .unwrap();

        let unmatched = backend
            .claim_workflow_task(
                WorkerId::new("worker"),
                ClaimWorkflowTaskOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("workflows"),
                    registered_workflow_types: Vec::new(),
                    lease_duration: Duration::from_secs(30),
                    shard_filter: None,
                },
            )
            .await
            .unwrap();
        assert!(unmatched.is_none());

        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .build();
        assert!(worker.run_workflow_once().await.unwrap());

        let unmatched_activity = backend
            .claim_activity_task(
                WorkerId::new("activity-worker"),
                ClaimActivityOptions {
                    namespace: Namespace::default(),
                    task_queue: TaskQueue::new("activities"),
                    registered_activity_names: vec![ActivityName::new("other.activity")],
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .unwrap();
        assert!(unmatched_activity.is_none());
    });
}

#[test]
fn sqlite_backend_recovers_after_close_and_reopen() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/sqlite-replay", "workflows", number(11))
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("sqlite-before-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        drop(backend);

        let reopened = SqliteBackend::open(&db_path).unwrap();
        let mut recovered_worker = Worker::builder(reopened.clone())
            .worker_id("sqlite-after-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        let history = stream_all(&reopened, &run_id).await;
        assert_eq!(history.len(), 4);
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("SQLite workflow did not complete after reopen replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 23);
    });
}

#[test]
fn sqlite_continue_as_new_recovers_after_close_and_reopen() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust-continue.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let first_run_id = client
            .start_workflow::<continue_as_new_workflow>(
                "wf/sqlite-continue",
                "workflows",
                ContinueInput {
                    remaining: 1,
                    total: 4,
                },
            )
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("sqlite-continue-before-reopen")
            .workflow_task_queue("workflows")
            .register_workflow(continue_as_new_workflow)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        drop(first_worker);
        drop(backend);

        let reopened = SqliteBackend::open(&db_path).unwrap();
        let reopened_client = Client::new(reopened.clone());
        let continued_run_id = reopened_client
            .start_workflow::<continue_as_new_workflow>(
                "wf/sqlite-continue",
                "workflows",
                ContinueInput {
                    remaining: 99,
                    total: 99,
                },
            )
            .await
            .unwrap();
        assert_ne!(first_run_id, continued_run_id);

        let mut recovered_worker = Worker::builder(reopened.clone())
            .worker_id("sqlite-continue-after-reopen")
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(continue_as_new_workflow)
            .build();
        assert!(recovered_worker.run_workflow_once().await.unwrap());

        let first_history = stream_all(&reopened, &first_run_id).await;
        assert!(matches!(
            first_history[1].data,
            HistoryEventData::WorkflowContinuedAsNew { .. }
        ));
        let continued_history = stream_all(&reopened, &continued_run_id).await;
        assert_eq!(continued_history.len(), 2);
        let HistoryEventData::WorkflowStarted { input, .. } = &continued_history[0].data else {
            panic!("expected continued run start");
        };
        assert_eq!(
            durust::decode_payload::<ContinueInput>(input).unwrap(),
            ContinueInput {
                remaining: 0,
                total: 5
            }
        );
        let HistoryEventData::WorkflowCompleted { result } = &continued_history[1].data else {
            panic!("expected continued run completion");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 5);
    });
}

#[test]
fn sqlite_activity_map_recovers_after_close_and_reopen() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust-map.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<activity_map_sum>(
                "wf/sqlite-map-recovery",
                "workflows",
                values(vec![2, 4, 6]),
            )
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("sqlite-map-before-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .register_workflow(activity_map_sum)
            .register_activity(map_double)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        assert!(first_worker.run_activity_once().await.unwrap());
        drop(first_worker);
        drop(backend);

        let reopened = SqliteBackend::open(&db_path).unwrap();
        let mut recovered_worker = Worker::builder(reopened.clone())
            .worker_id("sqlite-map-after-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("map-activities")
            .history_chunk_events(1)
            .register_workflow(activity_map_sum)
            .register_activity(map_double)
            .build();
        let stats = recovered_worker.run_until_idle().await.unwrap();
        assert_eq!(stats.activity_tasks, 2);
        assert_eq!(stats.workflow_tasks, 1);

        let history = stream_all(&reopened, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ActivityMapScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ActivityMapCompleted(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("SQLite map workflow did not complete after reopen replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 24);
    });
}

#[test]
fn sqlite_child_workflow_map_recovers_after_close_and_reopen() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust-child-map.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_workflow_map_sum>(
                "wf/sqlite-child-map-recovery",
                "workflows",
                values(vec![2, 4, 6]),
            )
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("sqlite-child-map-before-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(child_workflow_map_sum)
            .register_workflow(child_double_workflow)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        drop(first_worker);
        drop(backend);

        let reopened = SqliteBackend::open(&db_path).unwrap();
        let mut recovered_worker = Worker::builder(reopened.clone())
            .worker_id("sqlite-child-map-after-crash")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .history_chunk_events(1)
            .register_workflow(child_workflow_map_sum)
            .register_workflow(child_double_workflow)
            .build();
        let stats = recovered_worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 4);
        assert_eq!(stats.activity_tasks, 0);

        let history = stream_all(&reopened, &run_id).await;
        assert_eq!(history.len(), 4);
        assert!(matches!(
            history[1].data,
            HistoryEventData::ChildWorkflowMapScheduled(_)
        ));
        assert!(matches!(
            history[2].data,
            HistoryEventData::ChildWorkflowMapCompleted(_)
        ));
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("SQLite child map workflow did not complete after reopen replay");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 24);
    });
}

#[test]
fn sqlite_child_started_by_a_commit_survives_close_and_reopen() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust-child.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<child_spawn_wait_workflow>(
                "wf/sqlite-child-recovery",
                "workflows",
                number(14),
            )
            .await
            .unwrap();
        let mut first_worker = Worker::builder(backend.clone())
            .worker_id("sqlite-child-before-crash")
            .workflow_task_queue("workflows")
            .register_workflow(child_spawn_wait_workflow)
            .register_workflow(child_double_workflow)
            .build();
        assert!(first_worker.run_workflow_once().await.unwrap());
        drop(first_worker);
        drop(backend);

        let reopened = SqliteBackend::open(&db_path).unwrap();
        let mut recovered_worker = Worker::builder(reopened.clone())
            .worker_id("sqlite-child-after-crash")
            .workflow_task_queue("workflows")
            .history_chunk_events(1)
            .register_workflow(child_spawn_wait_workflow)
            .register_workflow(child_double_workflow)
            .build();
        let stats = recovered_worker.run_until_idle().await.unwrap();
        // Children start inside the commit that requests them; the drain finds none.
        assert_eq!(stats.child_workflow_starts_dispatched, 0);

        let history = stream_all(&reopened, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } =
            &history.last().expect("parent terminal").data
        else {
            panic!("SQLite child workflow did not complete after reopen");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 28);
    });
}

#[test]
fn sqlite_worker_loop_runs_until_idle() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durust-loop.sqlite3");
        let backend = SqliteBackend::open(&db_path).unwrap();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<double_plus_one>("wf/sqlite-loop", "workflows", number(13))
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .worker_id("sqlite-loop-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(double_plus_one)
            .register_activity(double)
            .build();

        let stats = worker.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 2);
        assert_eq!(stats.activity_tasks, 1);

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[3].data else {
            panic!("SQLite workflow did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 27);
    });
}

// A command builder that is rejected after its seq is allocated leaves a gap
// in the run's command seqs, and that gap is part of the recorded history: the
// activity scheduled after the rejection carries seq 2.
//
// The gap is deliberate and is preserved, not fixed. It is deterministic —
// every replay re-executes the same builder, fails it in the same place, and
// burns the same seq — and moving the allocation after the fallible per-kind
// work would renumber every command that follows a caught builder error,
// which no history already committed could replay. This test pins both
// halves: the recorded seq, and that a **cold** replay with no cached future
// reproduces it exactly.
#[test]
fn a_rejected_command_builder_burns_its_seq_and_replays_identically() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<rejected_builder_then_activity>(
                "wf/rejected-builder",
                "workflows",
                number(21),
            )
            .await
            .unwrap();

        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(rejected_builder_then_activity)
            .register_activity(double)
            .register_activity(map_double)
            .build();

        // First task: the map builder is rejected, its seq is gone, and the
        // activity that follows takes the next one.
        assert!(worker.run_workflow_once().await.unwrap());
        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::ActivityScheduled(scheduled) = &history[1].data else {
            panic!("the activity after the rejected builder was not scheduled");
        };
        assert_eq!(
            scheduled.command_id.seq.0, 2,
            "the rejected builder consumed command seq 1, so the activity must be recorded at 2"
        );

        assert_eq!(worker.run_activity_batch_once().await.unwrap(), 1);

        // Drop the worker so nothing is cached, then finish the run from
        // durable history alone: the replay re-executes the rejected builder,
        // burns the same seq, and must match the recorded seq 2.
        drop(worker);
        let mut cold = Worker::builder(backend.clone())
            .worker_id("cold-replay-worker")
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(rejected_builder_then_activity)
            .register_activity(double)
            .register_activity(map_double)
            .build();
        let stats = cold.run_until_idle().await.unwrap();
        assert_eq!(stats.workflow_tasks, 1);

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
        else {
            panic!("the cold replay did not complete the run");
        };
        assert_eq!(
            durust::decode_payload::<u64>(result).unwrap(),
            42,
            "the run must complete through the rejected-builder branch"
        );
    });
}

// Row 6G: an empty input manifest is a normal, user-reachable DSL call, and
// awaiting its result must finish rather than block forever.
//
// `activity_map_manifest(std::iter::empty())` yields `item_count: 0`, nothing
// is materialized, and before this fix no later event could reach the
// completion check on any provider: the commit succeeded, the descriptor was
// inserted, no terminal fact was ever appended, and the parent was never woken
// again. Silent and permanent. `DescriptorCreated` now completes such a map,
// which is what TypeScript already did.
//
// Driven through the real `Worker` on both map kinds, because the conformance
// case builds its map task by hand and this is the path a user actually takes.
#[test]
fn an_empty_map_manifest_completes_instead_of_stalling_the_parent() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<empty_map_manifests>("wf/empty-maps", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(empty_map_manifests)
            .register_workflow(double_plus_one)
            .register_activity(double)
            .register_activity(map_double)
            .build();
        worker.run_until_idle().await.unwrap();

        let history = stream_all(&backend, &run_id).await;
        assert_eq!(
            history
                .iter()
                .map(|event| event.event_type())
                .collect::<Vec<_>>(),
            vec![
                durust::provider::HistoryEventType::WorkflowStarted,
                durust::provider::HistoryEventType::ActivityMapScheduled,
                durust::provider::HistoryEventType::ActivityMapCompleted,
                durust::provider::HistoryEventType::ChildWorkflowMapScheduled,
                durust::provider::HistoryEventType::ChildWorkflowMapCompleted,
                durust::provider::HistoryEventType::WorkflowCompleted,
            ],
            "both empty maps must complete and the run must finish"
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
        else {
            panic!("the empty-map run did not complete");
        };
        assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 0);
    });
}

// Row 6J: `max_in_flight(0)` is rejected at the scheduling boundary rather
// than silently clamped to one.
//
// Clamping made a caller typo cost three to four orders of magnitude of
// throughput while the map still produced correct results, so nothing ever
// reported it. TypeScript rejects at both DSL entry points; Rust is the runtime
// that moved. The providers deliberately keep clamping
// (`MapState::slot_limit`, pinned by
// `*_activity_map_zero_max_in_flight_admits_one_item`) so a descriptor already
// persisted with a zero bound cannot stall — the rejection belongs where the
// value is still the caller's.
//
// The rejection runs *before* the command seq is allocated, unlike the
// input-manifest rejection pinned by
// `a_rejected_command_builder_burns_its_seq_and_replays_identically`: nothing
// committed depends on this one, and running it before allocation is the order
// TypeScript's `assertMapOptions` uses. Both halves are asserted, because "is
// rejected" and "is rejected without disturbing the command numbering" are
// different claims.
#[test]
fn a_zero_max_in_flight_map_bound_is_rejected_at_the_scheduling_boundary() {
    block_on(async {
        let backend = MemoryBackend::new();
        let client = Client::new(backend.clone());
        let run_id = client
            .start_workflow::<zero_bound_map_rejections>("wf/zero-bound", "workflows", unit())
            .await
            .unwrap();
        let mut worker = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(zero_bound_map_rejections)
            .register_activity(double)
            .register_activity(map_double)
            .build();
        worker.run_until_idle().await.unwrap();

        let history = stream_all(&backend, &run_id).await;
        let HistoryEventData::ActivityScheduled(scheduled) = &history[1].data else {
            panic!("the activity after the rejected map builders was not scheduled");
        };
        assert_eq!(
            scheduled.command_id.seq.0, 1,
            "a bound rejected before the seq is allocated must not renumber later commands"
        );
        let HistoryEventData::WorkflowCompleted { result } = &history[history.len() - 1].data
        else {
            panic!("the zero-bound run did not complete");
        };
        assert_eq!(
            durust::decode_payload::<String>(result).unwrap(),
            "durust.invalid_map_options/activity_map max_in_flight must be a positive integer/true|\
             durust.invalid_map_options/child_workflow_map max_in_flight must be a positive integer/true|42",
        );
        assert!(
            !history.iter().any(|event| matches!(
                event.data,
                HistoryEventData::ActivityMapScheduled(_)
                    | HistoryEventData::ChildWorkflowMapScheduled(_)
            )),
            "a rejected bound must schedule no map at all"
        );
    });
}

async fn stream_all<B>(backend: &B, run_id: &durust::RunId) -> Vec<durust::provider::HistoryEvent>
where
    B: DurableBackend,
{
    backend
        .stream_history(durust::provider::StreamHistoryRequest {
            run_id: run_id.clone(),
            after_event_id: EventId::ZERO,
            up_to_event_id: EventId(1_000_000),
            max_events: 100,
            max_bytes: usize::MAX,
        })
        .await
        .unwrap()
        .events
}

fn lazy_payload_worker(
    backend: durust::provider::PayloadBackend<MemoryBackend, CountingBlobStore>,
    worker_id: &str,
) -> Worker<durust::provider::PayloadBackend<MemoryBackend, CountingBlobStore>> {
    Worker::builder(backend)
        .worker_id(worker_id)
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .register_workflow(sleep_before_large_activity_result)
        .register_activity(large_payload_result)
        .build()
}

#[derive(Clone, Default)]
struct CountingBlobStore {
    blobs: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    gets: Arc<Mutex<usize>>,
    puts_by_digest: Arc<Mutex<BTreeMap<String, usize>>>,
    exists_probes: Arc<Mutex<usize>>,
}

impl CountingBlobStore {
    fn get_count(&self) -> usize {
        *self.gets.lock().unwrap()
    }

    fn exists_probe_count(&self) -> usize {
        *self.exists_probes.lock().unwrap()
    }

    fn max_puts_for_one_digest(&self) -> usize {
        self.puts_by_digest
            .lock()
            .unwrap()
            .values()
            .copied()
            .max()
            .unwrap_or(0)
    }

    fn put_count(&self) -> usize {
        self.puts_by_digest.lock().unwrap().values().sum()
    }
}

impl durust::provider::PayloadBlobStore for CountingBlobStore {
    fn put_payload_blob(
        &self,
        digest: String,
        bytes: Vec<u8>,
    ) -> BoxFuture<'static, durust::Result<String>> {
        let blobs = self.blobs.clone();
        let puts_by_digest = self.puts_by_digest.clone();
        Box::pin(async move {
            *puts_by_digest
                .lock()
                .unwrap()
                .entry(digest.clone())
                .or_insert(0) += 1;
            blobs.lock().unwrap().insert(digest.clone(), bytes);
            Ok(format!("memory-blob://payload/{digest}"))
        })
    }

    fn get_payload_blob(&self, digest: String) -> BoxFuture<'static, durust::Result<Vec<u8>>> {
        let blobs = self.blobs.clone();
        let gets = self.gets.clone();
        Box::pin(async move {
            *gets.lock().unwrap() += 1;
            blobs
                .lock()
                .unwrap()
                .get(&digest)
                .cloned()
                .ok_or_else(|| durust::Error::PayloadDecode(format!("missing blob `{digest}`")))
        })
    }

    fn payload_blob_exists(&self, digest: String) -> BoxFuture<'static, durust::Result<bool>> {
        let blobs = self.blobs.clone();
        let exists_probes = self.exists_probes.clone();
        Box::pin(async move {
            *exists_probes.lock().unwrap() += 1;
            Ok(blobs.lock().unwrap().contains_key(&digest))
        })
    }

    fn list_payload_blobs(
        &self,
    ) -> BoxFuture<'static, durust::Result<BTreeMap<String, durust::TimestampMs>>> {
        let blobs = self.blobs.clone();
        Box::pin(async move {
            let now = durust::TimestampMs(0);
            Ok(blobs
                .lock()
                .unwrap()
                .keys()
                .map(|digest| (digest.clone(), now))
                .collect())
        })
    }

    fn delete_payload_blob(&self, digest: String) -> BoxFuture<'static, durust::Result<()>> {
        let blobs = self.blobs.clone();
        Box::pin(async move {
            blobs.lock().unwrap().remove(&digest);
            Ok(())
        })
    }

    fn owns_payload_blob_uri(&self, uri: &str) -> bool {
        uri.starts_with("memory-blob://payload/")
    }
}

fn version_worker<W>(backend: MemoryBackend, workflow: W) -> Worker<MemoryBackend>
where
    W: durust::Workflow + Default,
{
    Worker::builder(backend)
        .workflow_task_queue("workflows")
        .activity_task_queue("activities")
        .register_workflow(workflow)
        .register_activity(version_activity_a)
        .register_activity(version_activity_b)
        .build()
}

fn scheduled_activity(
    history: &[durust::provider::HistoryEvent],
    index: usize,
) -> &durust::provider::ActivityScheduled {
    let HistoryEventData::ActivityScheduled(scheduled) = &history[index].data else {
        panic!("expected ActivityScheduled at history index {index}");
    };
    scheduled
}

fn double_plus_one_claim_options() -> ClaimWorkflowTaskOptions {
    ClaimWorkflowTaskOptions {
        namespace: Namespace::default(),
        task_queue: TaskQueue::new("workflows"),
        registered_workflow_types: vec![WorkflowType::new("tests.double-plus-one", 1)],
        lease_duration: Duration::from_secs(30),
        shard_filter: None,
    }
}

#[derive(Clone)]
struct RecordingBackend {
    inner: MemoryBackend,
    delayed_read: Option<(durust::RunId, Arc<tokio::sync::Semaphore>)>,
    stream_requests: Arc<Mutex<Vec<durust::provider::StreamHistoryRequest>>>,
    signal_batch_requests: Arc<Mutex<Vec<durust::provider::ReadSignalInboxesRequest>>>,
    backpressure_next_replay_stream: Arc<Mutex<Option<Duration>>>,
    fail_next_current_time: Arc<Mutex<bool>>,
    fail_next_replay_stream: Arc<Mutex<bool>>,
    hydrate_failures_remaining: Arc<Mutex<u32>>,
    fail_next_commit_batch: Arc<Mutex<bool>>,
    fail_batch_commit_run: Arc<Mutex<Option<durust::RunId>>>,
    advance_before_activity_completion: Arc<Mutex<Option<Duration>>>,
    claim_prefetch_enabled: bool,
}

impl RecordingBackend {
    fn new(inner: MemoryBackend) -> Self {
        Self {
            inner,
            delayed_read: None,
            stream_requests: Arc::new(Mutex::new(Vec::new())),
            signal_batch_requests: Arc::new(Mutex::new(Vec::new())),
            backpressure_next_replay_stream: Arc::new(Mutex::new(None)),
            fail_next_current_time: Arc::new(Mutex::new(false)),
            fail_next_replay_stream: Arc::new(Mutex::new(false)),
            hydrate_failures_remaining: Arc::new(Mutex::new(0)),
            fail_next_commit_batch: Arc::new(Mutex::new(false)),
            fail_batch_commit_run: Arc::new(Mutex::new(None)),
            advance_before_activity_completion: Arc::new(Mutex::new(None)),
            claim_prefetch_enabled: true,
        }
    }

    fn without_claim_prefetch(mut self) -> Self {
        self.claim_prefetch_enabled = false;
        self
    }

    fn clear_stream_requests(&self) {
        self.stream_requests.lock().unwrap().clear();
    }

    fn stream_requests(&self) -> Vec<durust::provider::StreamHistoryRequest> {
        self.stream_requests.lock().unwrap().clone()
    }

    fn signal_batch_requests(&self) -> Vec<durust::provider::ReadSignalInboxesRequest> {
        self.signal_batch_requests.lock().unwrap().clone()
    }

    fn backpressure_next_replay_stream(&self, retry_after: Duration) {
        *self.backpressure_next_replay_stream.lock().unwrap() = Some(retry_after);
    }

    fn fail_next_current_time(&self) {
        *self.fail_next_current_time.lock().unwrap() = true;
    }

    fn fail_next_replay_stream(&self) {
        *self.fail_next_replay_stream.lock().unwrap() = true;
    }

    fn fail_hydrate_payload_calls(&self, count: u32) {
        *self.hydrate_failures_remaining.lock().unwrap() = count;
    }

    fn fail_next_commit_batch(&self) {
        *self.fail_next_commit_batch.lock().unwrap() = true;
    }

    fn fail_batch_commit_for_run(&self, run_id: durust::RunId) {
        *self.fail_batch_commit_run.lock().unwrap() = Some(run_id);
    }

    // Simulates an activity whose execution outlives `advance` of virtual time
    // while the maintenance scanner keeps running elsewhere: before the next
    // completion is applied, the clock moves and due activities are timed out.
    fn advance_and_scan_before_activity_completion(&self, advance: Duration) {
        *self.advance_before_activity_completion.lock().unwrap() = Some(advance);
    }

    fn take_flag(flag: &Arc<Mutex<bool>>) -> bool {
        let mut flag = flag.lock().unwrap();
        std::mem::take(&mut *flag)
    }
}

impl DurableBackend for RecordingBackend {
    fn payload_storage_config(&self) -> durust::PayloadStorageConfig {
        self.inner.payload_storage_config()
    }

    fn start_workflow(
        &self,
        req: durust::provider::StartWorkflowRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::StartWorkflowOutcome>> {
        self.inner.start_workflow(req)
    }

    fn cancel_workflow(
        &self,
        req: durust::provider::CancelWorkflowRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::CancelWorkflowOutcome>> {
        self.inner.cancel_workflow(req)
    }

    fn current_time(&self) -> BoxFuture<'static, durust::Result<durust::TimestampMs>> {
        if Self::take_flag(&self.fail_next_current_time) {
            return Box::pin(async {
                Err(durust::Error::Backend(
                    "injected current_time failure".to_owned(),
                ))
            });
        }
        self.inner.current_time()
    }

    fn claim_workflow_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimWorkflowTaskOptions,
    ) -> BoxFuture<'static, durust::Result<Option<durust::provider::ClaimedWorkflowTask>>> {
        let prefetch_enabled = self.claim_prefetch_enabled;
        let inner = self.inner.clone();
        Box::pin(async move {
            let mut claimed = inner.claim_workflow_task(worker_id, opts).await?;
            if !prefetch_enabled && let Some(claimed) = &mut claimed {
                claimed.prefetched_history.clear();
            }
            Ok(claimed)
        })
    }

    fn stream_history(
        &self,
        req: durust::provider::StreamHistoryRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::HistoryChunk>> {
        self.stream_requests.lock().unwrap().push(req.clone());
        self.inner.stream_history(req)
    }

    fn hydrate_payload(
        &self,
        payload: durust::PayloadRef,
    ) -> BoxFuture<'static, durust::Result<durust::PayloadRef>> {
        {
            let mut remaining = self.hydrate_failures_remaining.lock().unwrap();
            if *remaining > 0 {
                *remaining -= 1;
                return Box::pin(async {
                    Err(durust::Error::Backend(
                        "injected hydrate failure".to_owned(),
                    ))
                });
            }
        }
        self.inner.hydrate_payload(payload)
    }

    fn stream_history_for_replay(
        &self,
        req: durust::provider::StreamHistoryRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::HistoryChunk>> {
        self.stream_requests.lock().unwrap().push(req.clone());
        if Self::take_flag(&self.fail_next_replay_stream) {
            return Box::pin(async {
                Err(durust::Error::Backend(
                    "injected replay stream failure".to_owned(),
                ))
            });
        }
        let retry_after = self.backpressure_next_replay_stream.lock().unwrap().take();
        if let Some(retry_after) = retry_after {
            return Box::pin(async move {
                Err(durust::Error::backpressure(
                    "recording backend replay stream budget exhausted",
                    retry_after,
                ))
            });
        }
        if let Some((run, pool)) = &self.delayed_read
            && *run == req.run_id
        {
            let pool = pool.clone();
            let inner = self.inner.clone();
            return Box::pin(async move {
                let _permit = pool.acquire().await.unwrap();
                tokio::task::yield_now().await;
                inner.stream_history_for_replay(req).await
            });
        }
        self.inner.stream_history_for_replay(req)
    }

    fn commit_workflow_task(
        &self,
        claim: durust::provider::WorkflowTaskClaim,
        batch: durust::provider::WorkflowTaskCommit,
    ) -> BoxFuture<'static, durust::Result<durust::EventId>> {
        self.inner.commit_workflow_task(claim, batch)
    }

    // Overridden (instead of relying on the default per-item loop) so tests
    // can fail the whole batch RPC or fail one item while the others commit
    // for real.
    fn commit_workflow_tasks(
        &self,
        batch: durust::provider::WorkflowTaskCommitBatch,
    ) -> BoxFuture<'static, durust::Result<Vec<durust::provider::WorkflowTaskCommitBatchResult>>>
    {
        let fail_batch = Self::take_flag(&self.fail_next_commit_batch);
        let failed_run = self.fail_batch_commit_run.lock().unwrap().take();
        let backend = self.clone();
        Box::pin(async move {
            // A preflight rejection needs no connection. Its release does.
            let _permit = match &backend.delayed_read {
                Some((_, pool)) if failed_run.is_none() => Some(pool.acquire().await.unwrap()),
                _ => None,
            };
            if fail_batch {
                return Err(durust::Error::Backend(
                    "injected batch commit failure".to_owned(),
                ));
            }
            let mut results = Vec::with_capacity(batch.commits.len());
            for input in batch.commits {
                let claim = input.claim;
                if failed_run.as_ref() == Some(&claim.run_id) {
                    results.push(durust::provider::WorkflowTaskCommitBatchResult {
                        claim,
                        result: Err(durust::Error::Backend(
                            "injected per-item commit failure".to_owned(),
                        )),
                    });
                    continue;
                }
                let result = backend
                    .commit_workflow_task(claim.clone(), input.commit)
                    .await;
                results.push(durust::provider::WorkflowTaskCommitBatchResult { claim, result });
            }
            Ok(results)
        })
    }

    fn release_workflow_task(
        &self,
        claim: durust::provider::WorkflowTaskClaim,
        release: durust::provider::WorkflowTaskRelease,
    ) -> BoxFuture<'static, durust::Result<()>> {
        if let Some((_, pool)) = &self.delayed_read {
            let pool = pool.clone();
            let inner = self.inner.clone();
            return Box::pin(async move {
                let _permit = pool.acquire().await.unwrap();
                inner.release_workflow_task(claim, release).await
            });
        }
        self.inner.release_workflow_task(claim, release)
    }

    fn signal_workflow(
        &self,
        req: durust::provider::SignalWorkflowRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::SignalWorkflowOutcome>> {
        self.inner.signal_workflow(req)
    }

    fn read_signal_inbox(
        &self,
        req: durust::provider::ReadSignalInboxRequest,
    ) -> BoxFuture<'static, durust::Result<Option<durust::provider::SignalInboxRecord>>> {
        self.inner.read_signal_inbox(req)
    }

    fn read_signal_inboxes(
        &self,
        req: durust::provider::ReadSignalInboxesRequest,
    ) -> BoxFuture<'static, durust::Result<Vec<Option<durust::provider::SignalInboxRecord>>>> {
        self.signal_batch_requests.lock().unwrap().push(req.clone());
        self.inner.read_signal_inboxes(req)
    }

    fn fire_due_timers(
        &self,
        req: durust::provider::FireDueTimersRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::FireDueTimersOutcome>> {
        self.inner.fire_due_timers(req)
    }

    fn timeout_due_activities(
        &self,
        req: durust::provider::TimeoutDueActivitiesRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::TimeoutDueActivitiesOutcome>> {
        self.inner.timeout_due_activities(req)
    }

    fn claim_activity_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimActivityOptions,
    ) -> BoxFuture<'static, durust::Result<Option<durust::provider::ClaimedActivityTask>>> {
        self.inner.claim_activity_task(worker_id, opts)
    }

    fn heartbeat_activity(
        &self,
        req: durust::provider::ActivityHeartbeatRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::ActivityHeartbeatOutcome>> {
        self.inner.heartbeat_activity(req)
    }

    fn complete_activity(
        &self,
        req: CompleteActivityRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::CompleteActivityOutcome>> {
        let advance = self
            .advance_before_activity_completion
            .lock()
            .unwrap()
            .take();
        let inner = self.inner.clone();
        Box::pin(async move {
            if let Some(advance) = advance {
                inner.advance_time(advance);
                let now = inner.current_time().await?;
                inner
                    .timeout_due_activities(durust::provider::TimeoutDueActivitiesRequest {
                        namespace: Namespace::default(),
                        now,
                        limit: 16,
                    })
                    .await?;
            }
            inner.complete_activity(req).await
        })
    }

    fn fail_activity(
        &self,
        req: durust::provider::FailActivityRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::FailActivityOutcome>> {
        self.inner.fail_activity(req)
    }

    fn dispatch_child_workflow_starts(
        &self,
        req: durust::provider::DispatchChildWorkflowStartsRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::DispatchChildWorkflowStartsOutcome>>
    {
        self.inner.dispatch_child_workflow_starts(req)
    }

    fn query_projection(
        &self,
        req: durust::provider::QueryProjectionRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::QueryProjectionOutcome>> {
        self.inner.query_projection(req)
    }

    fn workflow_change_versions(
        &self,
        req: durust::provider::WorkflowChangeVersionsRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::WorkflowChangeVersionsOutcome>> {
        self.inner.workflow_change_versions(req)
    }

    fn payload_roots(
        &self,
    ) -> BoxFuture<'static, durust::Result<durust::provider::PayloadRootsOutcome>> {
        self.inner.payload_roots()
    }

    fn gc_payload_blobs(
        &self,
        req: durust::provider::PayloadGarbageCollectionRequest,
    ) -> BoxFuture<'static, durust::Result<durust::provider::PayloadGarbageCollectionOutcome>> {
        self.inner.gc_payload_blobs(req)
    }
}

// ---------------------------------------------------------------------------
// Phase 3 row 3A/3B: the consolidated command matcher under unfavorable replay
// orderings, and the borrow-based match on payload-carrying command events.
//
// `spawn_sleep_sleep_workflow`, `spawn_sleep_then_activity_workflow`,
// `spawn_sleep_then_side_effect_workflow`, `spawn_sleep_then_version_workflow`
// and `spawn_sleep_then_child_workflow` above already drive the timer,
// activity, side effect, version marker and child spawn kinds past an
// unconsumed completion sitting at the replay cursor head. The two map kinds
// go through the same matcher and had no such case, so they get one here.
// ---------------------------------------------------------------------------

#[durust::workflow(name = "tests.spawn-sleep-then-activity-map", version = 1)]
async fn spawn_sleep_then_activity_map_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let input_manifest = durust::activity_map_manifest(vec![
        NumberInput { value: value + 1 },
        NumberInput { value: value + 2 },
    ])?;
    let mapped = durust::activity_map(double)
        .task_queue("activities")
        .input_manifest(input_manifest)
        .max_in_flight(2)
        .result_manifest("post-sleep-mapped")
        .spawn()
        .await?;
    let result_manifest = mapped.result_manifest().await?;
    let result_refs = durust::provider::decode_activity_map_result_refs(&result_manifest)?;
    let mapped_sum = result_refs.iter().try_fold(0_u64, |sum, payload| {
        Ok::<u64, durust::Error>(sum + durust::decode_payload::<u64>(payload)?)
    })?;
    let first = handle.result().await?;
    Ok(first + mapped_sum)
}

#[durust::workflow(name = "tests.spawn-sleep-then-child-workflow-map", version = 1)]
async fn spawn_sleep_then_child_workflow_map_workflow(input: NumberInput) -> durust::Result<u64> {
    let value = input.value;
    let handle = durust::call_activity!(double(NumberInput { value }))
        .task_queue("activities")
        .spawn()
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let input_manifest = durust::child_workflow_map_manifest(vec![
        NumberInput { value: value + 1 },
        NumberInput { value: value + 2 },
    ])?;
    let mapped = durust::child_workflow_map::<child_double_workflow>()
        .task_queue("workflows")
        .workflow_id_prefix("wf/spawn-sleep-then-child-map/item")
        .input_manifest(input_manifest)
        .max_in_flight(2)
        .result_manifest("post-sleep-child-mapped")
        .parent_close_policy(durust::provider::ParentClosePolicy::Cancel)
        .failure_mode(durust::provider::ChildWorkflowMapFailureMode::FailFast)
        .spawn()
        .await?;
    let result_manifest = mapped.result_manifest().await?;
    let result_refs = durust::provider::decode_child_workflow_map_success_refs(&result_manifest)?;
    let mapped_sum = result_refs.iter().try_fold(0_u64, |sum, payload| {
        Ok::<u64, durust::Error>(sum + durust::decode_payload::<u64>(payload)?)
    })?;
    let first = handle.result().await?;
    Ok(first + mapped_sum)
}

async fn run_out_of_order_completion_before_activity_map_case(cold_chunk_events: Option<usize>) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_activity_map_workflow>(
            "wf/spawn-sleep-then-activity-map",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let mut worker = out_of_order_worker(
        backend.clone(),
        spawn_sleep_then_activity_map_workflow,
        None,
    );
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = out_of_order_worker(
            backend.clone(),
            spawn_sleep_then_activity_map_workflow,
            Some(chunk_events),
        );
    }

    // The critical task: ActivityMapScheduled must be allocated and appended
    // past the unconsumed ActivityCompleted at the replay cursor head instead
    // of matching against it.
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::ActivityMapScheduled(_)
    ));

    // Now drive the recorded ActivityMapScheduled back through the matcher:
    // dropping the worker makes the remaining tasks cold-replay it in
    // one-event chunks, and the spawned activity's completion is still
    // unconsumed ahead of it at the cursor head, so the map command has to be
    // matched past a ready event rather than re-appended.
    drop(worker);
    let mut worker = out_of_order_worker(
        backend.clone(),
        spawn_sleep_then_activity_map_workflow,
        Some(1),
    );
    worker.run_until_idle().await.unwrap();

    let history = stream_all(&backend, &run_id).await;
    assert_command_event_recorded_once(&history, "activity map", |data| {
        matches!(data, HistoryEventData::ActivityMapScheduled(_))
    });
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!(
            "spawn-sleep-then-activity-map workflow did not complete; history: {:?}",
            history
                .iter()
                .map(|event| event.event_type())
                .collect::<Vec<_>>()
        );
    };
    // 2*10 from the spawned activity plus 2*11 + 2*12 from the map.
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 66);
}

#[test]
fn out_of_order_completion_before_activity_map_schedule_cached() {
    block_on(run_out_of_order_completion_before_activity_map_case(None));
}

#[test]
fn out_of_order_completion_before_activity_map_schedule_cold() {
    block_on(run_out_of_order_completion_before_activity_map_case(Some(
        100,
    )));
}

#[test]
fn out_of_order_completion_before_activity_map_schedule_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_activity_map_case(Some(
        1,
    )));
}

async fn run_out_of_order_completion_before_child_workflow_map_case(
    cold_chunk_events: Option<usize>,
) {
    let backend = MemoryBackend::new();
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<spawn_sleep_then_child_workflow_map_workflow>(
            "wf/spawn-sleep-then-child-workflow-map",
            "workflows",
            number(10),
        )
        .await
        .unwrap();
    let build_worker = |chunk_events: Option<usize>| {
        let mut builder = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(spawn_sleep_then_child_workflow_map_workflow)
            .register_workflow(child_double_workflow)
            .register_activity(double);
        if let Some(chunk_events) = chunk_events {
            builder = builder.history_chunk_events(chunk_events);
        }
        builder.build()
    };
    let mut worker = build_worker(None);
    drive_completion_before_timer_fired(&backend, &mut worker, &run_id).await;
    if let Some(chunk_events) = cold_chunk_events {
        drop(worker);
        worker = build_worker(Some(chunk_events));
    }

    // Same critical task for the child-map kind.
    assert!(worker.run_workflow_once().await.unwrap());
    let history = stream_all(&backend, &run_id).await;
    assert!(matches!(
        history[5].data,
        HistoryEventData::ChildWorkflowMapScheduled(_)
    ));

    // As above: cold-replay the recorded ChildWorkflowMapScheduled past the
    // still-unconsumed activity completion.
    drop(worker);
    let mut worker = build_worker(Some(1));
    worker.run_until_idle().await.unwrap();

    let history = stream_all(&backend, &run_id).await;
    assert_command_event_recorded_once(&history, "child workflow map", |data| {
        matches!(data, HistoryEventData::ChildWorkflowMapScheduled(_))
    });
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!(
            "spawn-sleep-then-child-workflow-map workflow did not complete; history: {:?}",
            history
                .iter()
                .map(|event| event.event_type())
                .collect::<Vec<_>>()
        );
    };
    // 2*10 from the spawned activity plus 2*11 + 2*12 from the child map.
    assert_eq!(durust::decode_payload::<u64>(result).unwrap(), 66);
}

#[test]
fn out_of_order_completion_before_child_workflow_map_schedule_cached() {
    block_on(run_out_of_order_completion_before_child_workflow_map_case(
        None,
    ));
}

#[test]
fn out_of_order_completion_before_child_workflow_map_schedule_cold() {
    block_on(run_out_of_order_completion_before_child_workflow_map_case(
        Some(100),
    ));
}

#[test]
fn out_of_order_completion_before_child_workflow_map_schedule_cold_multi_chunk() {
    block_on(run_out_of_order_completion_before_child_workflow_map_case(
        Some(1),
    ));
}

// ---------------------------------------------------------------------------
// Row 3B: the command matcher borrows the recorded event instead of cloning
// it, so the recorded `ActivityScheduled.input`, `SideEffectMarker.value` and
// `ChildWorkflowStartRequested.input` are never duplicated to read a seq and a
// fingerprint. A deep clone of an immutable event is not itself observable, so
// what this pins is the correctness of the borrow-based comparison on the
// events that actually carry bulk payloads: every one of them must still match
// (never re-append) across cached and cold multi-chunk replay, and the
// recorded payloads must survive byte-for-byte.
// ---------------------------------------------------------------------------

const LARGE_INLINE_COMMAND_PAYLOAD_BYTES: usize = 128 * 1024;
// Just under `MAX_SIDE_EFFECT_PAYLOAD_BYTES` (8 KiB), which the marker
// validator hard caps and which no backend configuration can raise.
const LARGE_INLINE_SIDE_EFFECT_BYTES: usize = 7 * 1024;
// `PayloadStorageConfig::inline_threshold_bytes` defaults to 8 KiB, so at the
// default the 128 KiB inputs below would reach replay as blob refs and this
// suite would silently stop testing what it names. Raising the threshold is
// what makes them genuinely inline; `assert_command_payloads_are_inline`
// re-checks that on the recorded events so a future default change cannot
// quietly hollow these cases out again.
const LARGE_INLINE_THRESHOLD_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct BulkInput {
    tag: String,
    bytes: Vec<u8>,
}

fn bulk_input(seed: u8) -> BulkInput {
    BulkInput {
        tag: format!("bulk-{seed}"),
        bytes: (0..LARGE_INLINE_COMMAND_PAYLOAD_BYTES)
            .map(|index| (index as u8).wrapping_add(seed))
            .collect(),
    }
}

#[durust::activity(name = "tests.bulk-activity")]
async fn bulk_activity(input: BulkInput) -> durust::Result<u64> {
    Ok(input.bytes.len() as u64)
}

#[durust::workflow(name = "tests.bulk-child", version = 1)]
async fn bulk_child_workflow(input: BulkInput) -> durust::Result<u64> {
    Ok(input.bytes.len() as u64)
}

// One command of each payload-carrying kind, separated by a timer so the
// following task must replay them rather than append them.
#[durust::workflow(name = "tests.large-inline-command-payloads", version = 1)]
async fn large_inline_command_payloads_workflow(_: UnitInput) -> durust::Result<u64> {
    let activity_len = durust::call_activity!(bulk_activity(bulk_input(1)))
        .task_queue("activities")
        .await?;
    durust::sleep(Duration::from_secs(1)).await?;
    let marker: String =
        durust::side_effect("bulk-marker", || "m".repeat(LARGE_INLINE_SIDE_EFFECT_BYTES)).await?;
    let child = durust::child!(bulk_child_workflow(bulk_input(2)))
        .workflow_id("wf/large-inline-command-payloads/child")
        .spawn()
        .await?;
    let child_len = child.result().await?;
    durust::sleep(Duration::from_secs(1)).await?;
    Ok(activity_len + child_len + marker.len() as u64)
}

// `cold_chunk_events = None` keeps one worker for the whole run; `Some(n)`
// drops the worker before every pass, so each task cold-replays the whole
// prefix — including all three bulk command events — in n-event chunks.
async fn drive_large_inline_command_payload_run(
    workflow_id: &str,
    cold_chunk_events: Option<usize>,
) -> (u64, Vec<durust::provider::HistoryEvent>) {
    let backend = MemoryBackend::with_payload_storage(
        PayloadStorageConfig::new().inline_threshold_bytes(LARGE_INLINE_THRESHOLD_BYTES),
    );
    let client = Client::new(backend.clone());
    let run_id = client
        .start_workflow::<large_inline_command_payloads_workflow>(workflow_id, "workflows", unit())
        .await
        .unwrap();
    let build_worker = || {
        let mut builder = Worker::builder(backend.clone())
            .workflow_task_queue("workflows")
            .activity_task_queue("activities")
            .register_workflow(large_inline_command_payloads_workflow)
            .register_workflow(bulk_child_workflow)
            .register_activity(bulk_activity);
        if let Some(chunk_events) = cold_chunk_events {
            builder = builder.history_chunk_events(chunk_events);
        }
        builder.build()
    };

    let mut worker = build_worker();
    for _ in 0..40 {
        let mut progressed = worker.run_workflow_once().await.unwrap();
        progressed |= worker.run_activity_once().await.unwrap();
        progressed |= worker.run_child_workflow_starts_once().await.unwrap() > 0;
        if !progressed {
            backend.advance_time(Duration::from_secs(1));
            if worker.run_timers_once().await.unwrap() == 0 {
                break;
            }
        }
        if cold_chunk_events.is_some() {
            drop(worker);
            worker = build_worker();
        }
    }

    assert_replay_command_payloads_are_inline(&backend, &run_id).await;
    let history = stream_all(&backend, &run_id).await;
    let HistoryEventData::WorkflowCompleted { result } = &history.last().unwrap().data else {
        panic!("large inline command payload workflow did not complete: {history:#?}");
    };
    (durust::decode_payload::<u64>(result).unwrap(), history)
}

fn assert_large_inline_command_payloads(history: &[durust::provider::HistoryEvent]) {
    let scheduled: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.data {
            HistoryEventData::ActivityScheduled(scheduled) => Some(scheduled),
            _ => None,
        })
        .collect();
    let markers: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.data {
            HistoryEventData::SideEffectMarker(marker) => Some(marker),
            _ => None,
        })
        .collect();
    let requested: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.data {
            HistoryEventData::ChildWorkflowStartRequested(requested) => Some(requested),
            _ => None,
        })
        .collect();

    // Exactly one of each: a matcher that failed to recognise its own recorded
    // command event would append a second copy instead of replaying it.
    assert_eq!(scheduled.len(), 1, "expected one ActivityScheduled");
    assert_eq!(markers.len(), 1, "expected one SideEffectMarker");
    assert_eq!(
        requested.len(),
        1,
        "expected one ChildWorkflowStartRequested"
    );

    assert_eq!(
        durust::decode_payload::<BulkInput>(&scheduled[0].input).unwrap(),
        bulk_input(1)
    );
    assert_eq!(
        durust::decode_payload::<BulkInput>(&requested[0].input).unwrap(),
        bulk_input(2)
    );
    assert_eq!(
        durust::decode_payload::<String>(&markers[0].value)
            .unwrap()
            .len(),
        LARGE_INLINE_SIDE_EFFECT_BYTES
    );
}

// The point of these cases is that the matcher steps over command events whose
// payloads are genuinely inline and genuinely large.
//
// This has to read `stream_history_for_replay`, not `stream_history`. The
// hydrating read that `stream_all` uses turns a blob ref back into an inline
// payload, so it reports "inline" whatever the backend actually stored; the
// replay path takes the non-hydrating variant and is what the matcher sees.
async fn assert_replay_command_payloads_are_inline<B>(backend: &B, run_id: &durust::RunId)
where
    B: DurableBackend,
{
    let events = backend
        .stream_history_for_replay(durust::provider::StreamHistoryRequest {
            run_id: run_id.clone(),
            after_event_id: EventId::ZERO,
            up_to_event_id: EventId(1_000_000),
            max_events: 100,
            max_bytes: usize::MAX,
        })
        .await
        .unwrap()
        .events;
    let mut checked = 0;
    for event in &events {
        let (label, payload) = match &event.data {
            HistoryEventData::ActivityScheduled(scheduled) => ("activity input", &scheduled.input),
            HistoryEventData::ChildWorkflowStartRequested(requested) => {
                ("child workflow input", &requested.input)
            }
            _ => continue,
        };
        let PayloadRef::Inline { bytes, .. } = payload else {
            panic!(
                "{label} reaches replay as a blob ref, not a large inline payload, so this case \
                 exercises the hydration path instead of the command matcher"
            );
        };
        assert!(
            bytes.len() > durust::DEFAULT_INLINE_THRESHOLD_BYTES,
            "{label} is {} bytes, below the {} byte default inline threshold",
            bytes.len(),
            durust::DEFAULT_INLINE_THRESHOLD_BYTES
        );
        checked += 1;
    }
    assert_eq!(checked, 2, "expected one activity and one child command");
}

fn large_inline_command_payload_result() -> u64 {
    (LARGE_INLINE_COMMAND_PAYLOAD_BYTES * 2 + LARGE_INLINE_SIDE_EFFECT_BYTES) as u64
}

#[test]
fn large_inline_command_payloads_replay_from_cache() {
    block_on(async {
        let (result, history) =
            drive_large_inline_command_payload_run("wf/large-inline-cached", None).await;
        assert_eq!(result, large_inline_command_payload_result());
        assert_large_inline_command_payloads(&history);
    });
}

#[test]
fn large_inline_command_payloads_replay_cold_multi_chunk() {
    block_on(async {
        let (result, history) =
            drive_large_inline_command_payload_run("wf/large-inline-cold", Some(1)).await;
        assert_eq!(result, large_inline_command_payload_result());
        assert_large_inline_command_payloads(&history);
    });
}

// Cold multi-chunk replay must produce the same history shape and the same
// recorded command payloads as the cached drive; only the run-scoped ids
// differ between the two runs.
#[test]
fn large_inline_command_payload_history_is_identical_cached_and_cold() {
    block_on(async {
        let (cached_result, cached) =
            drive_large_inline_command_payload_run("wf/large-inline-compare-cached", None).await;
        let (cold_result, cold) =
            drive_large_inline_command_payload_run("wf/large-inline-compare-cold", Some(1)).await;

        assert_eq!(cached_result, cold_result);
        assert_eq!(
            cached
                .iter()
                .map(|event| (event.event_id, event.event_type()))
                .collect::<Vec<_>>(),
            cold.iter()
                .map(|event| (event.event_id, event.event_type()))
                .collect::<Vec<_>>()
        );
        for (cached_event, cold_event) in cached.iter().zip(cold.iter()) {
            match (&cached_event.data, &cold_event.data) {
                (
                    HistoryEventData::ActivityScheduled(cached_scheduled),
                    HistoryEventData::ActivityScheduled(cold_scheduled),
                ) => {
                    assert_eq!(cached_scheduled.input, cold_scheduled.input);
                    assert_eq!(cached_scheduled.fingerprint, cold_scheduled.fingerprint);
                    assert_eq!(
                        cached_scheduled.command_id.seq,
                        cold_scheduled.command_id.seq
                    );
                }
                (
                    HistoryEventData::SideEffectMarker(cached_marker),
                    HistoryEventData::SideEffectMarker(cold_marker),
                ) => {
                    assert_eq!(cached_marker.key, cold_marker.key);
                    assert_eq!(cached_marker.value, cold_marker.value);
                    assert_eq!(cached_marker.command_id.seq, cold_marker.command_id.seq);
                }
                (
                    HistoryEventData::ChildWorkflowStartRequested(cached_requested),
                    HistoryEventData::ChildWorkflowStartRequested(cold_requested),
                ) => {
                    assert_eq!(cached_requested.input, cold_requested.input);
                    assert_eq!(cached_requested.fingerprint, cold_requested.fingerprint);
                    assert_eq!(
                        cached_requested.command_id.seq,
                        cold_requested.command_id.seq
                    );
                }
                _ => {}
            }
        }
    });
}
