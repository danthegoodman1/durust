//! What the SQLite provider has on disk when each call returns.
//!
//! A VFS wrapper counts WAL fsyncs and records how much of the WAL each one
//! covers. A simulated power loss keeps the covered bytes and may lose any that
//! follow.
#![cfg(feature = "sqlite")]

use durust::provider::{
    ActivityScheduled, ActivityTask, ClaimActivityOptions, ClaimActivityTasksOptions,
    ClaimWorkflowTaskOptions, ClaimWorkflowTasksOptions, ClaimedActivityTask, ClaimedWorkflowTask,
    CompleteActivityRequest, CompleteActivityTasksRequest, DurableBackend, HistoryEventData,
    NewHistoryEvent, StartWorkflowRequest, StreamHistoryRequest, WorkflowTaskCommit,
    WorkflowTaskCommitBatch, WorkflowTaskCommitInput,
};
use durust::{
    ActivityName, EventId, Namespace, RunId, SqliteBackend, TaskQueue, WorkerId, WorkflowId,
    WorkflowType,
};
use futures::executor::block_on;
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

mod synced_wal {
    use rusqlite::ffi;
    use std::collections::HashMap;
    use std::ffi::{CStr, c_char, c_int};
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, Once, OnceLock};

    #[derive(Clone, Copy, Debug, Default)]
    pub struct Synced {
        pub count: u64,
        /// WAL length at the last fsync.
        pub len: u64,
    }

    struct Vfs(*mut ffi::sqlite3_vfs);
    // SQLite's built-in VFS is a static that any thread may call.
    unsafe impl Send for Vfs {}
    unsafe impl Sync for Vfs {}

    static BASE: OnceLock<Vfs> = OnceLock::new();
    static BASE_METHODS: OnceLock<ffi::sqlite3_io_methods> = OnceLock::new();
    static COUNTING_METHODS: OnceLock<ffi::sqlite3_io_methods> = OnceLock::new();
    static OPEN_WALS: Mutex<Option<HashMap<usize, PathBuf>>> = Mutex::new(None);
    static SYNCED: Mutex<Option<HashMap<PathBuf, Synced>>> = Mutex::new(None);

    unsafe extern "C" fn open(
        _: *mut ffi::sqlite3_vfs,
        name: *const c_char,
        file: *mut ffi::sqlite3_file,
        flags: c_int,
        out_flags: *mut c_int,
    ) -> c_int {
        let base = BASE.get().unwrap().0;
        let code = unsafe { (*base).xOpen.unwrap()(base, name, file, flags, out_flags) };
        if code == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_WAL != 0 {
            unsafe {
                let methods = *BASE_METHODS.get_or_init(|| *(*file).pMethods);
                (*file).pMethods = COUNTING_METHODS.get_or_init(|| ffi::sqlite3_io_methods {
                    xSync: Some(sync),
                    ..methods
                });
            }
            let path = unsafe { CStr::from_ptr(name) }.to_str().unwrap();
            OPEN_WALS
                .lock()
                .unwrap()
                .get_or_insert_default()
                .insert(file as usize, PathBuf::from(path));
        }
        code
    }

    unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
        let base = BASE_METHODS.get().unwrap();
        let mut len = 0;
        let code = unsafe {
            base.xFileSize.unwrap()(file, &mut len);
            base.xSync.unwrap()(file, flags)
        };
        let path = OPEN_WALS.lock().unwrap().as_ref().unwrap()[&(file as usize)].clone();
        let mut synced = SYNCED.lock().unwrap();
        let entry = synced.get_or_insert_default().entry(path).or_default();
        entry.count += 1;
        entry.len = len as u64;
        code
    }

    /// Makes every database this process opens afterwards report its WAL syncs.
    pub fn install() {
        static INSTALL: Once = Once::new();
        INSTALL.call_once(|| unsafe {
            let base = ffi::sqlite3_vfs_find(std::ptr::null());
            assert!(!base.is_null());
            let wrapper = ffi::sqlite3_vfs {
                pNext: std::ptr::null_mut(),
                zName: c"synced-wal".as_ptr(),
                xOpen: Some(open),
                ..*base
            };
            assert!(BASE.set(Vfs(base)).is_ok());
            let code = ffi::sqlite3_vfs_register(Box::leak(Box::new(wrapper)), 1);
            assert_eq!(code, ffi::SQLITE_OK);
        });
    }

    pub fn of(wal: &Path) -> Synced {
        let synced = SYNCED.lock().unwrap();
        *synced
            .as_ref()
            .and_then(|synced| synced.get(wal))
            .expect("the database opened through the wrapper")
    }
}

const FRAME: u64 = 24 + 4096;

struct Database {
    _dir: tempfile::TempDir,
    path: PathBuf,
    wal: PathBuf,
    backend: SqliteBackend,
}

struct Restarted {
    _dir: tempfile::TempDir,
    backend: SqliteBackend,
    /// Whether every byte written to the WAL survived.
    intact: bool,
}

impl Database {
    fn open() -> Self {
        synced_wal::install();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("durust.sqlite3");
        let wal = path.with_extension("sqlite3-wal");
        let backend = SqliteBackend::open(&path).unwrap();
        Self {
            _dir: dir,
            path,
            wal,
            backend,
        }
    }

    fn wal_len(&self) -> u64 {
        fs::metadata(&self.wal).unwrap().len()
    }

    /// Takes a closure because the provider does its work when called, before
    /// the returned future is polled.
    async fn syncs<F: Future>(&self, call: impl FnOnce() -> F) -> (u64, F::Output) {
        let before = synced_wal::of(&self.wal).count;
        let output = call().await;
        (synced_wal::of(&self.wal).count - before, output)
    }

    /// The database a restart finds when only the first `kept` WAL bytes
    /// reached the disk. A file system may also have grown the file without
    /// writing the rest, which `zeroed` models.
    fn after_power_loss(&self, kept: u64, zeroed: bool) -> Restarted {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("durust.sqlite3");
        fs::copy(&self.path, &path).unwrap();
        let written = fs::read(&self.wal).unwrap();
        let mut wal = written.clone();
        if zeroed {
            wal[kept as usize..].fill(0);
        } else {
            wal.truncate(kept as usize);
        }
        // A page can end in zeros, so zeroing its tail may lose nothing.
        let intact = wal == written;
        fs::write(path.with_extension("sqlite3-wal"), wal).unwrap();
        let backend = SqliteBackend::open(&path).unwrap();
        Restarted {
            _dir: dir,
            backend,
            intact,
        }
    }

    /// Every distinct state a power loss can leave between two WAL lengths:
    /// cuts at each frame and inside it, with the tail missing or zeroed.
    fn power_losses(&self, from: u64, to: u64) -> Vec<(u64, bool)> {
        assert_eq!((to - from) % FRAME, 0, "WAL frames are whole");
        (from..to)
            .step_by(FRAME as usize)
            .flat_map(|frame| [frame, frame + 8, frame + FRAME / 2])
            .chain([to])
            .flat_map(|kept| [(kept, false), (kept, true)])
            .collect()
    }
}

fn workflow_type() -> WorkflowType {
    WorkflowType::new("durability.workflow", 1)
}

async fn start(backend: &SqliteBackend, id: &str) -> RunId {
    backend
        .start_workflow(StartWorkflowRequest {
            namespace: Namespace::default(),
            workflow_id: WorkflowId::new(id),
            workflow_type: workflow_type(),
            task_queue: TaskQueue::new("workflows"),
            input: durust::encode_payload(&0_u64).unwrap(),
        })
        .await
        .unwrap()
        .run_id()
        .clone()
}

fn workflow_claim() -> ClaimWorkflowTaskOptions {
    ClaimWorkflowTaskOptions {
        namespace: Namespace::default(),
        task_queue: TaskQueue::new("workflows"),
        registered_workflow_types: vec![workflow_type()],
        lease_duration: Duration::from_secs(30),
        shard_filter: None,
    }
}

async fn claim_workflows(backend: &SqliteBackend, limit: usize) -> Vec<ClaimedWorkflowTask> {
    backend
        .claim_workflow_tasks(
            WorkerId::new("durability"),
            ClaimWorkflowTasksOptions {
                claim: workflow_claim(),
                limit,
            },
        )
        .await
        .unwrap()
}

fn activity_claim() -> ClaimActivityOptions {
    ClaimActivityOptions {
        namespace: Namespace::default(),
        task_queue: TaskQueue::new("activities"),
        registered_activity_names: vec![ActivityName::new("durability.activity")],
        lease_duration: Duration::from_secs(30),
    }
}

async fn claim_activities(backend: &SqliteBackend, limit: usize) -> Vec<ClaimedActivityTask> {
    backend
        .claim_activity_tasks(
            WorkerId::new("durability"),
            ClaimActivityTasksOptions {
                claim: activity_claim(),
                limit,
            },
        )
        .await
        .unwrap()
}

/// Schedules one activity that may run once.
fn schedule_activity(claimed: ClaimedWorkflowTask) -> WorkflowTaskCommitInput {
    let input = durust::encode_payload(&0_u64).unwrap();
    let activity_name = ActivityName::new("durability.activity");
    let scheduled = ActivityScheduled {
        command_id: durust::provider::command_id(&claimed.run_id, 1),
        activity_name: activity_name.clone(),
        task_queue: TaskQueue::new("activities"),
        retry_policy: durust::RetryPolicy::none(),
        start_to_close_timeout: Some(Duration::from_secs(30)),
        heartbeat_timeout: None,
        fingerprint: durust::provider::activity_fingerprint(
            activity_name,
            durust::payload_digest(&input),
            "durability".to_owned(),
        ),
        input,
    };
    WorkflowTaskCommitInput {
        claim: claimed.claim,
        commit: WorkflowTaskCommit {
            schedule_activities: vec![ActivityTask::from_scheduled(&scheduled)],
            append_events: vec![NewHistoryEvent::new(HistoryEventData::ActivityScheduled(
                scheduled,
            ))],
            ..WorkflowTaskCommit::default()
        },
    }
}

async fn commit_batch(backend: &SqliteBackend, claimed: Vec<ClaimedWorkflowTask>) {
    let results = backend
        .commit_workflow_tasks(WorkflowTaskCommitBatch {
            commits: claimed.into_iter().map(schedule_activity).collect(),
        })
        .await
        .unwrap();
    for item in results {
        item.result.unwrap();
    }
}

async fn history_len(backend: &SqliteBackend, run_id: &RunId) -> usize {
    backend
        .stream_history(StreamHistoryRequest {
            run_id: run_id.clone(),
            after_event_id: EventId::ZERO,
            up_to_event_id: EventId(100),
            max_events: 100,
            max_bytes: usize::MAX,
        })
        .await
        .unwrap()
        .events
        .len()
}

#[test]
fn a_batch_costs_one_sync_and_a_workflow_claim_defers_its_own() {
    block_on(async {
        let db = Database::open();
        let backend = &db.backend;
        let worker = WorkerId::new("durability");
        for i in 0..8 {
            let id = format!("wf/{i}");
            assert_eq!(db.syncs(|| start(backend, &id)).await.0, 1, "start");
        }

        let (syncs, mut claimed) = db.syncs(|| claim_workflows(backend, 7)).await;
        assert_eq!((syncs, claimed.len()), (0, 7), "workflow claim batch");
        let (syncs, single) = db
            .syncs(|| backend.claim_workflow_task(worker.clone(), workflow_claim()))
            .await;
        claimed.push(single.unwrap().expect("workflow task"));
        assert_eq!(syncs, 0, "workflow claim");

        let single = schedule_activity(claimed.pop().unwrap());
        let (syncs, result) = db
            .syncs(|| backend.commit_workflow_task(single.claim, single.commit))
            .await;
        result.unwrap();
        assert_eq!(syncs, 1, "a commit syncs even straight after a claim");
        let (syncs, ()) = db.syncs(|| commit_batch(backend, claimed)).await;
        assert_eq!(syncs, 1, "commit batch");

        let (syncs, mut claimed) = db.syncs(|| claim_activities(backend, 7)).await;
        assert_eq!((syncs, claimed.len()), (1, 7), "activity claim batch");
        let (syncs, single) = db
            .syncs(|| backend.claim_activity_task(worker.clone(), activity_claim()))
            .await;
        claimed.push(single.unwrap().expect("activity task"));
        assert_eq!(syncs, 1, "activity claim");

        let completions = claimed
            .into_iter()
            .map(|claimed| CompleteActivityRequest {
                claim: claimed.claim,
                result: durust::encode_payload(&1_u64).unwrap(),
            })
            .collect();
        let (syncs, results) = db
            .syncs(|| backend.complete_activity_tasks(CompleteActivityTasksRequest { completions }))
            .await;
        assert!(results.unwrap().iter().all(|item| item.result.is_ok()));
        assert_eq!(syncs, 1, "completion batch");

        let (syncs, claimed) = db.syncs(|| claim_activities(backend, 8)).await;
        assert_eq!((syncs, claimed.len()), (0, 0), "empty claim");
    });
}

#[test]
fn a_workflow_claim_lost_to_power_failure_is_claimable_again() {
    block_on(async {
        let db = Database::open();
        let run_id = start(&db.backend, "wf/lost-claim").await;
        let synced = synced_wal::of(&db.wal).len;
        assert_eq!(synced, db.wal_len(), "the start is on disk");
        let claimed = claim_workflows(&db.backend, 1).await;
        assert_eq!(claimed.len(), 1);
        assert_eq!(synced_wal::of(&db.wal).len, synced);
        assert!(db.wal_len() > synced);

        let mut lost = 0;
        for (kept, zeroed) in db.power_losses(synced, db.wal_len()) {
            let restarted = db.after_power_loss(kept, zeroed);
            assert_eq!(history_len(&restarted.backend, &run_id).await, 1);
            let reclaimed = claim_workflows(&restarted.backend, 1).await;
            assert_eq!(
                reclaimed.is_empty(),
                restarted.intact,
                "cut at {kept}, zeroed {zeroed}"
            );
            if !restarted.intact {
                lost += 1;
                commit_batch(&restarted.backend, reclaimed).await;
                assert_eq!(history_len(&restarted.backend, &run_id).await, 2);
            }
        }
        assert!(lost > 0);
    });
}

#[test]
fn a_durable_commit_carries_earlier_claims_to_disk() {
    block_on(async {
        let db = Database::open();
        let first = start(&db.backend, "wf/claimed").await;
        let second = start(&db.backend, "wf/committed").await;
        let mut claimed = claim_workflows(&db.backend, 2).await;
        commit_batch(&db.backend, vec![claimed.pop().unwrap()]).await;
        let synced = synced_wal::of(&db.wal).len;
        assert_eq!(synced, db.wal_len());

        let restarted = db.after_power_loss(synced, false);
        assert_eq!(history_len(&restarted.backend, &second).await, 2);
        assert!(claim_workflows(&restarted.backend, 2).await.is_empty());
        commit_batch(&restarted.backend, claimed).await;
        assert_eq!(history_len(&restarted.backend, &first).await, 2);
    });
}

/// The attempt an activity claim starts counts against its retry policy, so a
/// power loss must not hand the only attempt out twice.
#[test]
fn an_activity_claim_survives_power_loss() {
    block_on(async {
        let db = Database::open();
        start(&db.backend, "wf/activity").await;
        commit_batch(&db.backend, claim_workflows(&db.backend, 1).await).await;
        assert_eq!(claim_activities(&db.backend, 1).await.len(), 1);
        let synced = synced_wal::of(&db.wal).len;

        let restarted = db.after_power_loss(synced, false);
        assert!(claim_activities(&restarted.backend, 1).await.is_empty());
    });
}

#[test]
fn a_batch_interrupted_by_power_loss_commits_whole_or_not_at_all() {
    block_on(async {
        let db = Database::open();
        let mut runs = Vec::new();
        for i in 0..3 {
            runs.push(start(&db.backend, &format!("wf/batch-{i}")).await);
        }
        let claimed = claim_workflows(&db.backend, 3).await;
        let before = db.wal_len();
        commit_batch(&db.backend, claimed).await;
        let after = db.wal_len();
        assert_eq!(synced_wal::of(&db.wal).len, after, "the batch is on disk");

        for (kept, zeroed) in db.power_losses(before, after) {
            let restarted = db.after_power_loss(kept, zeroed);
            let expected = if restarted.intact { 2 } else { 1 };
            for run_id in &runs {
                assert_eq!(
                    history_len(&restarted.backend, run_id).await,
                    expected,
                    "cut at {kept} of {after}, zeroed {zeroed}"
                );
            }
        }
    });
}
