//! Map descriptors own a disposable index of page references. Only the
//! descriptor's manifest is authoritative. Read page contents on demand and
//! pass item refs directly to the existing task hydration path.
use crate::map_engine::{MapKind, MapOutcomeCounts, outcome_counts};
use crate::{
    ActivityMapInputManifest, ActivityMapInputPage, ActivityMapResultManifest,
    ActivityMapResultPage, ChildWorkflowMapResultManifest, ChildWorkflowMapResultPage, CodecId,
    Error, PayloadRef, Result, decode_payload, encode_payload_with_codec,
};
use std::ops::Range;

fn invalid() -> Error {
    Error::PayloadDecode("map page lengths disagree with the requested ordinals".into())
}

pub(crate) struct Page {
    pub first: i64,
    pub end: i64,
    pub encoded: Vec<u8>,
}

pub(crate) struct Index {
    pub item_count: usize,
    pub page_lengths: Vec<usize>,
    pub pages: Vec<Page>,
}

pub(crate) fn index(root: ActivityMapInputManifest) -> Result<Index> {
    if root.pages.len() < root.page_lengths.len() {
        return Err(Error::PayloadDecode(format!(
            "activity map manifest missing page {}",
            root.pages.len()
        )));
    }
    if root.pages.len() > root.page_lengths.len() {
        return Err(invalid());
    }
    let mut first = 0i64;
    let mut pages = Vec::with_capacity(root.pages.len());
    for (len, page) in root.page_lengths.iter().copied().zip(root.pages) {
        let end = first
            .checked_add(i64::try_from(len).map_err(|_| invalid())?)
            .ok_or_else(invalid)?;
        if end == first {
            continue;
        }
        pages.push(Page {
            first,
            end,
            encoded: rmp_serde::to_vec_named(&page)
                .map_err(|e| Error::PayloadEncode(e.to_string()))?,
        });
        first = end;
    }
    if first as usize != root.item_count {
        return Err(invalid());
    }
    Ok(Index {
        item_count: root.item_count,
        page_lengths: root.page_lengths,
        pages,
    })
}

impl Page {
    pub fn payload(&self) -> Result<PayloadRef> {
        rmp_serde::from_slice(&self.encoded).map_err(|e| Error::PayloadDecode(e.to_string()))
    }
}

pub(crate) fn requested(first: u64, count: u64) -> Result<Range<i64>> {
    let end = first.checked_add(count).ok_or_else(invalid)?;
    Ok(i64::try_from(first).map_err(|_| invalid())?..i64::try_from(end).map_err(|_| invalid())?)
}

pub(crate) struct Refill {
    range: Range<i64>,
    items: Vec<PayloadRef>,
}

impl Refill {
    pub fn new(range: Range<i64>) -> Self {
        Self {
            range,
            items: Vec::new(),
        }
    }

    fn span(&self, page: &Page) -> Result<Range<usize>> {
        let start = page.first.max(self.range.start);
        let end = page.end.min(self.range.end);
        if start >= end || page.first < 0 || start != self.range.start + self.items.len() as i64 {
            return Err(invalid());
        }
        Ok((start - page.first) as usize..(end - page.first) as usize)
    }

    pub fn push(&mut self, page: &Page, payload: PayloadRef) -> Result<()> {
        let span = self.span(page)?;
        let decoded: ActivityMapInputPage = decode_payload(&payload)?;
        if decoded.items.len() != (page.end - page.first) as usize {
            return Err(invalid());
        }
        self.items
            .extend(decoded.items.into_iter().skip(span.start).take(span.len()));
        Ok(())
    }

    pub fn push_borrowed(&mut self, page: &Page, decoded: &ActivityMapInputPage) -> Result<()> {
        let span = self.span(page)?;
        if decoded.items.len() != (page.end - page.first) as usize {
            return Err(invalid());
        }
        self.items.extend_from_slice(&decoded.items[span]);
        Ok(())
    }

    pub fn finish(self) -> Result<impl Iterator<Item = (u64, PayloadRef)>> {
        if self.items.len() != (self.range.end - self.range.start) as usize {
            return Err(invalid());
        }
        Ok((self.range.start as u64..).zip(self.items))
    }
}

/// Each row already owns a normalized item. Seal and offload one page before
/// reading the next, retaining only its reference and the running counts.
pub(crate) struct Output {
    kind: MapKind,
    codec: CodecId,
    counts: MapOutcomeCounts,
    pages: Vec<PayloadRef>,
}

impl Output {
    pub fn new(kind: MapKind, codec: CodecId) -> Self {
        Self {
            kind,
            codec,
            counts: MapOutcomeCounts::default(),
            pages: Vec::new(),
        }
    }

    #[cfg(any(test, feature = "postgres", feature = "sqlite"))]
    pub fn encode(&mut self, rows: Vec<Vec<u8>>, expected: usize) -> Result<PayloadRef> {
        if rows.len() != expected {
            return Err(invalid());
        }
        fn decode<T: serde::de::DeserializeOwned>(rows: Vec<Vec<u8>>) -> Result<Vec<T>> {
            rows.into_iter()
                .map(|row| {
                    rmp_serde::from_slice(&row).map_err(|err| Error::PayloadDecode(err.to_string()))
                })
                .collect()
        }
        match self.kind {
            MapKind::Activity => self.activities(decode(rows)?),
            MapKind::ChildWorkflow => self.children(decode(rows)?),
        }
    }

    pub fn activities(&mut self, results: Vec<PayloadRef>) -> Result<PayloadRef> {
        self.counts.success_count += results.len();
        encode_payload_with_codec(&ActivityMapResultPage { results }, self.codec)
    }

    pub fn children(
        &mut self,
        outcomes: Vec<crate::ChildWorkflowMapItemOutcome>,
    ) -> Result<PayloadRef> {
        let batch = outcome_counts(&outcomes);
        self.counts.success_count += batch.success_count;
        self.counts.failure_count += batch.failure_count;
        self.counts.cancellation_count += batch.cancellation_count;
        encode_payload_with_codec(&ChildWorkflowMapResultPage { outcomes }, self.codec)
    }

    pub fn push(&mut self, page: PayloadRef) {
        self.pages.push(page);
    }

    pub fn finish(
        self,
        name: String,
        item_count: usize,
        page_lengths: Vec<usize>,
    ) -> Result<(PayloadRef, MapOutcomeCounts)> {
        let counts = self.counts;
        if counts.success_count + counts.failure_count + counts.cancellation_count != item_count
            || page_lengths.len() != self.pages.len()
        {
            return Err(invalid());
        }
        let pages = self.pages;
        let root = match self.kind {
            MapKind::Activity => encode_payload_with_codec(
                &ActivityMapResultManifest {
                    name,
                    item_count,
                    page_lengths,
                    pages,
                },
                self.codec,
            )?,
            MapKind::ChildWorkflow => encode_payload_with_codec(
                &ChildWorkflowMapResultManifest {
                    name,
                    item_count,
                    page_lengths,
                    pages,
                },
                self.codec,
            )?,
        };
        Ok((root, counts))
    }
}

#[cfg(test)]
thread_local! {
    static READS: std::cell::Cell<(usize,usize)> = const { std::cell::Cell::new((0,0)) };
}

#[cfg(test)]
pub(crate) fn record_load(bytes: usize) {
    READS.with(|counter| {
        let (loads, total) = counter.get();
        counter.set((loads + 1, total + bytes));
    });
}

#[cfg(test)]
pub(crate) async fn assert_map_load_budget<B: crate::DurableBackend>(
    backend: &B,
    final_root_reads: usize,
    expected_refills: fn(usize, usize) -> usize,
) {
    use crate::*;
    use std::time::Duration;
    let reset = || READS.with(|counter| counter.replace((0, 0)));
    for (n, slots) in [(16usize, 1), (32, 1), (64, 1), (128, 1), (127, 64)] {
        let workflow_type = WorkflowType::new("pages", 1);
        let key = format!("pages/{n}/{slots}");
        let queue = TaskQueue::new(key.clone());
        let worker = WorkerId::new("pages");
        backend
            .start_workflow(StartWorkflowRequest {
                namespace: Namespace::default(),
                workflow_id: WorkflowId::new(key),
                workflow_type: workflow_type.clone(),
                task_queue: queue.clone(),
                input: encode_payload(&0).unwrap(),
            })
            .await
            .unwrap();
        let lease_duration = Duration::from_secs(30);
        let claimed = backend
            .claim_workflow_task(
                worker.clone(),
                ClaimWorkflowTaskOptions {
                    namespace: Namespace::default(),
                    task_queue: queue.clone(),
                    registered_workflow_types: vec![workflow_type],
                    lease_duration,
                    shard_filter: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        let items = (0..n)
            .map(|i| encode_payload(&[i as u64; 4]).unwrap())
            .collect();
        let activity_name = ActivityName::new("page");
        let task = ActivityMapTask {
            map_command_id: command_id(&claimed.run_id, 1),
            activity_name: activity_name.clone(),
            task_queue: queue.clone(),
            retry_policy: RetryPolicy::none(),
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            input_manifest: encode_activity_map_input_manifest(items, 8).unwrap(),
            result_manifest_name: "out".into(),
            max_in_flight: slots,
        };
        reset();
        backend
            .commit_workflow_task(
                claimed.claim,
                WorkflowTaskCommit {
                    schedule_activity_maps: vec![task],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let admission = reset();
        assert!(admission.0 <= 2 + slots.min(n).div_ceil(8), "{admission:?}");
        let mut refills = (0, 0);
        for i in 0..n {
            let item = backend
                .claim_activity_task(
                    worker.clone(),
                    ClaimActivityOptions {
                        namespace: Namespace::default(),
                        task_queue: queue.clone(),
                        registered_activity_names: vec![activity_name.clone()],
                        lease_duration,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            let ordinal = item.task.map_item.unwrap().item_ordinal;
            assert_eq!(
                decode_payload::<[u64; 4]>(&item.task.input).unwrap(),
                [ordinal; 4]
            );
            assert_eq!(reset().0, 1, "one item per claim");
            backend
                .complete_activity(CompleteActivityRequest {
                    claim: item.claim,
                    result: encode_payload(&[ordinal; 4]).unwrap(),
                })
                .await
                .unwrap();
            let reads = reset();
            if i + 1 == n {
                assert_eq!(
                    reads.0, final_root_reads,
                    "finalization reads at most the root"
                );
                eprintln!(
                    "map budget n={n} slots={slots} admission={admission:?} refills={refills:?} final={reads:?}"
                );
            } else {
                assert!(reads.0 <= 1, "refill read more than one page: {reads:?}");
                refills.0 += reads.0;
                refills.1 += reads.1;
            }
        }
        assert_eq!(refills.0, expected_refills(n, slots));
        assert!(refills.1 <= 4096 * refills.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{encode_activity_map_input_manifest, encode_payload};

    #[test]
    fn memory_map_blob_io_is_linear() {
        let backend = crate::MemoryBackend::with_payload_storage(
            crate::PayloadStorageConfig::new().inline_threshold_bytes(1),
        );
        futures::executor::block_on(assert_map_load_budget(&backend, 0, |n, slots| {
            n.div_ceil(8) - slots.min(n).div_ceil(8)
        }));
    }

    #[test]
    #[cfg(feature = "sqlite")]
    fn sqlite_map_blob_io_is_linear() {
        let dir = tempfile::tempdir().unwrap();
        let backend = crate::SqliteBackend::open_with_payload_storage(
            dir.path().join("io.db"),
            crate::PayloadStorageConfig::new().inline_threshold_bytes(1),
        )
        .unwrap();
        futures::executor::block_on(assert_map_load_budget(&backend, 1, usize::saturating_sub));
    }

    #[test]
    fn refill_reads_only_covering_pages_and_moves_exact_ordinals() {
        for n in [1usize, 7, 8, 9, 64, 127, 128] {
            let inputs = (0..n)
                .map(|i| encode_payload(&i).unwrap())
                .collect::<Vec<_>>();
            let root = encode_activity_map_input_manifest(inputs.clone(), 8).unwrap();
            let pages = index(decode_payload(&root).unwrap()).unwrap().pages;
            for slots in [1, 3, 8, 17, 64] {
                let mut reads = 0;
                let mut result = Vec::new();
                for start in (0..n).step_by(slots) {
                    let count = slots.min(n - start);
                    let range = requested(start as u64, count as u64).unwrap();
                    let mut refill = Refill::new(range.clone());
                    for page in pages
                        .iter()
                        .filter(|p| p.end > range.start && p.first < range.end)
                    {
                        reads += 1;
                        refill.push(page, page.payload().unwrap()).unwrap();
                    }
                    result.extend(refill.finish().unwrap());
                }
                assert!(reads < pages.len() + n.div_ceil(slots));
                assert_eq!(result, (0..).zip(inputs.clone()).collect::<Vec<_>>());
            }
        }
    }

    #[test]
    fn reject_overflow_holes_and_partial_pages() {
        assert!(requested(u64::MAX, 1).is_err());
        assert!(Refill::new(0..1).finish().is_err());
        let mut refill = Refill::new(0..2);
        let page = Page {
            first: 0,
            end: 2,
            encoded: Vec::new(),
        };
        let payload = encode_payload(&ActivityMapInputPage { items: vec![] }).unwrap();
        assert!(refill.push(&page, payload).is_err());
        assert!(
            Output::new(MapKind::Activity, CodecId::Json)
                .encode(vec![], 1)
                .is_err()
        );
    }
}
