use super::*;
use crate::attention::persist::Evaluator;
use orch_core::store::attention::{AttentionFacts, MAX_ATTENTION_DELETE, ResolutionReason};

pub(super) const RETENTION: Duration = Duration::from_secs(90 * 86_400);
pub(super) const CUTOFF: i64 = T0 - 90 * DAY;
const JOB: Job = Job::ExpireAttention;

fn facts() -> AttentionFacts {
    AttentionFacts::DispatchOffWithWork {
        waiting_tasks: 1,
        oldest_waiting_at: CUTOFF - 2,
    }
}

pub(super) async fn seed(f: &Fixture, resolved: impl IntoIterator<Item = i64>) -> Vec<u64> {
    let resolved: Vec<_> = resolved.into_iter().collect();
    f.store
        .inner
        .transaction(owner(), Lane::Maintenance, move |unit| {
            let mut ids = Vec::new();
            for at in resolved {
                let row = unit.open_attention(&facts(), CUTOFF - 2)?;
                unit.resolve_attention(
                    row.id,
                    row.revision,
                    ResolutionReason::DispatchEnabled,
                    at,
                )?;
                ids.push(row.id);
            }
            let row = unit.open_attention(&facts(), CUTOFF - 2)?;
            unit.ack_attention(row.id, row.revision, CUTOFF - 1)?;
            ids.push(row.id);
            Ok(ids)
        })
        .await
        .unwrap()
}

pub(super) async fn present(f: &Fixture, ids: &[u64]) -> Vec<bool> {
    let snapshot = f.store.read(owner()).await.unwrap();
    let mut states = Vec::new();
    for &id in ids {
        states.push(snapshot.read_attention(id).await.unwrap().is_some());
    }
    states
}

async fn run(f: &Fixture, due: i64, span: Duration) -> Stopped {
    let stop = CancellationToken::new();
    let evaluator = Evaluator::new(f.store.clone(), owner().principal);
    let handlers = f.handlers(&stop);
    let jobs = handlers.with_attention_expiry(&evaluator, RETENTION);
    let driver = Driver::new(BTreeMap::from([(JOB, due)]));
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            sleep(span).await;
            stop.cancel();
        }
    );
    stopped
}

#[tokio::test(start_paused = true)]
async fn attention_expiry_runs_only_at_its_due_time_and_keeps_the_boundary_and_open_item() {
    let f = Fixture::new();
    let due = at(2);
    let ids = seed(&f, [CUTOFF + 1_999, CUTOFF + 2_000, CUTOFF + 2_001]).await;
    let stopped = run(&f, due, SEC).await;
    assert_eq!(stopped.due[&JOB], due);
    assert_eq!(present(&f, &ids).await, [true; 4]);
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 0);

    let stopped = run(&f, due, 2 * SEC).await;
    assert_eq!(present(&f, &ids).await, [false, true, true, true]);
    assert_eq!(f.due.of(JOB), [(due, due + DAY)]);
    assert_eq!(stopped.due[&JOB], due + DAY);
}

#[tokio::test(start_paused = true)]
async fn attention_expiry_full_batch_stays_due_and_the_remainder_moves_it_by_one_day() {
    let f = Fixture::new();
    let ids = seed(
        &f,
        std::iter::repeat_n(CUTOFF - 1, MAX_ATTENTION_DELETE + 1),
    )
    .await;
    let stopped = run(&f, at(-1), Duration::from_millis(1_500)).await;
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 2);
    assert_eq!(f.due.of(JOB), [(at(0), at(0)), (at(1), at(1) + DAY)]);
    assert_eq!(stopped.due[&JOB], at(1) + DAY);
    let (open, resolved) = ids.split_last().unwrap();
    assert_eq!(present(&f, resolved).await, vec![false; resolved.len()]);
    assert_eq!(present(&f, &[*open]).await, [true]);
}

#[tokio::test(start_paused = true)]
async fn attention_expiry_retries_a_rolled_back_batch_at_the_next_tick() {
    let f = Fixture::new();
    let ids = seed(&f, [CUTOFF - 1]).await;
    let due = at(-1);
    f.store.rollbacks.store(1, Ordering::SeqCst);
    let stopped = run(&f, due, Duration::from_millis(500)).await;
    assert_eq!(stopped.due[&JOB], due);
    assert_eq!(present(&f, &ids).await, [true, true]);
    assert!(f.due.of(JOB).is_empty());
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 1);

    let later = Fixture::new();
    let ids = seed(&later, [CUTOFF - 1]).await;
    later.store.rollbacks.store(1, Ordering::SeqCst);
    let stopped = run(&later, due, Duration::from_millis(1_500)).await;
    assert_eq!(later.store.writes.load(Ordering::SeqCst), 2);
    assert_eq!(later.due.of(JOB), [(at(1), at(1) + DAY)]);
    assert_eq!(stopped.due[&JOB], at(1) + DAY);
    assert_eq!(present(&later, &ids).await, [false, true]);
}

#[tokio::test(start_paused = true)]
async fn attention_expiry_keeps_the_confirmed_deadline_when_its_save_is_refused() {
    let f = Fixture::new();
    let ids = seed(&f, [CUTOFF - 1]).await;
    let due = at(-1);
    lock(&f.due.stored).insert(JOB, due);
    f.due.refusals.store(1, Ordering::SeqCst);

    let stopped = run(&f, due, Duration::from_millis(500)).await;
    assert_eq!(f.due.of(JOB), [(at(0), at(0) + DAY)]);
    assert_eq!(f.due.stored(JOB), Some(due));
    assert_eq!(stopped.due[&JOB], due);
    assert_eq!(present(&f, &ids).await, [false, true]);

    let stopped = run(&f, due, Duration::from_millis(500)).await;
    let next_due = T0 + 500 + DAY;
    assert_eq!(f.due.stored(JOB), Some(next_due));
    assert_eq!(stopped.due[&JOB], next_due);
    assert_eq!(present(&f, &ids).await, [false, true]);
}
