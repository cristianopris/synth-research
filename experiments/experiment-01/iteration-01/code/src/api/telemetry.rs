//! Cumulative bounded counters for Service::feed execution in this process.
//! HTTP admission/transport outcomes belong to client benchmark histograms.
use serde_json::{Value, json};
use std::{
    cell::Cell,
    sync::atomic::{AtomicU64, Ordering},
};
#[derive(Default)]
struct Counters {
    attempted: AtomicU64,
    succeeded: AtomicU64,
    errored: AtomicU64,
    remote_seek_calls: AtomicU64,
    refill_rounds: AtomicU64,
    block_rpc_batches: AtomicU64,
}
static COUNTERS: Counters = Counters {
    attempted: AtomicU64::new(0),
    succeeded: AtomicU64::new(0),
    errored: AtomicU64::new(0),
    remote_seek_calls: AtomicU64::new(0),
    refill_rounds: AtomicU64::new(0),
    block_rpc_batches: AtomicU64::new(0),
};
thread_local! {static HOME_FEED:Cell<bool>=const{Cell::new(false)};}
fn increment(value: &AtomicU64) {
    let mut previous = value.load(Ordering::Relaxed);
    loop {
        if previous == u64::MAX {
            return;
        }
        match value.compare_exchange_weak(
            previous,
            previous + 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(current) => previous = current,
        }
    }
}
pub(super) struct FeedAttempt<'a> {
    counts: &'a Counters,
    previous: bool,
    succeeded: bool,
}
impl<'a> FeedAttempt<'a> {
    fn begin(counts: &'a Counters) -> Self {
        increment(&counts.attempted);
        let previous = HOME_FEED.with(|active| active.replace(true));
        Self {
            counts,
            previous,
            succeeded: false,
        }
    }
    pub(super) fn success(&mut self) {
        self.succeeded = true;
    }
}
impl Drop for FeedAttempt<'_> {
    fn drop(&mut self) {
        increment(if self.succeeded {
            &self.counts.succeeded
        } else {
            &self.counts.errored
        });
        HOME_FEED.with(|active| active.set(self.previous));
    }
}
pub(super) fn begin() -> FeedAttempt<'static> {
    FeedAttempt::begin(&COUNTERS)
}
fn scoped(value: &AtomicU64) {
    HOME_FEED.with(|active| {
        if active.get() {
            increment(value)
        }
    });
}
pub(super) fn remote_seek() {
    scoped(&COUNTERS.remote_seek_calls)
}
pub(super) fn refill_round() {
    scoped(&COUNTERS.refill_rounds)
}
pub(super) fn block_batch() {
    scoped(&COUNTERS.block_rpc_batches)
}
pub fn snapshot() -> Value {
    let load = |v: &AtomicU64| v.load(Ordering::Relaxed);
    json!({"scope":"cumulative Service::feed calls in this process; excludes HTTP admission and transport outcomes","reset":"process restart only; saturating u64; independent approximate atomic snapshot","attempted":load(&COUNTERS.attempted),"succeeded":load(&COUNTERS.succeeded),"errored":load(&COUNTERS.errored),"remote_seek_calls":load(&COUNTERS.remote_seek_calls),"refill_rounds":load(&COUNTERS.refill_rounds),"block_rpc_batches":load(&COUNTERS.block_rpc_batches)})
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn execution_outcomes_restore_scope() {
        let counts = Counters::default();
        assert!(!HOME_FEED.with(Cell::get));
        {
            let mut attempt = FeedAttempt::begin(&counts);
            assert!(HOME_FEED.with(Cell::get));
            attempt.success();
        }
        assert!(!HOME_FEED.with(Cell::get));
        {
            let _failed = FeedAttempt::begin(&counts);
        }
        assert_eq!(counts.attempted.load(Ordering::Relaxed), 2);
        assert_eq!(counts.succeeded.load(Ordering::Relaxed), 1);
        assert_eq!(counts.errored.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn saturation_and_scoped_counters() {
        let counter = AtomicU64::new(u64::MAX);
        increment(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
        let counter = AtomicU64::new(0);
        scoped(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        let counts = Counters::default();
        {
            let _attempt = FeedAttempt::begin(&counts);
            scoped(&counter);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }
}
