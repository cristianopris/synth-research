//! Cumulative bounded counters for Service::feed execution in this process.
//! HTTP admission/transport outcomes belong to client benchmark histograms.
//! Stage 5: feed requests are async tasks that move between threads, so the counters are
//! incremented through the attempt object instead of a thread-local scope.
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
#[derive(Default)]
struct Counters {
    attempted: AtomicU64,
    succeeded: AtomicU64,
    errored: AtomicU64,
    remote_seek_calls: AtomicU64,
    refill_rounds: AtomicU64,
    block_rpc_batches: AtomicU64,
    degraded_pages: AtomicU64,
    omitted_items: AtomicU64,
}
static COUNTERS: Counters = Counters {
    attempted: AtomicU64::new(0),
    succeeded: AtomicU64::new(0),
    errored: AtomicU64::new(0),
    remote_seek_calls: AtomicU64::new(0),
    refill_rounds: AtomicU64::new(0),
    block_rpc_batches: AtomicU64::new(0),
    degraded_pages: AtomicU64::new(0),
    omitted_items: AtomicU64::new(0),
};
fn add(value: &AtomicU64, n: u64) {
    let mut previous = value.load(Ordering::Relaxed);
    loop {
        let next = previous.saturating_add(n);
        if next == previous {
            return;
        }
        match value.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(current) => previous = current,
        }
    }
}
fn increment(value: &AtomicU64) {
    add(value, 1)
}
pub struct FeedAttempt<'a> {
    counts: &'a Counters,
    succeeded: bool,
}
impl<'a> FeedAttempt<'a> {
    fn begin(counts: &'a Counters) -> Self {
        increment(&counts.attempted);
        Self {
            counts,
            succeeded: false,
        }
    }
    pub fn success(&mut self) {
        self.succeeded = true;
    }
    pub fn remote_seek(&self) {
        increment(&self.counts.remote_seek_calls)
    }
    pub fn refill_round(&self) {
        increment(&self.counts.refill_rounds)
    }
    pub fn block_batch(&self) {
        increment(&self.counts.block_rpc_batches)
    }
    pub fn degraded(&self, omitted: u64) {
        increment(&self.counts.degraded_pages);
        add(&self.counts.omitted_items, omitted);
    }
}
impl Drop for FeedAttempt<'_> {
    fn drop(&mut self) {
        increment(if self.succeeded {
            &self.counts.succeeded
        } else {
            &self.counts.errored
        });
    }
}
pub fn begin() -> FeedAttempt<'static> {
    FeedAttempt::begin(&COUNTERS)
}
pub fn snapshot() -> Value {
    let load = |v: &AtomicU64| v.load(Ordering::Relaxed);
    json!({"scope":"cumulative Service::feed calls in this process; excludes HTTP admission and transport outcomes","reset":"process restart only; saturating u64; independent approximate atomic snapshot","attempted":load(&COUNTERS.attempted),"succeeded":load(&COUNTERS.succeeded),"errored":load(&COUNTERS.errored),"remote_seek_calls":load(&COUNTERS.remote_seek_calls),"refill_rounds":load(&COUNTERS.refill_rounds),"block_rpc_batches":load(&COUNTERS.block_rpc_batches),"degraded_pages":load(&COUNTERS.degraded_pages),"omitted_items":load(&COUNTERS.omitted_items)})
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn execution_outcomes() {
        let counts = Counters::default();
        {
            let mut attempt = FeedAttempt::begin(&counts);
            attempt.refill_round();
            attempt.degraded(3);
            attempt.success();
        }
        {
            let _failed = FeedAttempt::begin(&counts);
        }
        assert_eq!(counts.attempted.load(Ordering::Relaxed), 2);
        assert_eq!(counts.succeeded.load(Ordering::Relaxed), 1);
        assert_eq!(counts.errored.load(Ordering::Relaxed), 1);
        assert_eq!(counts.refill_rounds.load(Ordering::Relaxed), 1);
        assert_eq!(counts.omitted_items.load(Ordering::Relaxed), 3);
    }
    #[test]
    fn saturation() {
        let counter = AtomicU64::new(u64::MAX);
        increment(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    }
}
