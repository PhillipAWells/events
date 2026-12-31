//! Performance regression guards (std only).
//!
//! The deterministic guards count `E::clone` calls with a clone-counting event type and
//! assert upper bounds on the hot paths: publish fan-out, subscribe/unsubscribe churn,
//! `group_by_key` at its group cap and `debounce` bursts (feature `time`, paused time). They
//! run with every `cargo test`.
//!
//! The `#[ignore]` timing guards measure wall-clock throughput with `std::time::Instant` and
//! print it; they assert only generous ceilings, so they flag order-of-magnitude regressions
//! without flaking. Run them with `cargo test -p pawells-events --all-features --release --test
//! perf_guards -- --ignored --nocapture`.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use pawells_events::{EventBus, EventStreamExt};

/// An event that counts how often it is cloned.
#[derive(Debug)]
struct Counted {
    clones: Arc<AtomicUsize>,
    key: u32,
}

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.clones.fetch_add(1, Ordering::Relaxed);
        Self {
            clones: Arc::clone(&self.clones),
            key: self.key,
        }
    }
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn event(clones: &Arc<AtomicUsize>, key: u32) -> Counted {
    Counted {
        clones: Arc::clone(clones),
        key,
    }
}

#[test]
fn fan_out_costs_one_clone_per_extra_stream_and_none_for_callbacks() {
    const STREAMS: usize = 8;
    const CALLBACKS: usize = 8;
    const EVENTS: usize = 100;
    let clones = counter();
    let bus = EventBus::new();
    let streams: Vec<_> = (0..STREAMS).map(|_| bus.unbounded_stream()).collect();
    let calls = Arc::new(AtomicUsize::new(0));
    let callbacks: Vec<_> = (0..CALLBACKS)
        .map(|_| {
            let calls = Arc::clone(&calls);
            bus.subscribe(move |_: &Counted| {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        })
        .collect();
    for n in 0..u32::try_from(EVENTS).unwrap() {
        bus.publish(event(&clones, n));
    }
    assert_eq!(clones.load(Ordering::Relaxed), EVENTS * (STREAMS - 1));
    assert_eq!(calls.load(Ordering::Relaxed), EVENTS * CALLBACKS);
    assert!(streams.iter().all(|stream| stream.len() == EVENTS));
    drop(callbacks);
}

#[test]
fn churn_leaves_no_residue_and_an_empty_bus_clones_nothing() {
    let clones = counter();
    let bus = EventBus::<Counted>::new();
    for _ in 0..5_000 {
        let subscription = bus.subscribe(|_| Ok(()));
        let stream = bus.stream();
        drop(stream);
        subscription.unsubscribe();
    }
    assert_eq!(bus.subscription_count(), 0);
    bus.publish(event(&clones, 0));
    assert_eq!(clones.load(Ordering::Relaxed), 0);

    // A single stream receives the event itself.
    let mut only = bus.stream();
    bus.publish(event(&clones, 1));
    assert_eq!(clones.load(Ordering::Relaxed), 0);
    assert_eq!(only.try_next().map(|event| event.key), Some(1));
}

#[tokio::test]
async fn group_by_key_at_its_cap_clones_nothing_and_stays_bounded() {
    let cap = NonZeroUsize::new(16).unwrap();
    let clones = counter();
    let items: Vec<_> = (0..10_000).map(|n| event(&clones, n)).collect();
    let mut grouped = stream::iter(items)
        .group_by_key(|item: &Counted| item.key, NonZeroUsize::new(4).unwrap())
        .max_groups(cap);
    let mut yielded = 0_usize;
    while let Some((_, group)) = grouped.next().await {
        assert!(grouped.pending_groups() <= cap.get());
        yielded += group.len();
    }
    assert_eq!(yielded, 10_000);
    assert_eq!(clones.load(Ordering::Relaxed), 0);
}

#[cfg(feature = "time")]
#[tokio::test(start_paused = true)]
async fn a_debounced_burst_emits_once_and_clones_nothing() {
    let clones = counter();
    let bus = EventBus::new();
    let mut debounced = bus.stream().debounce(Duration::from_millis(50));
    for n in 0..500 {
        bus.publish(event(&clones, n));
    }
    let latest = debounced.next().await.map(|event| event.key);
    assert_eq!(latest, Some(499));
    assert!(!debounced.has_pending());
    assert_eq!(clones.load(Ordering::Relaxed), 0);
}

/// Runs `body` `iterations` times and returns the mean time per iteration.
fn per_iteration(iterations: u32, mut body: impl FnMut()) -> Duration {
    let start = Instant::now();
    for _ in 0..iterations {
        body();
    }
    start.elapsed() / iterations
}

#[test]
#[ignore = "timing guard: run with --ignored (ideally --release)"]
fn timing_publish_fan_out() {
    let bus = EventBus::<u64>::new();
    let streams: Vec<_> = (0..8).map(|_| bus.unbounded_stream()).collect();
    let _callbacks: Vec<_> = (0..8).map(|_| bus.subscribe(|_| Ok(()))).collect();
    let mut n = 0_u64;
    let mean = per_iteration(100_000, || {
        bus.publish(n);
        n += 1;
    });
    println!("publish to 8 callbacks + 8 streams: {mean:?} per event");
    assert!(streams.iter().all(|stream| stream.len() == 100_000));
    assert!(
        mean < Duration::from_millis(1),
        "publish fan-out regressed: {mean:?}"
    );
}

#[test]
#[ignore = "timing guard: run with --ignored (ideally --release)"]
fn timing_subscribe_unsubscribe_churn() {
    let bus = EventBus::<u64>::new();
    let _resident: Vec<_> = (0..100).map(|_| bus.subscribe(|_| Ok(()))).collect();
    let mean = per_iteration(100_000, || bus.subscribe(|_| Ok(())).unsubscribe());
    println!("subscribe + unsubscribe beside 100 subscribers: {mean:?} per cycle");
    assert!(mean < Duration::from_millis(1), "churn regressed: {mean:?}");
}

#[test]
#[ignore = "timing guard: run with --ignored (ideally --release)"]
fn timing_group_by_key_at_cap() {
    let cap = NonZeroUsize::new(1024).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let start = Instant::now();
    let groups = runtime.block_on(
        stream::iter(0..50_000_u32)
            .group_by_key(|n| *n, NonZeroUsize::new(2).unwrap())
            .max_groups(cap)
            .count(),
    );
    let elapsed = start.elapsed();
    println!("group_by_key, 50000 distinct keys at a 1024-group cap: {elapsed:?}");
    assert_eq!(groups, 50_000);
    assert!(
        elapsed < Duration::from_secs(60),
        "eviction regressed: {elapsed:?}"
    );
}

#[cfg(feature = "time")]
#[test]
#[ignore = "timing guard: run with --ignored (ideally --release)"]
fn timing_debounce_burst() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let start = Instant::now();
    runtime.block_on(async {
        let bus = EventBus::new();
        let mut debounced = bus.unbounded_stream().debounce(Duration::from_millis(10));
        for n in 0..100_000_u32 {
            bus.publish(n);
        }
        assert_eq!(debounced.next().await, Some(99_999));
    });
    let elapsed = start.elapsed();
    println!("debounce of a 100000-event burst: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(30),
        "debounce regressed: {elapsed:?}"
    );
}
