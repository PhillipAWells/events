//! Benchmarks of `pawells-events`: publish with no subscriber, fan-out to 1 and 16 callbacks and to a
//! bounded stream, and subscribe/unsubscribe churn. Run with `cargo bench -p pawells-events`; the
//! numbers are for comparison between changes, not a gate.

use std::hint::black_box;
use std::num::NonZeroUsize;

use criterion::{Criterion, criterion_group, criterion_main};
use pawells_events::{DropPolicy, EventBus};

fn publish(c: &mut Criterion) {
    let empty: EventBus<u64> = EventBus::new();
    c.bench_function("publish/no_subscribers", |b| {
        b.iter(|| empty.publish(black_box(1)));
    });

    for count in [1_usize, 16] {
        let bus: EventBus<u64> = EventBus::new();
        let _subscriptions: Vec<_> = (0..count)
            .map(|_| bus.subscribe(|_: &u64| Ok(())))
            .collect();
        c.bench_function(&format!("publish/callbacks_{count}"), |b| {
            b.iter(|| bus.publish(black_box(1)));
        });
    }

    let bus: EventBus<u64> = EventBus::new();
    let capacity = NonZeroUsize::new(64).unwrap_or(NonZeroUsize::MIN);
    let _stream = bus.bounded_stream(capacity, DropPolicy::DropOldest);
    c.bench_function("publish/bounded_stream_drop_oldest", |b| {
        b.iter(|| bus.publish(black_box(1)));
    });
}

fn churn(c: &mut Criterion) {
    let bus: EventBus<u64> = EventBus::new();
    c.bench_function("subscribe_unsubscribe", |b| {
        b.iter(|| bus.subscribe(|_: &u64| Ok(())).unsubscribe());
    });
}

criterion_group!(benches, publish, churn);
criterion_main!(benches);
