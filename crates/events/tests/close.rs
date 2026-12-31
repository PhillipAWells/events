//! Close semantics and callback isolation through the public API.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use pawells_events::{EventBus, EventFilter, HandlerFailure};

#[test]
fn close_orders_stream_end_then_listeners() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    let _callback = bus.subscribe(|_: &u32| Ok(()));
    let order = Arc::new(Mutex::new(Vec::new()));

    let sink = Arc::clone(&order);
    let probe = bus.clone();
    bus.on_close(move || {
        // By the time listeners run the subscriptions are already cleared.
        sink.lock()
            .unwrap()
            .push(format!("listener:{}", probe.subscription_count()));
    });

    bus.publish(1);
    bus.close().unwrap();
    order.lock().unwrap().push("closed".to_owned());

    assert_eq!(*order.lock().unwrap(), ["listener:0", "closed"]);
    assert_eq!(stream.next().now_or_never(), Some(Some(1)));
    assert_eq!(stream.next().now_or_never(), Some(None));
}

#[test]
fn close_error_aggregates_listener_panics_and_bus_stays_closed() {
    let bus = EventBus::<u8>::new();
    bus.on_close(|| panic!("one"));
    bus.on_close(|| panic!("two"));
    let error = bus.close().unwrap_err();
    assert_eq!(error.failures, ["one", "two"]);
    assert!(error.to_string().contains("one") && error.to_string().contains("two"));
    assert!(bus.is_closed());
    assert!(bus.close().is_ok());
}

#[test]
fn listener_panics_do_not_skip_later_listeners() {
    let bus = EventBus::<u8>::new();
    let ran = Arc::new(AtomicUsize::new(0));
    bus.on_close(|| panic!("first"));
    for _ in 0..3 {
        let ran = Arc::clone(&ran);
        bus.on_close(move || {
            ran.fetch_add(1, Ordering::SeqCst);
        });
    }
    assert!(bus.close().is_err());
    assert_eq!(ran.load(Ordering::SeqCst), 3);
}

#[test]
fn subscribing_after_close_is_inert() {
    let bus = EventBus::<u8>::new();
    bus.close().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let subscription = bus.subscribe(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    bus.publish(1);
    assert!(!subscription.is_active());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    subscription.unsubscribe();
}

#[test]
fn many_subscribers_with_mixed_failures() {
    let bus = EventBus::new();
    let delivered = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let mut subscriptions = Vec::new();
    for index in 0..9 {
        let delivered = Arc::clone(&delivered);
        let failures = Arc::clone(&failures);
        subscriptions.push(bus.subscribe_with(
            move |_: &u32| match index % 3 {
                0 => {
                    delivered.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
                1 => Err(format!("error {index}").into()),
                _ => panic!("panic {index}"),
            },
            move |failure| {
                let kind = match failure {
                    HandlerFailure::Error(_) => "error",
                    HandlerFailure::Panic(_) => "panic",
                    _ => "other",
                };
                failures.lock().unwrap().push(kind);
            },
        ));
    }
    bus.publish(0);
    assert_eq!(delivered.load(Ordering::SeqCst), 3);
    let failures = failures.lock().unwrap();
    assert_eq!(failures.iter().filter(|kind| **kind == "error").count(), 3);
    assert_eq!(failures.iter().filter(|kind| **kind == "panic").count(), 3);
}

#[test]
fn filtered_subscription_with_error_routing() {
    let bus = EventBus::new();
    let errors = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&errors);
    let _subscription = bus.subscribe_filtered_with(
        EventFilter::new(|n: &u32| *n >= 10),
        |_| Err("too big".into()),
        move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
        },
    );
    bus.publish(1);
    bus.publish(10);
    bus.publish(11);
    assert_eq!(errors.load(Ordering::SeqCst), 2);
}

#[test]
fn clones_share_state() {
    let bus = EventBus::<u8>::new();
    let other = bus.clone();
    let _subscription = other.subscribe(|_| Ok(()));
    assert_eq!(bus.subscription_count(), 1);
    bus.close().unwrap();
    assert!(other.is_closed());
}
