//! Runs the shared behaviour vectors in `testdata/vectors` of the repository.
//!
//! A field, action or operator that this runner does not know fails the test. The `debounce`
//! and `throttle` cases need the `time` feature; without it only `groupByKey` of the operator
//! cases runs. This file is not part of the published crate, because the vectors are outside it.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::{FutureExt, StreamExt, stream};
use pawells_events::{
    DropPolicy, EventBus, EventStream, EventStreamExt, HandlerFailure, StrictEventStream,
    Subscription,
};
use serde_json::{Map, Value, json};

fn load(file: &str) -> Vec<Value> {
    let path = format!(
        "{}/../../testdata/vectors/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    let cases: Vec<Value> = serde_json::from_str(&text).unwrap();
    assert!(!cases.is_empty(), "{file} has no cases");
    cases
}

/// The object `value`, which may only have the keys `keys`.
fn known<'a>(value: &'a Value, keys: &[&str]) -> &'a Map<String, Value> {
    let object = value.as_object().expect("an object");
    for key in object.keys() {
        assert!(keys.contains(&key.as_str()), "unknown field: {key}");
    }
    object
}

/// The single key and value of a step or action.
fn single(value: &Value) -> (&str, &Value) {
    let object = value.as_object().expect("an object");
    assert_eq!(object.len(), 1, "exactly one key: {value}");
    let (key, value) = object.iter().next().unwrap();
    (key, value)
}

fn number(value: &Value) -> u32 {
    u32::try_from(value.as_u64().expect("a number")).unwrap()
}

fn size(value: &Value) -> NonZeroUsize {
    NonZeroUsize::new(number(value) as usize).expect("at least 1")
}

fn list(value: &Value) -> &[Value] {
    value.as_array().expect("an array")
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string")
}

fn flag(value: &Value) {
    assert_eq!(value, &Value::Bool(true));
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone)]
enum Action {
    Publish(u32),
    PublishNext,
    FanOut(u32),
    Subscribe(Box<Subscriber>),
    Unsubscribe(String),
    Close,
    Fail,
}

#[derive(Clone)]
struct Subscriber {
    id: String,
    stream: bool,
    /// The entries of `on`: the value they match, if only one, and their actions.
    on: Vec<(Option<u32>, Vec<Action>)>,
}

fn parse_action(value: &Value) -> Action {
    let (name, argument) = single(value);
    match name {
        "publish" => Action::Publish(number(argument)),
        "publishNext" => {
            flag(argument);
            Action::PublishNext
        }
        "fanOut" => Action::FanOut(number(argument)),
        "subscribe" => Action::Subscribe(Box::new(parse_subscriber(argument))),
        "unsubscribe" => Action::Unsubscribe(text(argument).to_owned()),
        "close" => {
            flag(argument);
            Action::Close
        }
        "fail" => {
            flag(argument);
            Action::Fail
        }
        _ => panic!("unknown action: {name}"),
    }
}

fn parse_subscriber(value: &Value) -> Subscriber {
    let object = known(value, &["id", "type", "on"]);
    let stream = match text(&object["type"]) {
        "stream" => true,
        "callback" => false,
        other => panic!("unknown subscriber type: {other}"),
    };
    let on: Vec<_> = object.get("on").map_or_else(Vec::new, |entries| {
        list(entries)
            .iter()
            .map(|entry| {
                let entry = known(entry, &["value", "do"]);
                (
                    entry.get("value").map(number),
                    list(&entry["do"]).iter().map(parse_action).collect(),
                )
            })
            .collect()
    });
    assert!(!stream || on.is_empty(), "a stream has no actions");
    Subscriber {
        id: text(&object["id"]).to_owned(),
        stream,
        on,
    }
}

#[derive(Default)]
struct Record {
    callbacks: Vec<(String, u32)>,
    failures: Vec<Value>,
    /// The ids of the callbacks, in registration order.
    ids: Vec<String>,
    subscriptions: HashMap<String, Subscription>,
    streams: Vec<(String, EventStream<u32>)>,
}

fn add(bus: &EventBus<u32>, record: &Arc<Mutex<Record>>, subscriber: &Subscriber) {
    let id = subscriber.id.clone();
    if subscriber.stream {
        let stream = bus.stream();
        locked(record).streams.push((id, stream));
        return;
    }
    let on = subscriber.on.clone();
    let handler = {
        let (bus, record, id) = (bus.clone(), Arc::clone(record), id.clone());
        move |value: &u32| {
            let value = *value;
            locked(&record).callbacks.push((id.clone(), value));
            let matching = on
                .iter()
                .filter(|(only, _)| only.is_none_or(|only| only == value));
            for action in matching.flat_map(|(_, actions)| actions) {
                match action {
                    Action::Publish(event) => bus.publish(*event),
                    Action::PublishNext => bus.publish(value + 1),
                    Action::FanOut(count) => (1..=*count).for_each(|event| bus.publish(event)),
                    Action::Subscribe(added) => add(&bus, &record, added),
                    Action::Unsubscribe(other) => {
                        let subscription = locked(&record).subscriptions.remove(other);
                        subscription.expect("a subscribed callback").unsubscribe();
                    }
                    Action::Close => bus.close().unwrap(),
                    Action::Fail => return Err("fail".into()),
                }
            }
            Ok(())
        }
    };
    let on_error = {
        let (record, id) = (Arc::clone(record), id.clone());
        move |failure: HandlerFailure| {
            let entry = match failure {
                HandlerFailure::Error(_) => json!([id, "error", 1]),
                HandlerFailure::NestedPublishRejected { count } => json!([id, "rejected", count]),
                other => json!([id, "unexpected", other.to_string()]),
            };
            locked(&record).failures.push(entry);
        }
    };
    let subscription = bus.subscribe_with(handler, on_error);
    let mut record = locked(record);
    record.ids.push(id.clone());
    record.subscriptions.insert(id, subscription);
}

fn run_delivery(case: &Map<String, Value>) -> Value {
    let expected = known(
        &case["expect"],
        &[
            "callbacks",
            "summary",
            "streams",
            "failures",
            "droppedNested",
        ],
    );
    let bus = EventBus::new();
    let record = Arc::new(Mutex::new(Record::default()));
    for subscriber in list(&case["subscribers"]) {
        add(&bus, &record, &parse_subscriber(subscriber));
    }
    for step in list(&case["steps"]) {
        let (name, argument) = single(step);
        assert_eq!(name, "publish", "unknown step");
        bus.publish(number(argument));
    }

    let dropped = bus.dropped_nested();
    // Breaks the cycle between the bus and the callbacks that hold it.
    bus.close().unwrap();
    let mut record = locked(&record);
    let mut actual = Map::new();
    if expected.contains_key("summary") {
        let summary: Map<String, Value> = record
            .ids
            .iter()
            .map(|id| {
                let values: Vec<u32> = record
                    .callbacks
                    .iter()
                    .filter(|(called, _)| called == id)
                    .map(|(_, value)| *value)
                    .collect();
                let summary = json!({
                    "count": values.len(),
                    "first": values.first(),
                    "last": values.last(),
                });
                (id.clone(), summary)
            })
            .collect();
        actual.insert("summary".into(), summary.into());
    } else {
        actual.insert("callbacks".into(), json!(record.callbacks));
    }
    if !record.streams.is_empty() {
        let streams: BTreeMap<String, Vec<u32>> = record
            .streams
            .iter_mut()
            .map(|(id, stream)| (id.clone(), stream.drain()))
            .collect();
        actual.insert("streams".into(), json!(streams));
    }
    if !record.failures.is_empty() {
        actual.insert("failures".into(), record.failures.clone().into());
    }
    if dropped.total() > 0 {
        actual.insert(
            "droppedNested".into(),
            json!({ "depth": dropped.depth, "queue": dropped.queue }),
        );
    }
    actual.into()
}

#[test]
fn delivery_vectors() {
    for case in load("delivery.json") {
        let case = known(&case, &["name", "subscribers", "steps", "expect"]);
        assert_eq!(run_delivery(case), case["expect"], "{}", case["name"]);
    }
}

enum Reader {
    Lossy(EventStream<u32>),
    Strict(StrictEventStream<u32>),
}

impl Reader {
    fn take(&mut self) -> u32 {
        match self {
            Self::Lossy(stream) => stream.try_next().expect("a queued event"),
            Self::Strict(stream) => stream.try_next().expect("a queued event").unwrap(),
        }
    }

    fn close(&mut self) {
        match self {
            Self::Lossy(stream) => stream.close(),
            Self::Strict(stream) => stream.close(),
        }
    }
}

fn run_stream(case: &Map<String, Value>) -> Value {
    let expected = known(
        &case["expect"],
        &["items", "overflowed", "dropped", "ended"],
    );
    let options = known(&case["stream"], &["capacity", "overflow"]);
    let overflow = text(&options["overflow"]);
    let capacity = &options["capacity"];
    let capacity = (!capacity.is_null()).then(|| size(capacity));
    let bus = EventBus::new();
    let policy = match overflow {
        "drop-oldest" => Some(DropPolicy::DropOldest),
        "drop-newest" => Some(DropPolicy::DropNewest),
        "error" => None,
        other => panic!("unknown overflow: {other}"),
    };
    let mut reader = match (capacity, policy) {
        (Some(capacity), Some(policy)) => Reader::Lossy(bus.bounded_stream(capacity, policy)),
        (Some(capacity), None) => Reader::Strict(bus.strict_stream(capacity)),
        // An unbounded queue never overflows, so the policy does not matter.
        (None, Some(_)) => Reader::Lossy(bus.unbounded_stream()),
        (None, None) => panic!("an unbounded stream cannot report overflow"),
    };

    let mut items = Vec::new();
    for step in list(&case["steps"]) {
        let (name, argument) = single(step);
        match name {
            "publish" => bus.publish(number(argument)),
            "take" => (0..number(argument)).for_each(|_| items.push(reader.take())),
            "closeBus" => {
                flag(argument);
                bus.close().unwrap();
            }
            "closeStream" => {
                flag(argument);
                reader.close();
            }
            _ => panic!("unknown step: {name}"),
        }
    }

    let mut overflowed = false;
    let ended = match &mut reader {
        Reader::Lossy(stream) => {
            items.extend(stream.drain());
            stream.is_ended()
        }
        Reader::Strict(stream) => {
            for item in stream.drain() {
                match item {
                    Ok(event) => items.push(event),
                    Err(_) => overflowed = true,
                }
            }
            stream.is_ended()
        }
    };
    let mut actual = json!({ "items": items, "overflowed": overflowed, "ended": ended });
    if let Reader::Lossy(stream) = &reader {
        assert!(expected.contains_key("dropped"));
        actual["dropped"] = json!(stream.dropped());
    }
    actual
}

#[test]
fn stream_vectors() {
    for case in load("streams.json") {
        let case = known(&case, &["name", "stream", "steps", "expect"]);
        assert_eq!(run_stream(case), case["expect"], "{}", case["name"]);
    }
}

/// The `(atMs, value)` pairs of a source.
fn source(case: &Map<String, Value>) -> Vec<(u64, u32)> {
    list(&case["source"])
        .iter()
        .map(|item| {
            let item = known(item, &["atMs", "value"]);
            (u64::from(number(&item["atMs"])), number(&item["value"]))
        })
        .collect()
}

fn run_group_by_key(case: &Map<String, Value>) -> Value {
    let options = known(&case["options"], &["flushSize", "maxGroups", "modulus"]);
    let modulus = number(&options["modulus"]);
    let events = source(case).into_iter().map(|(_, value)| value);
    let mut groups = stream::iter(events)
        .group_by_key(move |value| value % modulus, size(&options["flushSize"]));
    if let Some(max) = options.get("maxGroups") {
        groups = groups.max_groups(size(max));
    }
    let outputs: Vec<(u32, Vec<u32>)> = groups.collect().now_or_never().expect("a ready source");
    outputs
        .into_iter()
        .map(|group| json!({ "value": group }))
        .collect()
}

#[cfg(feature = "time")]
mod timed {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use futures_core::Stream;
    use tokio::sync::mpsc;
    use tokio::time::{Instant, sleep_until};

    use super::*;

    struct Feed(mpsc::UnboundedReceiver<u32>);

    impl Stream for Feed {
        type Item = u32;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<u32>> {
            self.0.poll_recv(cx)
        }
    }

    async fn collect(mut output: impl Stream<Item = u32> + Unpin, start: Instant) -> Value {
        let mut outputs = Vec::new();
        while let Some(value) = output.next().await {
            outputs.push(json!({ "atMs": start.elapsed().as_millis(), "value": value }));
        }
        outputs.into()
    }

    /// Runs `debounce` or `throttle` over the source on tokio's paused clock.
    pub(super) fn run(case: &Map<String, Value>, operator: &str) -> Value {
        let option = match operator {
            "debounce" => "quietMs",
            "throttle" => "intervalMs",
            other => panic!("unknown operator: {other}"),
        };
        let options = known(&case["options"], &[option]);
        let delay = Duration::from_millis(u64::from(number(&options[option])));
        let events = source(case);
        let end = u64::from(number(&case["endAtMs"]));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let start = Instant::now();
            let (sender, receiver) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                for (at, value) in events {
                    sleep_until(start + Duration::from_millis(at)).await;
                    sender.send(value).unwrap();
                }
                sleep_until(start + Duration::from_millis(end)).await;
            });
            let feed = Feed(receiver);
            if operator == "debounce" {
                collect(feed.debounce(delay), start).await
            } else {
                collect(feed.throttle(delay), start).await
            }
        })
    }
}

#[test]
fn operator_vectors() {
    for case in load("operators.json") {
        let case = known(
            &case,
            &["name", "operator", "options", "source", "endAtMs", "expect"],
        );
        for output in list(&case["expect"]) {
            known(output, &["atMs", "value"]);
        }
        let actual = match text(&case["operator"]) {
            "groupByKey" => run_group_by_key(case),
            #[cfg(feature = "time")]
            operator @ ("debounce" | "throttle") => timed::run(case, operator),
            #[cfg(not(feature = "time"))]
            "debounce" | "throttle" => continue,
            other => panic!("unknown operator: {other}"),
        };
        assert_eq!(actual, case["expect"], "{}", case["name"]);
    }
}
