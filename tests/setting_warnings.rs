//! Alone in its file: `tracing` remembers for the whole process whether anyone
//! listens to an event, so tests that run next to this one could hide it.
#![cfg(feature = "tracing")]

use std::fmt::Debug;
use std::sync::{Arc, Mutex};

use ragpipe::prelude::*;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// Collects the fields of warnings.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        struct Text(String);
        impl Visit for Text {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                self.0 += &format!("{}={value:?} ", field.name());
            }
        }
        let mut text = Text(String::new());
        event.record(&mut text);
        self.0.lock().unwrap().push(text.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test]
async fn settings_that_apply_to_nothing_give_a_warning() {
    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let pipe = || TryMapPipe::new("work", |n: u32| async move { Ok(n) }).map(|_| ());

    let good = Runtime::new()
        .buffer_stage("map", 2)
        .buffer_stage("work", 2)
        .concurrency_stage("map", 1)
        .concurrency_stage("work", 2);
    let _running = good.spawn_sink(pipe());
    assert!(warnings.0.lock().unwrap().is_empty());

    for (rt, expected) in [
        (
            Runtime::new().buffer_stage("wrok", 2),
            "no stage has this name",
        ),
        (
            Runtime::new().concurrency_stage("wrok", 2),
            "no stage has this name",
        ),
        (
            Runtime::new().concurrency_stage("map", 2),
            "only try_map stages",
        ),
    ] {
        let _running = rt.spawn_sink(pipe());
        let warnings = std::mem::take(&mut *warnings.0.lock().unwrap());
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains(expected), "{warnings:?}");
    }
}
