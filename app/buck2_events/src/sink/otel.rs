/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! An event sink that exports the end-of-invocation [`InvocationRecord`](buck2_data::InvocationRecord)
//! to OpenTelemetry (OTLP) as a single "wide event" span, with one `buck2.path_step` child span per
//! step of the invocation's critical path.
//!
//! This is a peer of the Scribe [`RemoteEventSink`](crate::sink::remote::RemoteEventSink): it has
//! the same shape (`send_now` / `send_messages_now` / `offer` / [`EventSink`]) so callers route the
//! record to it exactly as they route to Scribe, with no special-casing. Unlike Scribe it is not
//! Meta-specific, so it is the wide-event export path in open-source builds too.
//!
//! The actual proto -> attribute mapping lives in `crate::sink::otel_record`; spans are emitted
//! through [`buck2_core::logging::otel`], which owns the exporter lifecycle (activation after the
//! daemon fork, flushing on exit).

use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use buck2_core::logging::otel::ChildSpan;
use opentelemetry::KeyValue;

use crate::BuckEvent;
use crate::Event;
use crate::EventSink;
use crate::EventSinkStats;
use crate::EventSinkWithStats;
use crate::sink::otel_record::critical_path_step_attributes;
use crate::sink::otel_record::invocation_record_attributes;
use crate::sink::otel_record::path_summary_attributes;

/// The critical path of an invocation, from its `BuildGraphInfo` event.
#[derive(Default)]
pub struct CriticalPath {
    /// When the daemon started the command, which the entries' `start_offset_ns` count from.
    pub command_start: Option<SystemTime>,
    pub entries: Vec<buck2_data::CriticalPathEntry2>,
    /// Steps of the critical path that took less than this are counted on the wide event but not
    /// exported as spans. A build's critical path can have a thousand steps, most of them tiny.
    pub min_step_duration: Duration,
    /// The build's slowest path, which the wide event only summarizes.
    pub slowest_path: Vec<buck2_data::CriticalPathEntry2>,
}

/// Forwards the invocation record to the process-wide OTLP exporter as a span.
pub struct OtelEventSink;

impl OtelEventSink {
    pub fn new() -> OtelEventSink {
        OtelEventSink
    }

    /// Export the event now. The OTLP batch processor accepts spans synchronously and is drained by
    /// `buck2_core::logging::otel::shutdown` on exit, so there is nothing to await -- the `async`
    /// signature exists only to match [`RemoteEventSink`](crate::sink::remote::RemoteEventSink).
    pub async fn send_now(&self, event: BuckEvent) -> buck2_error::Result<()> {
        Self::export(&event, &CriticalPath::default());
        Ok(())
    }

    pub async fn send_messages_now(&self, events: Vec<BuckEvent>) -> buck2_error::Result<()> {
        for event in &events {
            Self::export(event, &CriticalPath::default());
        }
        Ok(())
    }

    pub fn offer(&self, event: BuckEvent) {
        Self::export(&event, &CriticalPath::default());
    }

    /// As [`OtelEventSink::send_now`], with the invocation's critical path as child spans.
    pub async fn send_invocation_now(
        &self,
        event: BuckEvent,
        critical_path: &CriticalPath,
    ) -> buck2_error::Result<()> {
        Self::export(&event, critical_path);
        Ok(())
    }

    /// Translate an invocation-record event into an OTLP span. Events that are not an
    /// `InvocationRecord` are ignored -- this sink only produces the wide event.
    fn export(event: &BuckEvent, critical_path: &CriticalPath) {
        let buck2_data::buck_event::Data::Record(record_event) = event.data() else {
            return;
        };
        let Some(buck2_data::record_event::Data::InvocationRecord(record)) = &record_event.data
        else {
            return;
        };

        // The span brackets the invocation: it ends when the record was emitted and started
        // `client_walltime` earlier (the walltime the client measured for the whole command).
        let end = event.timestamp();
        let walltime = record
            .client_walltime
            .as_ref()
            .map(std_duration)
            .unwrap_or_default();
        let start = end.checked_sub(walltime).unwrap_or(end);

        let mut attributes = invocation_record_attributes(record);
        // The invocation's trace UUID lives on the event envelope, not in the record payload, but
        // it is the primary correlation key (it ties this wide event to the event log and to any
        // other telemetry for the same invocation), so attach it explicitly.
        let trace_id = event
            .trace_id()
            .ok()
            .map(|trace_id| KeyValue::new("buck2.trace_id", trace_id.to_string()));
        attributes.extend(trace_id.clone());
        attributes.extend(path_summary_attributes(
            &critical_path.entries,
            &critical_path.slowest_path,
        ));
        let (children, dropped) = critical_path_spans(critical_path, start, trace_id);
        if !critical_path.entries.is_empty() {
            attributes.extend([
                KeyValue::new(
                    "buck2.critical_path.min_step_us",
                    micros(critical_path.min_step_duration),
                ),
                KeyValue::new("buck2.critical_path.dropped_steps", dropped.steps),
                KeyValue::new("buck2.critical_path.dropped_us", micros(dropped.duration)),
            ]);
        }
        // NB: The event isn't necessarily a 'build' in the strict sense (this also fires for tests,
        // queries, etc.), but this matches Meta's `buck2_builds` table upstream.
        buck2_core::logging::otel::export_span("buck2_build", start, end, attributes, children);
    }
}

/// The steps of the critical path that took some time, but less than its `min_step_duration`.
#[derive(Debug, Default, PartialEq)]
struct DroppedSteps {
    steps: i64,
    duration: Duration,
}

/// One span per step of the critical path that took at least `min_step_duration`. Steps that took
/// no time are waiting or reused, and are summarized elsewhere; shorter steps are counted in the
/// returned [`DroppedSteps`]. Steps keep their index on the path, so the ones left out show up as
/// gaps in `buck2.step.index`.
fn critical_path_spans(
    critical_path: &CriticalPath,
    invocation_start: SystemTime,
    trace_id: Option<KeyValue>,
) -> (Vec<ChildSpan>, DroppedSteps) {
    let origin = critical_path.command_start.unwrap_or(invocation_start);
    let mut dropped = DroppedSteps::default();
    let mut spans = Vec::new();
    for (index, entry) in critical_path.entries.iter().enumerate() {
        let Some(duration) = entry.duration.as_ref().map(std_duration) else {
            continue;
        };
        if duration.is_zero() {
            continue;
        }
        if duration < critical_path.min_step_duration {
            dropped.steps += 1;
            dropped.duration += duration;
            continue;
        }
        let Some(start) = entry
            .start_offset_ns
            .and_then(|offset| origin.checked_add(Duration::from_nanos(offset)))
        else {
            continue;
        };
        let Some(end) = start.checked_add(duration) else {
            continue;
        };
        let mut attributes = critical_path_step_attributes(index, entry);
        attributes.extend(trace_id.clone());
        spans.push(ChildSpan {
            name: "buck2.path_step",
            start,
            end,
            attributes,
        });
    }
    (spans, dropped)
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

fn std_duration(d: &prost_types::Duration) -> Duration {
    Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
}

impl EventSink for OtelEventSink {
    fn send(&self, event: Event) {
        if let Event::Buck(event) = event {
            Self::export(&event, &CriticalPath::default());
        }
    }
}

impl EventSinkWithStats for OtelEventSink {
    fn to_event_sync(self: Arc<Self>) -> Arc<dyn EventSink> {
        self as _
    }

    fn stats(&self) -> EventSinkStats {
        // The exporter owns its own buffering/retry accounting; this sink keeps no counters.
        EventSinkStats {
            successes: 0,
            failures_invalid_request: 0,
            failures_unauthorized: 0,
            failures_rate_limited: 0,
            failures_pushed_back: 0,
            failures_enqueue_failed: 0,
            failures_internal_error: 0,
            failures_timed_out: 0,
            failures_unknown: 0,
            buffered: 0,
            dropped: 0,
            bytes_written: 0,
            ..EventSinkStats::default()
        }
    }
}

/// Construct an OTLP sink, or `None` when OTLP export is not active (no endpoint configured, or the
/// exporter was never activated). Mirrors
/// [`new_remote_event_sink_if_enabled`](crate::sink::remote::new_remote_event_sink_if_enabled) so
/// the two remote sinks are constructed and used identically.
pub fn new_otel_event_sink_if_enabled() -> Option<OtelEventSink> {
    if buck2_core::logging::otel::is_active() {
        Some(OtelEventSink::new())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn critical_path_spans_start_from_the_command_and_skip_short_steps() {
        let command_start = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let step = |offset_ms: u64, duration_ms: i32| buck2_data::CriticalPathEntry2 {
            start_offset_ns: Some(offset_ms * 1_000_000),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: duration_ms * 1_000_000,
            }),
            ..Default::default()
        };
        let critical_path = CriticalPath {
            command_start: Some(command_start),
            entries: vec![step(0, 10), step(10, 0), step(10, 2), step(12, 30)],
            min_step_duration: Duration::from_millis(10),
            slowest_path: Vec::new(),
        };
        let (spans, dropped) = critical_path_spans(
            &critical_path,
            SystemTime::UNIX_EPOCH,
            Some(KeyValue::new("buck2.trace_id", "trace")),
        );

        assert_eq!(spans.len(), 2);
        assert!(spans.iter().all(|span| span.name == "buck2.path_step"));
        assert_eq!(spans[1].start, command_start + Duration::from_millis(12));
        assert_eq!(spans[1].end, command_start + Duration::from_millis(42));
        let attribute = |key: &str| {
            spans[1]
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.clone())
        };
        assert_eq!(attribute("buck2.step.index"), Some(3_i64.into()));
        assert_eq!(
            dropped,
            DroppedSteps {
                steps: 1,
                duration: Duration::from_millis(2),
            }
        );
        assert_eq!(attribute("buck2.trace_id"), Some("trace".into()));
    }
}
