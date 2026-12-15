/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Tracks the `TestTarget` spans of a test command.
//!
//! A runner opens a span with `test_target_started` and closes it with
//! `test_target_finished`. While the span is open, buck2 parents the target's commands and
//! results under it and counts them for the span's end event. Runners that skip these calls
//! get the same events without the span.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use buck2_core::provider::label::ConfiguredProvidersLabel;
use buck2_data::TestResultCounts;
use buck2_data::TestStatus;
use buck2_data::TestTargetEnd;
use buck2_data::TestTargetStart;
use buck2_data::ToProtoMessage;
use buck2_events::dispatch::EventDispatcher;
use buck2_events::dispatch::Span;
use buck2_events::span::SpanId;
use dice::UserComputationData;
use dupe::Dupe;

/// The open `TestTarget` spans of one command.
///
/// Lives in the command's per-transaction data so that the code executing a test's commands
/// can look up the span from the target alone.
#[derive(Default)]
pub struct TestTargetSpans {
    open: Mutex<HashMap<ConfiguredProvidersLabel, OpenTarget>>,
}

struct OpenTarget {
    span: Span,
    stats: TargetStats,
}

/// The statistics reported on a target's span end event.
#[derive(Default)]
struct TargetStats {
    commands: u64,
    cache_hits: u64,
    execution_time: Duration,
    queue_duration: Duration,
    results: TestResultCounts,
    reused: u64,
}

/// One command (a listing or a test run) that buck2 executed for a target.
pub(crate) struct TargetExecution {
    pub(crate) cache_hit: bool,
    pub(crate) execution_time: Duration,
    pub(crate) queue_duration: Option<Duration>,
    /// This command reused the result of an earlier command's execution.
    pub(crate) reused: bool,
}

impl TestTargetSpans {
    /// Opens the target's span, unless one is already open.
    pub(crate) fn start(&self, events: &EventDispatcher, target: &ConfiguredProvidersLabel) {
        if let Entry::Vacant(entry) = self.lock().entry(target.dupe()) {
            let span = events.create_span(TestTargetStart {
                target_label: Some(target.target().as_proto()),
            });
            entry.insert(OpenTarget {
                span,
                stats: TargetStats::default(),
            });
        }
    }

    /// Ends the target's span, if one is open.
    pub(crate) fn finish(&self, target: &ConfiguredProvidersLabel) {
        let open = self.lock().remove(target);
        if let Some(OpenTarget { span, stats }) = open {
            span.end(TestTargetEnd {
                target_label: Some(target.target().as_proto()),
                commands: stats.commands,
                cache_hits: stats.cache_hits,
                execution_time: stats.execution_time.try_into().ok(),
                queue_duration: stats.queue_duration.try_into().ok(),
                results: Some(stats.results),
                reused: stats.reused,
            });
        }
    }

    /// The target's open span, for use as the parent of the target's commands and results.
    pub(crate) fn span_id(&self, target: &ConfiguredProvidersLabel) -> Option<SpanId> {
        self.lock().get(target).map(|open| open.span.span_id())
    }

    pub(crate) fn record_execution(
        &self,
        target: &ConfiguredProvidersLabel,
        execution: TargetExecution,
    ) {
        if let Some(open) = self.lock().get_mut(target) {
            let stats = &mut open.stats;
            stats.commands += 1;
            stats.cache_hits += u64::from(execution.cache_hit);
            stats.execution_time += execution.execution_time;
            stats.queue_duration += execution.queue_duration.unwrap_or_default();
            stats.reused += u64::from(execution.reused);
        }
    }

    pub(crate) fn record_result(&self, target: &ConfiguredProvidersLabel, status: TestStatus) {
        if let Some(open) = self.lock().get_mut(target) {
            let results = &mut open.stats.results;
            let count = match status {
                TestStatus::NotSetTestStatus => return,
                TestStatus::Pass => &mut results.pass,
                TestStatus::Fail => &mut results.fail,
                TestStatus::Skip => &mut results.skip,
                TestStatus::Omitted => &mut results.omitted,
                TestStatus::Fatal => &mut results.fatal,
                TestStatus::Timeout => &mut results.timeout,
                TestStatus::Unknown => &mut results.unknown,
                TestStatus::Rerun => &mut results.rerun,
                TestStatus::ListingSuccess => &mut results.listing_success,
                TestStatus::ListingFailed => &mut results.listing_failed,
                TestStatus::InfraFailure => &mut results.infra_failure,
            };
            *count += 1;
        }
    }

    /// Cancels every open span. Call this once the runner has stopped reporting, to close the
    /// spans of targets it left unfinished.
    pub(crate) fn cancel_all(&self) {
        // A dropped `Span` ends as cancelled.
        let open = std::mem::take(&mut *self.lock());
        drop(open);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ConfiguredProvidersLabel, OpenTarget>> {
        self.open
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub trait InitTestTargetSpans {
    fn init_test_target_spans(&mut self);
}

pub trait HasTestTargetSpans {
    fn get_test_target_spans(&self) -> Arc<TestTargetSpans>;
}

impl InitTestTargetSpans for UserComputationData {
    fn init_test_target_spans(&mut self) {
        self.data.set(Arc::new(TestTargetSpans::default()));
    }
}

impl HasTestTargetSpans for UserComputationData {
    fn get_test_target_spans(&self) -> Arc<TestTargetSpans> {
        self.data
            .get::<Arc<TestTargetSpans>>()
            .expect("TestTargetSpans should be set")
            .dupe()
    }
}
