/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Filters test results to the console for `buck2 test --test-output`.
//!
//! The daemon sends events for all test results, including ones the user isn't interested in,
//! and we want those to land in the event log regardless. We wrap the console subscriber to
//! retain only the ones the user requested.

use std::sync::Arc;

use async_trait::async_trait;
use buck2_data::TestStatus;
use buck2_events::BuckEvent;

use crate::console_interaction_stream::ConsoleInteraction;
use crate::exit_result::ExitResult;
use crate::subscribers::subscriber::EventSubscriber;
use crate::ticker::Tick;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum TestOutputMode {
    /// Only show output from tests that failed
    Errors,
    /// Show output from all tests, passing and failing
    All,
    /// Show no output, only the summary
    None,
}

impl TestOutputMode {
    fn shows(self, event: &BuckEvent) -> bool {
        let buck2_data::buck_event::Data::Instant(instant) = event.data() else {
            return true;
        };
        let Some(buck2_data::instant_event::Data::TestResult(result)) = &instant.data else {
            return true;
        };
        match self {
            Self::All => true,
            Self::Errors => matches!(
                TestStatus::try_from(result.status),
                Ok(TestStatus::Fail
                    | TestStatus::Fatal
                    | TestStatus::Timeout
                    | TestStatus::ListingFailed)
            ),
            Self::None => false,
        }
    }
}

/// The console, showing only the test results `mode` asks for.
pub fn filter_console(
    console: Box<dyn EventSubscriber>,
    mode: TestOutputMode,
) -> Box<dyn EventSubscriber> {
    match mode {
        TestOutputMode::All => console,
        mode => Box::new(TestOutputFilter {
            inner: console,
            mode,
        }),
    }
}

struct TestOutputFilter {
    inner: Box<dyn EventSubscriber>,
    mode: TestOutputMode,
}

#[async_trait]
impl EventSubscriber for TestOutputFilter {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    async fn handle_output(&mut self, raw_output: &[u8]) -> buck2_error::Result<()> {
        self.inner.handle_output(raw_output).await
    }

    async fn handle_tailer_stderr(&mut self, stderr: &str) -> buck2_error::Result<()> {
        self.inner.handle_tailer_stderr(stderr).await
    }

    async fn handle_console_interaction(
        &mut self,
        c: &ConsoleInteraction,
    ) -> buck2_error::Result<()> {
        self.inner.handle_console_interaction(c).await
    }

    async fn handle_events(&mut self, events: &[Arc<BuckEvent>]) -> buck2_error::Result<()> {
        if events.iter().all(|event| self.mode.shows(event)) {
            return self.inner.handle_events(events).await;
        }
        let shown: Vec<Arc<BuckEvent>> = events
            .iter()
            .filter(|event| self.mode.shows(event))
            .cloned()
            .collect();
        self.inner.handle_events(&shown).await
    }

    async fn handle_command_result(
        &mut self,
        result: &buck2_cli_proto::CommandResult,
    ) -> buck2_error::Result<()> {
        self.inner.handle_command_result(result).await
    }

    async fn handle_error(&mut self, error: &buck2_error::Error) -> buck2_error::Result<()> {
        self.inner.handle_error(error).await
    }

    async fn tick(&mut self, tick: &Tick) -> buck2_error::Result<()> {
        self.inner.tick(tick).await
    }

    async fn erase_interactive_output(&mut self) -> buck2_error::Result<()> {
        self.inner.erase_interactive_output().await
    }

    fn desired_ticks_per_second(&self) -> Option<u32> {
        self.inner.desired_ticks_per_second()
    }

    fn handle_stream_end(&mut self) {
        self.inner.handle_stream_end()
    }

    fn handle_daemon_connection_failure(&mut self) {
        self.inner.handle_daemon_connection_failure()
    }

    fn handle_daemon_started(&mut self, reason: buck2_data::DaemonWasStartedReason) {
        self.inner.handle_daemon_started(reason)
    }

    fn handle_exit_result(&mut self, result: &ExitResult) {
        self.inner.handle_exit_result(result)
    }

    async fn finalize(self: Box<Self>) -> buck2_error::Result<()> {
        self.inner.finalize().await
    }
}

#[cfg(test)]
mod tests {
    use buck2_events::span::SpanId;
    use buck2_wrapper_common::invocation_id::TraceId;

    use super::*;

    fn test_result(status: TestStatus) -> BuckEvent {
        BuckEvent::new(
            std::time::SystemTime::now(),
            TraceId::new(),
            None::<SpanId>,
            None,
            buck2_data::InstantEvent {
                data: Some(
                    buck2_data::TestResult {
                        name: format!("{status:?}"),
                        status: status as i32,
                        ..Default::default()
                    }
                    .into(),
                ),
            }
            .into(),
        )
    }

    fn other_event() -> BuckEvent {
        BuckEvent::new(
            std::time::SystemTime::now(),
            TraceId::new(),
            None::<SpanId>,
            None,
            buck2_data::InstantEvent {
                data: Some(
                    buck2_data::ConsoleMessage {
                        message: "hi".to_owned(),
                    }
                    .into(),
                ),
            }
            .into(),
        )
    }

    #[test]
    fn each_mode_shows_its_results_and_everything_else() {
        let statuses = [
            TestStatus::Pass,
            TestStatus::Skip,
            TestStatus::Omitted,
            TestStatus::Fail,
            TestStatus::Fatal,
            TestStatus::Timeout,
            TestStatus::InfraFailure,
            TestStatus::ListingFailed,
        ];
        let shown = |mode: TestOutputMode| -> Vec<TestStatus> {
            assert!(mode.shows(&other_event()), "{mode:?} hides other events");
            statuses
                .into_iter()
                .filter(|status| mode.shows(&test_result(*status)))
                .collect()
        };
        assert_eq!(shown(TestOutputMode::All), statuses);
        assert_eq!(
            shown(TestOutputMode::Errors),
            [
                TestStatus::Fail,
                TestStatus::Fatal,
                TestStatus::Timeout,
                TestStatus::ListingFailed
            ]
        );
        assert_eq!(shown(TestOutputMode::None), []);
    }
}
