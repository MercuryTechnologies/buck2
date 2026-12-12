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
//!
//! A test process's stdout and stderr are not in its `TestResult` events. They are recorded
//! once, in the end event of the `TestRun` span covering the process's execution. A result for
//! the whole process (rather than for one test case in it) names that span in
//! `output_run_span_id`, and we append the process's output to the result's `details` so the
//! console prints it with the result.
//!
//! A command that reuses a test execution from an earlier command has no `TestRun` span for
//! it; the daemon sends a `TestRunReused` event with the same output instead.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use buck2_data::TestStatus;
use buck2_data::buck_event;
use buck2_data::instant_event;
use buck2_data::span_end_event;
use buck2_events::BuckEvent;
use dupe::Dupe;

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
    fn shows(self, result: &buck2_data::TestResult) -> bool {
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

/// The console, showing the test results `mode` asks for, each with its run's output.
pub fn test_output_console(
    console: Box<dyn EventSubscriber>,
    mode: TestOutputMode,
) -> Box<dyn EventSubscriber> {
    Box::new(TestOutputConsole {
        inner: console,
        view: TestOutputView::new(mode),
    })
}

/// Turns the events the daemon sends into the events the console shows.
struct TestOutputView {
    mode: TestOutputMode,
    /// The output of each run whose result has not arrived, by the run's span id.
    run_outputs: HashMap<u64, String>,
}

impl TestOutputView {
    fn new(mode: TestOutputMode) -> Self {
        Self {
            mode,
            run_outputs: HashMap::new(),
        }
    }

    /// The event as the console shows it, or None to hide it.
    fn view(&mut self, event: &Arc<BuckEvent>) -> Option<Arc<BuckEvent>> {
        match event.data() {
            buck_event::Data::SpanEnd(end) => {
                if let Some(span_end_event::Data::TestRun(run)) = &end.data
                    && let Some(span_id) = event.span_id()
                {
                    self.remember(span_id.into(), run.command_report.as_ref());
                }
            }
            buck_event::Data::Instant(instant) => match &instant.data {
                Some(instant_event::Data::TestRunReused(run)) => {
                    self.remember(run.run_span_id, run.command_report.as_ref());
                }
                Some(instant_event::Data::TestResult(result)) => {
                    let output = result
                        .output_run_span_id
                        .and_then(|run| self.run_outputs.remove(&run));
                    if !self.mode.shows(result) {
                        return None;
                    }
                    if let Some(output) = output {
                        return Some(Arc::new(with_run_output(event, output)));
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Some(event.dupe())
    }

    fn remember(&mut self, run_span_id: u64, report: Option<&buck2_data::CommandExecution>) {
        if self.mode != TestOutputMode::None {
            self.run_outputs.insert(run_span_id, run_output(report));
        }
    }
}

/// A run's output, as the console shows it under the result that judged the run.
fn run_output(report: Option<&buck2_data::CommandExecution>) -> String {
    let details = report.and_then(|report| report.details.as_ref());
    let stdout = details.map_or("", |details| details.cmd_stdout.as_str());
    let stderr = details.map_or("", |details| details.cmd_stderr.as_str());
    let mut output = format!("---- STDOUT ----\n{stdout}\n---- STDERR ----\n{stderr}\n");
    if let Some(buck2_data::command_execution::Status::Error(error)) =
        report.and_then(|report| report.status.as_ref())
    {
        output.push_str(&format!(
            "---- ERROR ----\n{}: {}\n",
            error.stage, error.error
        ));
    }
    output
}

/// The result event, with the run's output after the result's own details.
fn with_run_output(event: &BuckEvent, output: String) -> BuckEvent {
    let mut event = event.clone();
    if let buck_event::Data::Instant(instant) = event.data_mut()
        && let Some(instant_event::Data::TestResult(result)) = &mut instant.data
    {
        result.details = if result.details.is_empty() {
            output
        } else {
            format!("{}\n{output}", result.details.trim_end())
        };
    }
    event
}

struct TestOutputConsole {
    inner: Box<dyn EventSubscriber>,
    view: TestOutputView,
}

#[async_trait]
impl EventSubscriber for TestOutputConsole {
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
        let shown: Vec<Arc<BuckEvent>> = events
            .iter()
            .filter_map(|event| self.view.view(event))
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

    fn event(span_id: Option<u64>, data: buck_event::Data) -> Arc<BuckEvent> {
        Arc::new(BuckEvent::new(
            std::time::SystemTime::now(),
            TraceId::new(),
            span_id.and_then(SpanId::from_u64_opt),
            None,
            data,
        ))
    }

    fn report(stdout: &str, stderr: &str) -> buck2_data::CommandExecution {
        buck2_data::CommandExecution {
            details: Some(buck2_data::CommandExecutionDetails {
                cmd_stdout: stdout.to_owned(),
                cmd_stderr: stderr.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn run_end(span_id: u64, report: buck2_data::CommandExecution) -> Arc<BuckEvent> {
        event(
            Some(span_id),
            buck2_data::SpanEndEvent {
                data: Some(span_end_event::Data::TestRun(Box::new(
                    buck2_data::TestRunEnd {
                        command_report: Some(report),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            }
            .into(),
        )
    }

    fn run_reused(run_span_id: u64, report: buck2_data::CommandExecution) -> Arc<BuckEvent> {
        event(
            None,
            buck2_data::InstantEvent {
                data: Some(instant_event::Data::TestRunReused(Box::new(
                    buck2_data::TestRunReused {
                        run_span_id,
                        command_report: Some(report),
                        ..Default::default()
                    },
                ))),
            }
            .into(),
        )
    }

    fn result(status: TestStatus, details: &str, output_run: Option<u64>) -> Arc<BuckEvent> {
        event(
            None,
            buck2_data::InstantEvent {
                data: Some(
                    buck2_data::TestResult {
                        name: "t".to_owned(),
                        status: status as i32,
                        details: details.to_owned(),
                        output_run_span_id: output_run,
                        ..Default::default()
                    }
                    .into(),
                ),
            }
            .into(),
        )
    }

    fn other_event() -> Arc<BuckEvent> {
        event(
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

    /// What the console sees of each event: the details of a result, `-` for any other event.
    fn console_sees(mode: TestOutputMode, events: &[Arc<BuckEvent>]) -> Vec<String> {
        let mut view = TestOutputView::new(mode);
        events
            .iter()
            .filter_map(|event| view.view(event))
            .map(|event| match event.data() {
                buck_event::Data::Instant(buck2_data::InstantEvent {
                    data: Some(instant_event::Data::TestResult(result)),
                }) => result.details.clone(),
                _ => "-".to_owned(),
            })
            .collect()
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
            statuses
                .into_iter()
                .filter(|status| !console_sees(mode, &[result(*status, "", None)]).is_empty())
                .collect()
        };
        for mode in [
            TestOutputMode::All,
            TestOutputMode::Errors,
            TestOutputMode::None,
        ] {
            assert_eq!(console_sees(mode, &[other_event()]), ["-"], "{mode:?}");
        }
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

    #[test]
    fn a_result_that_judged_a_run_shows_the_run_output() {
        assert_eq!(
            console_sees(
                TestOutputMode::All,
                &[
                    run_end(7, report("out", "err")),
                    result(TestStatus::Pass, "", Some(7))
                ]
            ),
            ["-", "---- STDOUT ----\nout\n---- STDERR ----\nerr\n"]
        );
    }

    #[test]
    fn the_run_output_follows_the_result_own_details() {
        assert_eq!(
            console_sees(
                TestOutputMode::All,
                &[
                    run_end(7, report("out", "")),
                    result(
                        TestStatus::Fatal,
                        "Could not read the results file\n",
                        Some(7)
                    )
                ]
            ),
            [
                "-",
                "Could not read the results file\n---- STDOUT ----\nout\n---- STDERR ----\n\n"
            ]
        );
    }

    #[test]
    fn a_reused_run_stands_in_for_its_span() {
        assert_eq!(
            console_sees(
                TestOutputMode::All,
                &[
                    run_reused(7, report("cached", "")),
                    result(TestStatus::Pass, "", Some(7))
                ]
            ),
            ["-", "---- STDOUT ----\ncached\n---- STDERR ----\n\n"]
        );
    }

    #[test]
    fn a_run_that_could_not_execute_shows_its_error() {
        let mut errored = report("", "");
        errored.status = Some(buck2_data::command_execution::Status::Error(
            buck2_data::command_execution::Error {
                stage: "materialize_inputs".to_owned(),
                error: "no space left".to_owned(),
                ..Default::default()
            },
        ));
        assert_eq!(
            console_sees(
                TestOutputMode::Errors,
                &[run_end(7, errored), result(TestStatus::Fatal, "", Some(7))]
            ),
            [
                "-",
                "---- STDOUT ----\n\n---- STDERR ----\n\n---- ERROR ----\nmaterialize_inputs: no space left\n"
            ]
        );
    }

    #[test]
    fn a_case_result_keeps_its_own_details_only() {
        assert_eq!(
            console_sees(
                TestOutputMode::All,
                &[
                    run_end(7, report("whole run", "")),
                    result(TestStatus::Fail, "case output", None)
                ]
            ),
            ["-", "case output"]
        );
    }

    #[test]
    fn a_hidden_result_lets_go_of_its_run_output() {
        let mut view = TestOutputView::new(TestOutputMode::Errors);
        view.view(&run_end(7, report("out", "")));
        assert!(view.view(&result(TestStatus::Pass, "", Some(7))).is_none());
        assert!(view.run_outputs.is_empty());
    }
}
