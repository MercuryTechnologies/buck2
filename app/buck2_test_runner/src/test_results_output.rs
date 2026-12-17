/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The per-case results a test writes to the file named by `TEST_RESULTS_OUTPUT_FILE`: the
//! JSON Lines format TPX calls its standard test result output, which the prelude's Common Test,
//! Node.js and JVM test runners write.
//!
//! Each line is one object with exactly one key:
//!
//! ```text
//! {"start":{"name":"Suite.case","started_time":1765238400000}}
//! {"finish":{"name":"Suite.case","status":1,"duration":12,"ended_time":1765238400012,"message":"..."}}
//! {"run_failure":{"status":2,"time":1765238400100,"details":"...","stacktrace":"..."}}
//! ```
//!
//! Times are milliseconds. `started_time`, `ended_time` and `time` are wall-clock (realtime)
//! times since the Unix epoch on the machine the test ran on: the writers read `Date.now()`,
//! `erlang:system_time` and `System.currentTimeMillis()`. They are not monotonic: NTP can step
//! them, and they compare across machines only as well as those machines' clocks agree. A
//! reported `duration` is therefore preferred over the difference of two of them. Fields this
//! runner has no use for (`time`, `metadata`) are accepted and ignored.

use std::time::Duration;
use std::time::SystemTime;

use buck2_hash::BuckMutMap;
use buck2_hash::BuckMutSet;
use buck2_test_api::data::TestStatus;
use serde::Deserialize;

/// The environment variable that names the file the test writes its results to.
pub const ENV_VAR: &str = "TEST_RESULTS_OUTPUT_FILE";

/// The name of the output the runner declares for that file.
pub const OUTPUT_NAME: &str = "test_results.jsonl";

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Event {
    Start(Start),
    Finish(Finish),
    RunFailure(RunFailure),
}

#[derive(Debug, Deserialize, PartialEq)]
struct Start {
    name: String,
    started_time: Option<EpochMillis>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Finish {
    name: String,
    status: CaseStatus,
    /// Milliseconds.
    duration: Option<u64>,
    ended_time: Option<EpochMillis>,
    message: Option<String>,
}

/// A time in milliseconds since the Unix epoch. The Common Test writer sends 0 for a case whose
/// timing it does not know, so the epoch itself, and anything before it, means unknown.
#[derive(Debug, Deserialize, PartialEq, Clone, Copy)]
#[serde(from = "i64")]
struct EpochMillis(Option<u64>);

impl From<i64> for EpochMillis {
    fn from(millis: i64) -> Self {
        Self(u64::try_from(millis).ok().filter(|&m| m > 0))
    }
}

impl EpochMillis {
    fn known(time: Option<Self>) -> Option<u64> {
        time.and_then(|t| t.0)
    }
}

fn system_time(epoch_millis: u64) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(epoch_millis))
}

#[derive(Debug, Deserialize, PartialEq)]
struct RunFailure {
    status: RunFailureStatus,
    details: String,
    stacktrace: Option<String>,
}

/// `finish.status`. TPX gives no code to 3, and no writer in the prelude uses it.
#[derive(Debug, Deserialize, PartialEq, Clone, Copy)]
#[serde(try_from = "u8")]
enum CaseStatus {
    Pass,
    Fail,
    Skip,
    Omit,
    InfraFailure,
}

impl TryFrom<u8> for CaseStatus {
    type Error = String;

    fn try_from(code: u8) -> Result<Self, Self::Error> {
        match code {
            0 => Ok(Self::Pass),
            1 => Ok(Self::Fail),
            2 => Ok(Self::Skip),
            4 => Ok(Self::Omit),
            5 => Ok(Self::InfraFailure),
            _ => Err(format!("unknown test case status {code}")),
        }
    }
}

impl CaseStatus {
    fn to_test_status(self) -> TestStatus {
        match self {
            Self::Pass => TestStatus::PASS,
            Self::Fail => TestStatus::FAIL,
            Self::Skip => TestStatus::SKIP,
            Self::Omit => TestStatus::OMITTED,
            Self::InfraFailure => TestStatus::INFRA_FAILURE,
        }
    }
}

/// `run_failure.status`.
#[derive(Debug, Deserialize, PartialEq, Clone, Copy)]
#[serde(try_from = "u8")]
enum RunFailureStatus {
    Timeout,
    Fatal,
    InfraFailure,
}

impl TryFrom<u8> for RunFailureStatus {
    type Error = String;

    fn try_from(code: u8) -> Result<Self, Self::Error> {
        match code {
            1 => Ok(Self::Timeout),
            2 => Ok(Self::Fatal),
            3 => Ok(Self::InfraFailure),
            _ => Err(format!("unknown run failure status {code}")),
        }
    }
}

impl RunFailureStatus {
    fn to_test_status(self) -> TestStatus {
        match self {
            Self::Timeout => TestStatus::TIMEOUT,
            Self::Fatal => TestStatus::FATAL,
            Self::InfraFailure => TestStatus::INFRA_FAILURE,
        }
    }
}

/// How the test process ended.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ProcessOutcome {
    Exited(i32),
    TimedOut,
}

/// One result to report for a test target.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    /// The test case this is the result of; `None` for the target as a whole.
    pub case: Option<String>,
    pub status: TestStatus,
    pub msg: Option<String>,
    pub duration: Option<Duration>,
    /// When the case started, by the test machine's wall clock; `None` for the target as a
    /// whole, whose start is the process's.
    pub start_time: Option<SystemTime>,
    /// Shown on the console under the result, so empty for passing cases.
    pub details: String,
}

impl Verdict {
    fn whole_target(status: TestStatus, msg: String, details: String) -> Self {
        Self {
            case: None,
            status,
            msg: Some(msg),
            duration: None,
            start_time: None,
            details,
        }
    }
}

/// Whether a result fails the test run. Skipped and omitted cases do not.
pub fn is_failure(status: &TestStatus) -> bool {
    !matches!(
        status,
        TestStatus::PASS | TestStatus::SKIP | TestStatus::OMITTED
    )
}

fn parse(contents: &str) -> Result<Vec<Event>, String> {
    contents
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(index, line)| {
            serde_json::from_str(line).map_err(|e| format!("line {}: {e}", index + 1))
        })
        .collect()
}

/// Interprets a test target's results file together with how its process ended. Returns
/// `None` when the file contains no results; the caller then judges the target by its exit
/// code, the same as for a target that wrote no file.
///
/// The process outcome adjusts the reported cases:
/// - a case that started but never finished becomes a timeout if the process timed out, and
///   fatal otherwise;
/// - if the process timed out or exited non-zero, and neither a run failure nor a failing
///   case explains why, the whole target fails.
pub fn interpret(contents: &str, outcome: ProcessOutcome) -> Option<Vec<Verdict>> {
    let events = match parse(contents) {
        Ok(events) => events,
        Err(e) => {
            return Some(vec![Verdict::whole_target(
                TestStatus::FATAL,
                format!("Malformed {ENV_VAR}"),
                e,
            )]);
        }
    };
    if events.is_empty() {
        return None;
    }

    let mut verdicts = Vec::new();
    let mut started: Vec<String> = Vec::new();
    let mut started_at: BuckMutMap<String, u64> = BuckMutMap::default();
    let mut finished: BuckMutSet<String> = BuckMutSet::default();
    let mut run_failed = false;

    for event in events {
        match event {
            Event::Start(Start { name, started_time }) => {
                if let Some(millis) = EpochMillis::known(started_time) {
                    started_at.insert(name.clone(), millis);
                }
                started.push(name);
            }
            Event::Finish(Finish {
                name,
                status,
                duration,
                ended_time,
                message,
            }) => {
                let ended_ms = EpochMillis::known(ended_time);
                let reported_start_ms = started_at.get(&name).copied();
                // Each of the three follows from the other two.
                let duration_ms =
                    duration.or_else(|| ended_ms?.checked_sub(reported_start_ms?));
                let start_ms =
                    reported_start_ms.or_else(|| ended_ms?.checked_sub(duration_ms?));
                let status = status.to_test_status();
                let details = if status == TestStatus::PASS {
                    String::new()
                } else {
                    message.clone().unwrap_or_default()
                };
                finished.insert(name.clone());
                verdicts.push(Verdict {
                    case: Some(name),
                    status,
                    msg: message,
                    duration: duration_ms.map(Duration::from_millis),
                    start_time: start_ms.and_then(system_time),
                    details,
                });
            }
            Event::RunFailure(RunFailure {
                status,
                details,
                stacktrace,
            }) => {
                run_failed = true;
                verdicts.push(Verdict::whole_target(
                    status.to_test_status(),
                    details,
                    stacktrace.unwrap_or_default(),
                ));
            }
        }
    }

    let mut seen_unfinished: BuckMutSet<String> = BuckMutSet::default();
    for name in started {
        if finished.contains(&name) || !seen_unfinished.insert(name.clone()) {
            continue;
        }
        let (status, msg) = match outcome {
            ProcessOutcome::TimedOut => (
                TestStatus::TIMEOUT,
                "Still running when the test process timed out",
            ),
            ProcessOutcome::Exited(_) => (
                TestStatus::FATAL,
                "Started, but the test process never reported it finished",
            ),
        };
        let start_time = started_at.get(&name).copied().and_then(system_time);
        verdicts.push(Verdict {
            case: Some(name),
            status,
            msg: Some(msg.to_owned()),
            duration: None,
            start_time,
            details: msg.to_owned(),
        });
    }

    let explained = run_failed || verdicts.iter().any(|v| is_failure(&v.status));
    match outcome {
        ProcessOutcome::TimedOut if !run_failed => verdicts.push(Verdict::whole_target(
            TestStatus::TIMEOUT,
            "The test process timed out".to_owned(),
            String::new(),
        )),
        ProcessOutcome::Exited(code) if code != 0 && !explained => {
            verdicts.push(Verdict::whole_target(
                TestStatus::FATAL,
                format!("The test process exited with code {code}, but reported no failure"),
                String::new(),
            ))
        }
        _ => {}
    }

    Some(verdicts)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One line per verdict: `STATUS case: msg`, with `<target>` for the target as a whole.
    fn check(contents: &str, outcome: ProcessOutcome, expected: &[&str]) {
        let verdicts = interpret(contents, outcome).expect("results");
        let actual: Vec<String> = verdicts
            .iter()
            .map(|v| {
                format!(
                    "{:?} {}: {}",
                    v.status,
                    v.case.as_deref().unwrap_or("<target>"),
                    v.msg.as_deref().unwrap_or("")
                )
            })
            .collect();
        assert_eq!(actual, expected, "for:\n{contents}");
    }

    const PASS_A: &str = r#"{"start":{"name":"a","started_time":1}}
{"finish":{"name":"a","status":0,"duration":12,"ended_time":13}}"#;

    #[test]
    fn passing_cases_are_reported_quietly() {
        check(PASS_A, ProcessOutcome::Exited(0), &["PASS a: "]);
        let verdict = &interpret(PASS_A, ProcessOutcome::Exited(0)).unwrap()[0];
        assert_eq!(verdict.duration, Some(Duration::from_millis(12)));
        assert_eq!(verdict.details, "");
    }

    /// `(start, duration)` of the only case, in milliseconds.
    fn timing(contents: &str) -> (Option<u64>, Option<u64>) {
        let verdicts = interpret(contents, ProcessOutcome::Exited(0)).expect("results");
        let [verdict] = verdicts.as_slice() else {
            panic!("expected one verdict, got {verdicts:?}");
        };
        (
            verdict.start_time.map(|t| {
                t.duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
            }),
            verdict.duration.map(|d| d.as_millis() as u64),
        )
    }

    #[test]
    fn cases_are_timed_by_what_the_test_reported() {
        let start = |t: i64| format!(r#"{{"start":{{"name":"a","started_time":{t}}}}}"#);
        let finish = |fields: &str| format!(r#"{{"finish":{{"name":"a","status":0{fields}}}}}"#);
        for (contents, expected) in [
            // Everything reported: the reported duration wins over the clock difference.
            (
                format!("{}\n{}", start(1000), finish(r#","duration":7,"ended_time":1010"#)),
                (Some(1000), Some(7)),
            ),
            // No duration: the clocks give it.
            (
                format!("{}\n{}", start(1000), finish(r#","ended_time":1010"#)),
                (Some(1000), Some(10)),
            ),
            // No start event: the end and the duration give the start.
            (finish(r#","duration":10,"ended_time":1010"#), (Some(1000), Some(10))),
            // Only a duration.
            (finish(r#","duration":10"#), (None, Some(10))),
            // A clock that went backwards gives no duration.
            (
                format!("{}\n{}", start(1000), finish(r#","ended_time":990"#)),
                (Some(1000), None),
            ),
            // Common Test's unknown timing: zeroes.
            (
                format!("{}\n{}", start(0), finish(r#","duration":0,"ended_time":0"#)),
                (None, Some(0)),
            ),
            (format!("{}\n{}", start(-5), finish("")), (None, None)),
        ] {
            assert_eq!(timing(&contents), expected, "for:\n{contents}");
        }
    }

    #[test]
    fn a_case_that_never_finished_keeps_its_start() {
        let contents = r#"{"start":{"name":"hangs","started_time":1000}}"#;
        let verdicts = interpret(contents, ProcessOutcome::TimedOut).unwrap();
        assert_eq!(verdicts[0].case.as_deref(), Some("hangs"));
        assert_eq!(
            verdicts[0].start_time,
            Some(SystemTime::UNIX_EPOCH + Duration::from_millis(1000))
        );
    }

    #[test]
    fn every_case_status_is_understood() {
        let contents = [
            r#"{"finish":{"name":"pass","status":0,"duration":1}}"#,
            r#"{"finish":{"name":"fail","status":1,"duration":1,"message":"expected 3, got 4"}}"#,
            r#"{"finish":{"name":"skip","status":2,"duration":0,"message":"not on linux"}}"#,
            r#"{"finish":{"name":"omit","status":4,"duration":0}}"#,
            r#"{"finish":{"name":"infra","status":5,"duration":0,"metadata":{"k":"v"}}}"#,
        ]
        .join("\n");
        check(
            &contents,
            ProcessOutcome::Exited(1),
            &[
                "PASS pass: ",
                "FAIL fail: expected 3, got 4",
                "SKIP skip: not on linux",
                "OMITTED omit: ",
                "INFRA_FAILURE infra: ",
            ],
        );
    }

    #[test]
    fn a_failing_case_is_shown_with_its_message() {
        let contents = r#"{"finish":{"name":"a","status":1,"duration":1,"message":"boom"}}"#;
        let verdict = &interpret(contents, ProcessOutcome::Exited(1)).unwrap()[0];
        assert_eq!(verdict.details, "boom");
    }

    #[test]
    fn an_empty_file_says_nothing() {
        assert_eq!(interpret("", ProcessOutcome::Exited(0)), None);
        assert_eq!(interpret("\n  \n", ProcessOutcome::Exited(3)), None);
    }

    #[test]
    fn run_failures_fail_the_target() {
        let contents = [
            r#"{"finish":{"name":"a","status":0,"duration":1}}"#,
            r#"{"run_failure":{"status":2,"time":5,"details":"runner crashed","stacktrace":"at main"}}"#,
        ]
        .join("\n");
        check(
            &contents,
            ProcessOutcome::Exited(1),
            &["PASS a: ", "FATAL <target>: runner crashed"],
        );
        let verdicts = interpret(&contents, ProcessOutcome::Exited(1)).unwrap();
        assert_eq!(verdicts[1].details, "at main");
    }

    #[test]
    fn a_reported_timeout_is_not_reported_twice() {
        let contents = r#"{"run_failure":{"status":1,"time":5,"details":"suite watchdog"}}"#;
        check(
            contents,
            ProcessOutcome::TimedOut,
            &["TIMEOUT <target>: suite watchdog"],
        );
    }

    #[test]
    fn the_case_running_at_a_timeout_timed_out() {
        let contents = format!("{PASS_A}\n{}", r#"{"start":{"name":"hangs","started_time":14}}"#);
        check(
            &contents,
            ProcessOutcome::TimedOut,
            &[
                "PASS a: ",
                "TIMEOUT hangs: Still running when the test process timed out",
                "TIMEOUT <target>: The test process timed out",
            ],
        );
    }

    #[test]
    fn a_case_that_never_finished_is_fatal() {
        let contents = r#"{"start":{"name":"crashes","started_time":1}}"#;
        check(
            contents,
            ProcessOutcome::Exited(139),
            &["FATAL crashes: Started, but the test process never reported it finished"],
        );
    }

    #[test]
    fn a_non_zero_exit_must_be_explained() {
        check(
            PASS_A,
            ProcessOutcome::Exited(2),
            &[
                "PASS a: ",
                "FATAL <target>: The test process exited with code 2, but reported no failure",
            ],
        );
    }

    #[test]
    fn a_failing_case_explains_a_non_zero_exit() {
        let contents = r#"{"finish":{"name":"a","status":1,"duration":1}}"#;
        check(contents, ProcessOutcome::Exited(32), &["FAIL a: "]);
    }

    #[test]
    fn a_failing_case_fails_even_when_the_process_exits_zero() {
        // The prelude's JVM runners exit 0 whatever their tests do.
        let contents = r#"{"finish":{"name":"a","status":1,"duration":1}}"#;
        check(contents, ProcessOutcome::Exited(0), &["FAIL a: "]);
    }

    #[test]
    fn a_finish_needs_no_start() {
        let contents = r#"{"finish":{"name":"a","status":0}}"#;
        check(contents, ProcessOutcome::Exited(0), &["PASS a: "]);
    }

    #[test]
    fn malformed_files_fail_loudly() {
        for (contents, error) in [
            ("not json", "line 1: "),
            (
                &format!("{PASS_A}\n{}", r#"{"finish":{"name":"b","status":3}}"#),
                "line 3: unknown test case status 3",
            ),
            (r#"{"run_failure":{"status":0,"details":""}}"#, "line 1: unknown run failure status 0"),
            (r#"{"finish":{"name":"a"}}"#, "line 1: missing field `status`"),
            (r#"{"start":{"name":"a"},"finish":{"name":"a","status":0}}"#, "line 1: "),
            (r#"{"progress":{"name":"a"}}"#, "line 1: unknown variant `progress`"),
        ] {
            let verdicts = interpret(contents, ProcessOutcome::Exited(0)).unwrap();
            assert_eq!(verdicts.len(), 1, "for {contents}");
            assert_eq!(verdicts[0].status, TestStatus::FATAL, "for {contents}");
            assert_eq!(verdicts[0].case, None, "for {contents}");
            assert!(
                verdicts[0].details.starts_with(error),
                "for {contents}: {:?} does not start with {error:?}",
                verdicts[0].details
            );
        }
    }
}
