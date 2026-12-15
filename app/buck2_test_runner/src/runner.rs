/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::time::Duration;

use buck2_error::BuckErrorContext;
use buck2_error::BuckErrorOptionContext;
use buck2_test_api::data::ArgValue;
use buck2_test_api::data::ArgValueContent;
use buck2_test_api::data::ConfiguredTargetHandle;
use buck2_test_api::data::EventLogOutput;
use buck2_test_api::data::ExecuteResponse;
use buck2_test_api::data::ExecutionResult2;
use buck2_test_api::data::ExecutionStatus;
use buck2_test_api::data::ExternalRunnerSpec;
use buck2_test_api::data::ExternalRunnerSpecValue;
use buck2_test_api::data::Output;
use buck2_test_api::data::OutputName;
use buck2_test_api::data::RequiredLocalResources;
use buck2_test_api::data::TestResult;
use buck2_test_api::data::TestStage;
use buck2_test_api::data::TestStatus;
use buck2_test_api::environment::TestEnvironment;
use buck2_test_api::environment::build_test_env;
use buck2_test_api::grpc::TestOrchestratorClient;
use clap::Parser;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::channel::mpsc::UnboundedReceiver;
use host_sharing::HostSharingRequirements;
use parking_lot::Mutex;

use crate::config::Config;
use crate::config::EnvValue;
use crate::test_results_output;
use crate::test_results_output::ProcessOutcome;
use crate::test_results_output::Verdict;

pub type SpecReceiver = UnboundedReceiver<ExternalRunnerSpec>;

/// Internal test runner implementation for Buck2.
///
/// This is a basic test runner intended to be used by the open-source Buck2 build
/// if no external test runner is provided. This ensures that `buck2 test` works
/// out-of-the-box for open-source users.
///
/// **This is intended for open-source use only.**
pub struct Buck2TestRunner {
    orchestrator_client: TestOrchestratorClient,
    spec_receiver: Mutex<Option<SpecReceiver>>,
    config: Config,
}

impl Buck2TestRunner {
    pub fn new(
        orchestrator_client: TestOrchestratorClient,
        spec_receiver: SpecReceiver,
        args: Vec<String>,
    ) -> buck2_error::Result<Self> {
        let config = Config::try_parse_from(args)
            .buck_error_context("Error parsing test runner arguments")?;
        Ok(Self {
            orchestrator_client,
            spec_receiver: Mutex::new(Some(spec_receiver)),
            config,
        })
    }

    pub async fn run_all_tests(&self) -> buck2_error::Result<()> {
        let receiver;
        {
            let mut maybe_receiver = self.spec_receiver.lock();
            receiver = maybe_receiver
                .take()
                .internal_error("Spec channel has already been consumed")?;
            drop(maybe_receiver);
        }
        let run_verdict = receiver
            .map(|spec| async move {
                let target_handle = spec.target.handle;
                self.orchestrator_client
                    .test_target_started(target_handle)
                    .await
                    .buck_error_context("Could not report the start of a test target")?;
                let verdict = self.run_target(spec).await;
                let finished = self
                    .orchestrator_client
                    .test_target_finished(target_handle)
                    .await
                    .buck_error_context("Could not report the end of a test target");
                let verdict = verdict?;
                finished?;
                Ok(verdict)
            })
            // Use an arbitrarily large buffer -- execution throttling will be handled by the Buck2
            // executor, so no need to hold back on requests here.
            .buffer_unordered(10000)
            // If any individual test failed, consider the entire run to have failed.
            .try_fold(RunVerdict::Pass, |run_verdict, target_verdict| async move {
                buck2_error::Ok(match (run_verdict, target_verdict) {
                    (RunVerdict::Pass, RunVerdict::Pass) => RunVerdict::Pass,
                    _ => RunVerdict::Fail,
                })
            })
            .await;

        self.orchestrator_client
            .end_of_test_results(run_verdict?.exit_code())
            .await
    }

    /// Runs one target's test and reports its results.
    async fn run_target(&self, spec: ExternalRunnerSpec) -> buck2_error::Result<RunVerdict> {
        let name = spec.target.label.to_string();
        let target_handle = spec.target.handle;

        let execution_response = self
            .execute_test_from_spec(spec)
            .await
            .buck_error_context("Test execution request failed")?;

        let execution_result = match execution_response {
            ExecuteResponse::Result(r) => r,
            ExecuteResponse::Cancelled(_) => return Ok(RunVerdict::Fail),
        };

        let mut run_verdict = RunVerdict::Pass;
        for test_result in test_results(name, target_handle, execution_result).await {
            if test_results_output::is_failure(&test_result.status) {
                run_verdict = RunVerdict::Fail;
            }
            self.report_test_result(test_result)
                .await
                .buck_error_context("Test result reporting failed")?;
        }

        Ok(run_verdict)
    }

    async fn execute_test_from_spec(
        &self,
        spec: ExternalRunnerSpec,
    ) -> buck2_error::Result<ExecuteResponse> {
        let stage = TestStage::Testing {
            suite: spec.target.label.to_string(),
            testcases: Vec::new(),
            variant: None,
            repeat_count: None,
        };

        let config_args = self.config.test_arg.iter().map(|arg| ArgValue {
            content: ArgValueContent::ExternalRunnerSpecValue(ExternalRunnerSpecValue::Verbatim(
                arg.to_owned(),
            )),
            format: None,
        });

        let command = spec
            .command
            .into_iter()
            .map(|spec_value| ArgValue {
                content: ArgValueContent::ExternalRunnerSpecValue(spec_value),
                format: None,
            })
            .chain(config_args)
            .collect();

        let config_env: Vec<_> = self
            .config
            .env
            .iter()
            .map(|s| s.parse())
            .collect::<buck2_error::Result<_>>()?;
        let env = build_env(spec.env, &config_env);

        let target_handle = spec.target.handle;
        let host_sharing_requirements = HostSharingRequirements::default();
        let pre_create_dirs = Vec::new();
        let executor_override = None;

        self.orchestrator_client
            .execute2(
                stage,
                target_handle,
                command,
                env.into_iter().collect(),
                Duration::from_secs(self.config.timeout),
                host_sharing_requirements,
                pre_create_dirs,
                executor_override,
                RequiredLocalResources { resources: vec![] },
                false,
                // This runner relies on buck2 to keep test output.
                EventLogOutput::Full,
                None,
            )
            .await
    }

    async fn report_test_result(&self, test_result: TestResult) -> buck2_error::Result<()> {
        self.orchestrator_client
            .report_test_result(test_result)
            .await
    }
}

fn build_env(
    spec_env: impl IntoIterator<Item = (String, ExternalRunnerSpecValue)>,
    config_env: &[EnvValue],
) -> TestEnvironment {
    let mut env = build_test_env(spec_env);

    // Overrides any `TEST_RESULTS_OUTPUT_FILE` in the target's own `env`: results are only read
    // from the output declared here.
    env.insert(
        test_results_output::ENV_VAR.to_owned(),
        ArgValue {
            content: ArgValueContent::DeclaredOutput(results_output_name()),
            format: None,
        },
    );

    // Test-executor `--env` values have highest precedence.
    for EnvValue { name, value } in config_env {
        env.insert(name.to_owned(), verbatim_env_value(value.to_owned()));
    }

    env
}

fn verbatim_env_value(value: String) -> ArgValue {
    ArgValue {
        content: ArgValueContent::ExternalRunnerSpecValue(ExternalRunnerSpecValue::Verbatim(value)),
        format: None,
    }
}

fn results_output_name() -> OutputName {
    OutputName::unchecked_new(test_results_output::OUTPUT_NAME.to_owned())
}

/// What the test wrote to `TEST_RESULTS_OUTPUT_FILE`, if it wrote anything.
async fn read_results_file(
    execution_result: &ExecutionResult2,
) -> buck2_error::Result<Option<String>> {
    let Some(output) = execution_result.outputs.get(&results_output_name()) else {
        return Ok(None);
    };
    let path = match output {
        Output::LocalPath(path) => path,
        // The output is declared without `supports_remote`, so buck2 materializes it.
        Output::RemoteObject(_) => {
            return Err(buck2_error::internal_error!(
                "The test results file was left in remote storage"
            ));
        }
    };
    let bytes = tokio::fs::read(path)
        .await
        .with_buck_error_context(|| format!("Error reading `{}`", path.display()))?;
    String::from_utf8(bytes).map(Some).map_err(|e| {
        buck2_error::buck2_error!(
            buck2_error::ErrorTag::Input,
            "`{}` is not UTF-8: {e}",
            path.display()
        )
    })
}

/// The results of one test target: one per case it reported in its results file, or one for the
/// whole target, judged by its exit code, when it reported none.
async fn test_results(
    label: String,
    target: ConfiguredTargetHandle,
    execution_result: ExecutionResult2,
) -> Vec<TestResult> {
    let outcome = match execution_result.status {
        ExecutionStatus::Finished { exitcode } => ProcessOutcome::Exited(exitcode),
        ExecutionStatus::TimedOut { .. } => ProcessOutcome::TimedOut,
    };
    let verdicts = match read_results_file(&execution_result).await {
        Ok(None) => None,
        Ok(Some(contents)) => test_results_output::interpret(&contents, outcome),
        Err(e) => Some(vec![Verdict {
            case: None,
            status: TestStatus::FATAL,
            msg: Some(format!("Could not read {}", test_results_output::ENV_VAR)),
            duration: None,
            start_time: None,
            details: format!("{e:#}"),
        }]),
    };
    let Some(verdicts) = verdicts else {
        return vec![get_test_result(label, target, execution_result)];
    };
    verdicts
        .into_iter()
        .map(|verdict| match verdict.case {
            Some(case) => TestResult {
                target,
                name: format!("{label} - {case}"),
                status: verdict.status,
                msg: verdict.msg,
                duration: verdict.duration,
                details: verdict.details,
                max_memory_used_bytes: None,
                start_time: verdict.start_time,
            },
            None => TestResult {
                target,
                name: label.clone(),
                status: verdict.status,
                msg: verdict.msg,
                duration: Some(execution_result.execution_time),
                details: if verdict.details.is_empty() {
                    process_output(&execution_result)
                } else {
                    format!(
                        "{}\n{}",
                        verdict.details.trim_end(),
                        process_output(&execution_result)
                    )
                },
                max_memory_used_bytes: execution_result.max_memory_used_bytes,
                start_time: Some(execution_result.start_time),
            },
        })
        .collect()
}

fn process_output(execution_result: &ExecutionResult2) -> String {
    format!(
        "---- STDOUT ----\n{:?}\n---- STDERR ----\n{:?}\n",
        execution_result.stdout, execution_result.stderr
    )
}

fn get_test_result(
    name: String,
    target: ConfiguredTargetHandle,
    execution_result: ExecutionResult2,
) -> TestResult {
    let status = match execution_result.status {
        ExecutionStatus::Finished { exitcode } => match exitcode {
            0 => TestStatus::PASS,
            _ => TestStatus::FAIL,
        },
        ExecutionStatus::TimedOut { .. } => TestStatus::TIMEOUT,
    };
    TestResult {
        target,
        name,
        status,
        msg: None,
        duration: Some(execution_result.execution_time),
        details: process_output(&execution_result),
        max_memory_used_bytes: execution_result.max_memory_used_bytes,
        start_time: Some(execution_result.start_time),
    }
}

#[derive(Debug)]
enum RunVerdict {
    Pass,
    Fail,
}

impl RunVerdict {
    fn exit_code(&self) -> i32 {
        match self {
            RunVerdict::Pass => 0,
            RunVerdict::Fail => 32,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lc_ctype(env: &TestEnvironment) -> Option<&str> {
        match env.get("LC_CTYPE").map(|value| &value.content) {
            Some(ArgValueContent::ExternalRunnerSpecValue(ExternalRunnerSpecValue::Verbatim(
                value,
            ))) => Some(value),
            _ => None,
        }
    }

    #[test]
    fn test_cli_env_overrides_base_environment() {
        let config_env = vec![EnvValue::new("LC_CTYPE", "from-cli")];
        let env = build_env(
            vec![(
                "LC_CTYPE".to_owned(),
                ExternalRunnerSpecValue::Verbatim("from-test".to_owned()),
            )],
            &config_env,
        );
        assert_eq!(lc_ctype(&env), Some("from-cli"));
    }
}
